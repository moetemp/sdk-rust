//! Stream reads of Workflow code against a dev server.
//!
//! A test takes the place of lang. It polls each activation, and completes it with the commands of
//! its Workflow code and the subscriptions that the code awaits.

use super::streams::{
    STORE, TASK_TIMEOUT, TestRun, append, bounded, complete, count_of, is_eviction, start_with,
    summaries, summary, task_failure,
};
use assert_matches::assert_matches;
use std::{collections::HashMap, mem, sync::Arc, time::Duration};
use temporalio_common::protos::{
    constants::STREAM_READ_MARKER_NAME,
    coresdk::{
        FromJsonPayloadExt,
        external_data::{
            StreamFailure, StreamReadDelivery, StreamReadEntry, StreamReadMarkerData,
            stream_read_delivery::Result as ReadResult,
        },
        workflow_activation::{
            ResolveStreamRead, WorkflowActivation, resolve_stream_read::Status,
            workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            CancelStreamSubscription, ModifyWorkflowProperties, StartTimer, SubscribeStream,
            workflow_command::Variant as Command,
        },
        workflow_completion::{
            AwaitedSubscriptions, Success, WorkflowActivationCompletion,
            workflow_activation_completion,
        },
    },
    temporal::api::{
        common::v1::{Memo, Payload},
        enums::v1::{EventType, WorkflowTaskFailedCause},
        history::v1::{History, history_event::Attributes},
        sdk::v1::StreamRef,
    },
};
use temporalio_sdk_core::{
    PollError, StreamSettings, Worker,
    test_help::stream_store::{MemoryStore, seq_of},
};
use temporalio_streams::proto::{DueWatch, ReadRecordsRequest, StreamErrorReason as Reason};

/// The Workflow Task timeout of the tests that need several Workflow Tasks in one wait. Core completes
/// a Workflow Task at 80% of it.
const SHORT_TASK_TIMEOUT: Duration = Duration::from_secs(2);

/// A read window for the tests in which a run parks.
const SHORT_WINDOW: Duration = Duration::from_millis(200);

/// A read window that doesn't end during a test.
const LONG_WINDOW: Duration = Duration::from_secs(300);

/// What Workflow code does in one activation: the commands that it sends, and the subscriptions that
/// it awaits after them.
#[derive(Default, Clone)]
struct Turn {
    commands: Vec<Command>,
    awaits: Vec<u32>,
}

fn turn(
    commands: impl IntoIterator<Item = Command>,
    awaits: impl IntoIterator<Item = u32>,
) -> Turn {
    Turn {
        commands: commands.into_iter().collect(),
        awaits: awaits.into_iter().collect(),
    }
}

fn subscribe_to(store: &str, seq: u32, id: &str) -> SubscribeStream {
    SubscribeStream {
        seq,
        stream: Some(StreamRef {
            id: id.to_string(),
            store: store.to_string(),
        }),
        ..Default::default()
    }
}

/// Returns the command for subscription `seq` to Stream `id` in [`STORE`], from its first Record.
fn subscribe(seq: u32, id: &str) -> Command {
    subscribe_to(STORE, seq, id).into()
}

fn cancel(seq: u32) -> Command {
    CancelStreamSubscription { seq }.into()
}

/// Returns Workflow code that awaits subscription 1 to Stream `id`, and completes after it received
/// the Record with the number `last`.
fn reads_until(id: &str, last: u32) -> impl FnMut(&WorkflowActivation) -> Turn {
    let open = subscribe(1, id);
    move |activation| {
        if summary(activation).iter().any(|job| job == "init") {
            return turn([open.clone()], [1]);
        }
        if records([activation]).contains(&last) {
            return turn([complete()], []);
        }
        turn([], [1])
    }
}

async fn start(name: &str, ids: &[&str]) -> (Arc<MemoryStore>, TestRun) {
    start_with(name, ids, StreamSettings::default(), TASK_TIMEOUT).await
}

/// Starts a Workflow with another read window than the default.
async fn start_with_window(
    name: &str,
    ids: &[&str],
    read_window: Duration,
    task_timeout: Duration,
) -> (Arc<MemoryStore>, TestRun) {
    let settings = StreamSettings::builder().read_window(read_window).build();
    start_with(name, ids, settings, task_timeout).await
}

/// Completes the outstanding activation of run `run_id`.
async fn respond(worker: &Worker, run_id: &str, Turn { commands, awaits }: Turn) {
    let mut success = Success::from_variants(commands);
    success.awaited_subscriptions = Some(AwaitedSubscriptions { seqs: awaits });
    let completion = WorkflowActivationCompletion {
        run_id: run_id.to_string(),
        status: Some(workflow_activation_completion::Status::Successful(success)),
        ..Default::default()
    };
    bounded(worker.complete_workflow_activation(completion))
        .await
        .unwrap();
}

/// Completes the next activation of `run` with the turn of `workflow`, and returns it.
async fn step(
    run: &TestRun,
    workflow: impl FnOnce(&WorkflowActivation) -> Turn,
) -> WorkflowActivation {
    let activation = run.poll().await;
    let turn = workflow(&activation);
    respond(&run.core, &run.run_id, turn).await;
    activation
}

/// Steps until `workflow` completes the Workflow or the run leaves the cache. Returns the
/// activations.
async fn drive(
    run: &TestRun,
    mut workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> Vec<WorkflowActivation> {
    let mut activations = vec![];
    loop {
        let activation = run.poll().await;
        let evicts = is_eviction(&activation);
        let turn = if evicts {
            Turn::default()
        } else {
            workflow(&activation)
        };
        let ends = evicts || turn.commands.contains(&complete());
        respond(&run.core, &run.run_id, turn).await;
        activations.push(activation);
        if ends {
            return activations;
        }
    }
}

fn reads<'a>(
    activations: impl IntoIterator<Item = &'a WorkflowActivation>,
) -> Vec<ResolveStreamRead> {
    let jobs = activations
        .into_iter()
        .flat_map(|activation| &activation.jobs);
    jobs.filter_map(|job| match &job.variant {
        Some(Job::ResolveStreamRead(read)) => Some(read.clone()),
        _ => None,
    })
    .collect()
}

/// Returns the number in the body of each Record of each page, in the order of the pages.
fn pages<'a>(activations: impl IntoIterator<Item = &'a WorkflowActivation>) -> Vec<Vec<u32>> {
    let pages = reads(activations).into_iter();
    pages
        .filter_map(|read| match read.status {
            Some(Status::Records(page)) => Some(
                page.records
                    .iter()
                    .map(|record| seq_of(&record.body))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

fn records<'a>(activations: impl IntoIterator<Item = &'a WorkflowActivation>) -> Vec<u32> {
    pages(activations).concat()
}

// Workflow code gets each Record of the Stream once and in order, across pages and Workflow Tasks.
//
// The Stream starts with more Records than fit in two pages. After that, a client appends one Record
// each time that the run waits at the end of the Stream in a new Workflow Task.
#[tokio::test]
async fn workflow_code_gets_the_records_in_order_across_pages_and_workflow_tasks() {
    let (store, run) =
        start_with_window("reads_in_order", &["s"], LONG_WINDOW, SHORT_TASK_TIMEOUT).await;
    store.append_from_client("s", 1..=600);
    let appends = async {
        for (number, tasks) in (601..=605).zip(2..) {
            run.wait_for_events(EventType::WorkflowTaskCompleted, tasks)
                .await;
            store.append_from_client("s", [number]);
        }
    };
    let ((), activations) = tokio::join!(appends, drive(&run, reads_until("s", 605)));

    let pages = pages(&activations);
    assert_eq!(pages.concat(), Vec::from_iter(1..=605));
    let sizes: Vec<_> = pages.iter().map(Vec::len).collect();
    assert_eq!(sizes, [256, 256, 88, 1, 1, 1, 1, 1]);
}

// A page has at most `max_records` Records and `max_bytes` bytes. A larger Record comes alone, so
// it doesn't stop the subscription.
#[tokio::test]
async fn a_page_keeps_the_limits_of_its_subscription() {
    let (store, run) = start("read_page_limits", &["s", "t"]).await;
    store.append_from_client("s", 1..=5);
    let body = |size: usize| Payload::from([&9u32.to_be_bytes()[..], &vec![0; size]].concat());
    store.append_bodies("t", [body(10), body(10), body(1000), body(10)]);
    let by_count = SubscribeStream {
        max_records: 2,
        ..subscribe_to(STORE, 1, "s")
    };
    let by_size = SubscribeStream {
        max_bytes: 200,
        ..subscribe_to(STORE, 2, "t")
    };
    let mut received = 0;
    let activations = drive(&run, |activation| {
        received += reads([activation]).len();
        match received {
            0 => turn([by_count.clone().into(), by_size.clone().into()], [1, 2]),
            6 => turn([complete()], []),
            _ => turn([], [1, 2]),
        }
    })
    .await;

    let sizes = |seq: u32| -> Vec<usize> {
        let reads = reads(&activations)
            .into_iter()
            .filter(|read| read.seq == seq);
        reads
            .map(|read| match read.status {
                Some(Status::Records(page)) => page.records.len(),
                other => panic!("expected Records, received {other:?}"),
            })
            .collect()
    };
    assert_eq!(sizes(1), [2, 2, 1]);
    assert_eq!(sizes(2), [2, 1, 1]);
}

// Core delivers a page only to a subscription that Workflow code awaits, and in the order of the
// `seq` if there are several. Both Streams have Records from the start.
//
// 1. Workflow code opens both subscriptions and awaits only the second one.
// 2. After its page, Workflow code awaits both.
// 3. Workflow code cancels the first one, and the Stream gets another Record. Workflow code gets
//    only the Record of the second Stream.
#[tokio::test]
async fn core_delivers_only_to_an_awaited_subscription() {
    let (store, run) = start("reads_awaited_only", &["s", "t"]).await;
    store.append_from_client("s", [1]);
    store.append_from_client("t", [2]);
    let init = step(&run, |_| turn([subscribe(1, "s"), subscribe(2, "t")], [2])).await;
    let second = step(&run, |_| {
        store.append_from_client("t", [3]);
        turn([], [1, 2])
    })
    .await;
    let mut both = vec![];
    while records(&both).len() < 2 {
        both.push(step(&run, |_| turn([], [1, 2])).await);
    }
    run.signal("cancel").await;
    let cancelled = step(&run, |_| {
        store.append_from_client("s", [4]);
        store.append_from_client("t", [5]);
        // A second cancel of the same subscription does nothing.
        turn([cancel(1), cancel(1)], [2])
    })
    .await;
    let last = step(&run, |_| turn([complete()], [])).await;

    assert_eq!(summaries(&[init, second]), [["init"], ["read 2"]]);
    let mut received = records(&both);
    received.sort_unstable();
    assert_eq!(received, [1, 3]);
    assert_eq!(summary(&cancelled), ["signal cancel"]);
    assert_eq!(records([&last]), [5]);
}

// A refused read fails only its subscription. Workflow code gets the refusal and goes on, here with
// a subscription to another Stream.
#[tokio::test]
async fn a_refused_read_ends_its_subscription() {
    let (store, run) = start("read_refused", &["s"]).await;
    store.append_from_client("s", [1]);
    let activations = drive(&run, |activation| match &summary(activation)[0][..] {
        "init" => turn([subscribe(1, "missing")], [1]),
        "read 1" => turn([subscribe(2, "s"), cancel(1)], [1, 2]),
        _ => turn([complete()], []),
    })
    .await;

    let [refused, page] = &reads(&activations)[..] else {
        panic!("{activations:?}");
    };
    let Some(Status::Failed(failure)) = &refused.status else {
        panic!("expected a refusal, received {refused:?}");
    };
    assert_eq!((refused.seq, failure.reason()), (1, Reason::NotFound));
    assert_eq!(page.seq, 2);
    assert_eq!(records(&activations), [1]);
    assert_eq!(
        count_of(&run.history().await, EventType::WorkflowTaskFailed),
        0
    );
}

// If the Store has no `poll_watches`, Core fails the Workflow Task and Workflow code gets no error,
// because a deploy can fix the Store. Core checks that before the first read, not only when the run
// parks for the first time, which can be long after the deploy.
//
// The Workflow Task also has an append. Core completes that Workflow Task and fails the next one, so
// the retry doesn't append again.
#[tokio::test]
async fn a_store_without_watches_fails_a_workflow_task_after_its_appends() {
    let (store, run) = start("read_no_watches", &["s"]).await;
    store.have_no_watches();
    let commands = [append(1, "s"), subscribe(1, "s")];
    let activations = drive(&run, |_| turn(commands.clone(), [1])).await;

    assert_eq!(summaries(&activations), [["init"], ["evict"]]);
    let history = run.history().await;
    let (cause, message) = task_failure(&history);
    assert_eq!(cause, WorkflowTaskFailedCause::StreamFailure);
    assert!(message.contains("The Store has no watches"), "{message}");
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 1);
    assert_eq!(store.bodies("s"), [1]);
    assert_eq!(store.reads(), []);
}

// If a read command isn't valid, Core fails its Workflow Task and doesn't read. In the last case,
// lang awaits a subscription that it never opened, and the run would wait for it forever.
#[rstest::rstest]
#[case::seq_twice(
    turn([subscribe(1, "s"), subscribe(1, "s")], []),
    "Stream subscription has seq 1, and it must be greater than 1"
)]
#[case::no_runtime(
    turn([subscribe_to("other", 1, "s").into()], []),
    "no Stream runtime for the Store `other`"
)]
#[case::awaits_unknown(turn([], [3]), "Lang never opened Stream subscription 3")]
#[tokio::test]
async fn a_read_command_that_is_not_valid_fails_its_workflow_task(
    #[case] bad: Turn,
    #[case] message: &str,
) {
    let (store, run) = start("read_command_not_valid", &["s"]).await;
    let mut bad = Some(bad);
    let failed = drive(&run, |_| bad.take().unwrap()).await;
    step(&run, |_| turn([complete()], [])).await;

    assert_eq!(summaries(&failed), [["init"], ["evict"]]);
    let (cause, failure) = task_failure(&run.history().await);
    assert_eq!(cause, WorkflowTaskFailedCause::StreamFailure);
    assert!(failure.contains(message), "{failure}");
    assert_eq!(store.reads(), []);
}

/// Returns the watch that the run left after the Record at `index` in Stream `id`.
fn watch_after(run: &TestRun, store: &MemoryStore, id: &str, index: usize) -> DueWatch {
    DueWatch {
        id: format!("{}/{}", run.run_id, run.starter.get_wf_id()),
        stream_id: id.to_string(),
        after_offset: store.offset(id, index),
    }
}

/// Steps through `count` activations of `run`, and then waits until the server has the completion
/// of `tasks` Workflow Tasks. Returns the activations.
async fn steps_until_parked(
    run: &TestRun,
    count: usize,
    tasks: usize,
    mut workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> Vec<WorkflowActivation> {
    let mut activations = vec![];
    for _ in 0..count {
        activations.push(step(run, &mut workflow).await);
    }
    // Core completes a Workflow Task without lang only while lang polls.
    tokio::select! {
        () = run.wait_for_events(EventType::WorkflowTaskCompleted, tasks) => activations,
        activation = run.poll() => panic!("expected no activation, received {activation}"),
    }
}

// A run that waits on a quiet Stream parks. It leaves a watch at its cursor, and its History gets
// no more events.
//
// A Signal then starts a Workflow Task. Core reads the Stream again in it. The first Signal finds
// no Record, and the run parks again without another read window. The second one finds a Record.
#[tokio::test]
async fn a_run_parks_on_a_quiet_stream_and_reads_again_in_its_next_workflow_task() {
    let (store, run) = start_with_window("read_parks", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.append_from_client("s", [1, 2]);
    let mut workflow = reads_until("s", 3);
    let first = steps_until_parked(&run, 2, 1, &mut workflow).await;
    assert_eq!(summaries(&first), [["init"], ["read 1"]]);
    assert_eq!(store.watches(), [watch_after(&run, &store, "s", 1)]);
    let parked = run.history().await;
    // Core asks for a new Workflow Task in the same call, so its event would be here already.
    assert_eq!(count_of(&parked, EventType::WorkflowTaskScheduled), 1);

    let reads = store.reads().len();
    run.signal("quiet").await;
    let quiet = steps_until_parked(&run, 1, 2, &mut workflow).await;
    assert_eq!(summaries(&quiet), [["signal quiet"]]);
    let waits = |read: &ReadRecordsRequest| {
        read.wait
            .is_some_and(|wait| wait != prost_types::Duration::default())
    };
    assert!(!store.reads()[reads..].iter().any(waits));
    assert_eq!(store.watches(), [watch_after(&run, &store, "s", 1)]);

    store.append_from_client("s", [3]);
    run.signal("record").await;
    let last = drive(&run, workflow).await;
    assert_eq!(summaries(&last), [["signal record"], ["read 1"]]);
    assert_eq!(records(&last), [3]);
}

// A Record can come after the read window and before the watch. The last read then returns it, and
// Core delivers it in the same Workflow Task.
#[tokio::test]
async fn a_record_that_the_last_read_finds_keeps_the_workflow_task_open() {
    let (store, run) =
        start_with_window("read_last_finds", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.hold_last_reads("s");
    let appends = async {
        store
            .wait_until(|store| store.reads().iter().any(|read| read.watch.is_some()))
            .await;
        store.append_from_client("s", [1]);
        store.accept_reads("s");
    };
    let ((), activations) = tokio::join!(appends, drive(&run, reads_until("s", 1)));

    assert_eq!(summaries(&activations), [["init"], ["read 1"]]);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 1);
    assert_eq!(store.watches(), []);
}

// A command for the server ends the wait for Records. Core makes the last read immediately, and
// completes the Workflow Task with the command and a watch.
//
// A Timer often limits a read, so its command waits for the end of the read window. Core then makes
// two reads, and the first one waits for a Record.
#[rstest::rstest]
#[case::command(
    ModifyWorkflowProperties {
        upserted_memo: Some(Memo {
            fields: HashMap::from([("read".to_string(), Payload::default())]),
        }),
    }
    .into(),
    LONG_WINDOW,
    1
)]
#[case::timer(
    StartTimer {
        seq: 1,
        start_to_fire_timeout: Some(prost_types::Duration { seconds: 3600, nanos: 0 }),
    }
    .into(),
    SHORT_WINDOW,
    2
)]
#[tokio::test]
async fn a_command_ends_the_wait_for_records_except_a_timer(
    #[case] command: Command,
    #[case] window: Duration,
    #[case] reads: usize,
) {
    let (store, run) = start_with_window("read_and_command", &["s"], window, TASK_TIMEOUT).await;
    let code = |_: &WorkflowActivation| turn([subscribe(1, "s"), command.clone()], [1]);
    steps_until_parked(&run, 1, 1, code).await;

    assert_eq!(store.reads().len(), reads);
    let [watch] = &store.watches()[..] else {
        panic!("expected one watch, found {:?}", store.watches());
    };
    assert!(watch.after_offset.is_empty());
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskScheduled), 1);
}

/// How a run leaves its Worker.
#[derive(Debug, PartialEq)]
enum Leaves {
    Evicted,
    EvictedDuringLastRead,
    WorkerShutDown,
}

// A run that leaves its Worker while it waits for Records ends the wait with a watch, so another
// Worker can go on. It leaves for one of these reasons:
//
// - An eviction. Lang gets it after Core completed the Workflow Task. The eviction can also come
//   while Core already makes the last read.
// - The shutdown of the Worker. It doesn't wait for the end of the read window.
#[rstest::rstest]
#[case::eviction(Leaves::Evicted, LONG_WINDOW)]
#[case::eviction_during_the_last_read(Leaves::EvictedDuringLastRead, SHORT_WINDOW)]
#[case::shutdown(Leaves::WorkerShutDown, LONG_WINDOW)]
#[tokio::test]
async fn a_run_that_leaves_its_worker_parks_with_a_watch(
    #[case] leaves: Leaves,
    #[case] window: Duration,
) {
    let (store, run) = start_with_window("read_leaves", &["s"], window, TASK_TIMEOUT).await;
    store.append_from_client("s", [1]);
    store.hold_last_reads("s");
    let mut workflow = reads_until("s", 2);
    step(&run, &mut workflow).await;
    step(&run, &mut workflow).await;
    // The first read got Record 1. The second one waits for the next Record, and with the short
    // window a last read follows it.
    let last = leaves == Leaves::EvictedDuringLastRead;
    store
        .wait_until(|store| {
            let reads = store.reads();
            let current = reads
                .last()
                .is_some_and(|read| read.watch.is_some() == last);
            store.waiting_reads() == 1 && reads.len() >= 2 && current
        })
        .await;
    if leaves == Leaves::WorkerShutDown {
        store.accept_reads("s");
        run.core.initiate_shutdown();
        let error = bounded(run.core.poll_workflow_activation()).await;
        assert_matches!(error, Err(PollError::ShutDown));
    } else {
        run.core.request_workflow_eviction(&run.run_id);
        // Core returns this number after it handled the request for the eviction.
        run.core.cached_workflows().await;
        store.accept_reads("s");
        let evicted = step(&run, |_| Turn::default()).await;
        assert!(is_eviction(&evicted), "{evicted}");
    }

    assert_eq!(store.watches(), [watch_after(&run, &store, "s", 0)]);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 1);
    assert_eq!(count_of(&history, EventType::WorkflowTaskScheduled), 1);
}

/// Returns the data of the read markers of each completed Workflow Task in `history`.
fn read_markers(history: &History) -> Vec<Vec<StreamReadMarkerData>> {
    let mut tasks: Vec<Vec<StreamReadMarkerData>> = vec![];
    for event in &history.events {
        match &event.attributes {
            Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => tasks.push(vec![]),
            Some(Attributes::MarkerRecordedEventAttributes(marker))
                if marker.marker_name == STREAM_READ_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                let marker = StreamReadMarkerData::from_json_payload(data).unwrap();
                tasks.last_mut().unwrap().push(marker);
            }
            _ => {}
        }
    }
    tasks
}

// History has one marker for each Workflow Task that delivered something. The marker has the place
// of each delivery and a hash of the Records, but no Record.
//
// 1. The first Workflow Task delivers two pages of Stream `s`, in its second and third activation.
// 2. The second one delivers the refusal of a read from a Stream that doesn't exist.
// 3. The third one delivers nothing.
// 4. The last one delivers one more page of Stream `s`.
#[tokio::test]
async fn history_has_a_marker_for_each_workflow_task_that_delivered() {
    let (store, run) = start_with_window("read_marker", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.append_from_client("s", [1, 2, 3]);
    let two_at_a_time = SubscribeStream {
        max_records: 2,
        ..subscribe_to(STORE, 1, "s")
    };
    let mut workflow = |activation: &WorkflowActivation| match &summary(activation)[0][..] {
        "init" => turn([two_at_a_time.clone().into()], [1]),
        "signal missing" => turn([subscribe(2, "missing")], [2]),
        _ => turn([], [1]),
    };
    let one = steps_until_parked(&run, 3, 1, &mut workflow).await;
    run.signal("missing").await;
    let two = steps_until_parked(&run, 2, 2, &mut workflow).await;
    run.signal("nothing").await;
    steps_until_parked(&run, 1, 3, &mut workflow).await;
    store.append_from_client("s", [4]);
    run.signal("record").await;
    let four = steps_until_parked(&run, 2, 4, &mut workflow).await;

    let delivery = |activation: &WorkflowActivation, activation_index, result| StreamReadDelivery {
        activation_index,
        // The delivery moves the Workflow clock.
        time: activation.timestamp,
        result: Some(result),
    };
    let [
        ResolveStreamRead {
            status: Some(Status::Failed(refusal)),
            ..
        },
    ] = &reads(&two)[..]
    else {
        panic!("expected a refusal, received {two:?}");
    };
    let refusal = StreamFailure {
        reason: refusal.reason().as_str_name().to_string(),
        message: refusal.message.clone(),
    };
    let entry = |seq, stream_id: &str, after_offset, deliveries| StreamReadEntry {
        seq,
        stream_id: stream_id.to_string(),
        store: STORE.to_string(),
        after_offset,
        deliveries,
        hash: vec![],
    };
    let pages = vec![
        delivery(&one[1], 1, ReadResult::Records(2)),
        delivery(&one[2], 2, ReadResult::Records(1)),
    ];
    let refused = vec![delivery(&two[1], 1, ReadResult::Failure(refusal))];
    let last_page = vec![delivery(&four[1], 1, ReadResult::Records(1))];
    let mut hashes = vec![];
    let entries = read_markers(&run.history().await).into_iter().map(|task| {
        let entries = task.into_iter().flat_map(|marker| marker.subscriptions);
        let entries = entries.map(|mut entry| {
            hashes.push(mem::take(&mut entry.hash).len());
            entry
        });
        entries.collect::<Vec<_>>()
    });
    assert_eq!(
        Vec::from_iter(entries),
        [
            vec![entry(1, "s", vec![], pages)],
            vec![entry(2, "missing", vec![], refused)],
            vec![],
            vec![entry(1, "s", store.offset("s", 2), last_page)],
        ]
    );
    // The hash has one version byte and 16 bytes, for any number of Records.
    assert_eq!(hashes, [17, 0, 17]);
}
