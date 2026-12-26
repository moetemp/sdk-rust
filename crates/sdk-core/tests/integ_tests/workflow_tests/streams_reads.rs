//! Stream reads of Workflow code against a dev server.
//!
//! A test takes the place of lang. It polls each activation, and completes it with the commands of
//! its Workflow code and the subscriptions that the code awaits.

use super::streams::{
    STORE, TASK_TIMEOUT, TestRun, append, bounded, complete, count_of, is_eviction, start_with,
    summaries, summary, task_failure,
};
use std::{sync::Arc, time::Duration};
use temporalio_common::protos::{
    coresdk::{
        workflow_activation::{
            ResolveStreamRead, WorkflowActivation, resolve_stream_read::Status,
            workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            CancelStreamSubscription, SubscribeStream, workflow_command::Variant as Command,
        },
        workflow_completion::{
            AwaitedSubscriptions, Success, WorkflowActivationCompletion,
            workflow_activation_completion,
        },
    },
    temporal::api::{
        common::v1::Payload,
        enums::v1::{EventType, WorkflowTaskFailedCause},
        sdk::v1::StreamRef,
    },
};
use temporalio_sdk_core::{
    StreamSettings, Worker,
    test_help::stream_store::{MemoryStore, seq_of},
};
use temporalio_streams::proto::StreamErrorReason as Reason;

/// The Workflow Task timeout of the tests that need several Workflow Tasks in one wait. Core completes
/// a Workflow Task at 80% of it.
const SHORT_TASK_TIMEOUT: Duration = Duration::from_secs(2);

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
    let (store, run) = start_with(
        "reads_in_order",
        &["s"],
        StreamSettings::default(),
        SHORT_TASK_TIMEOUT,
    )
    .await;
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
