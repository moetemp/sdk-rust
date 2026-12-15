//! Workflow Stream reads against a dev server when the Store fails, and at the read time.

use super::{
    HEARTBEAT_TASK_TIMEOUT, complete,
    reads::{fill, read_of},
    store,
};
use crate::common::CoreWfStarter;
use prost::Message;
use std::time::Duration;
use temporalio_common::protos::{
    constants::STREAM_READ_MARKER_NAME,
    coresdk::{
        external_data::{StreamReadMarkerData, stream_read_result},
        workflow_activation::{
            ResolveStreamRead, resolve_stream_read, workflow_activation_job::Variant as Job,
        },
        workflow_commands::workflow_command::Variant as Command,
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        enums::v1::EventType,
        failure::v1::failure::FailureInfo,
        history::v1::{History, history_event::Attributes},
    },
};
use temporalio_sdk_core::StreamSettings;
use temporalio_streams::AnyError;

/// Returns the data of each read marker in `history`.
fn read_markers(history: &History) -> Vec<StreamReadMarkerData> {
    let events = history.events.iter();
    events
        .filter_map(|event| match &event.attributes {
            Some(Attributes::MarkerRecordedEventAttributes(marker))
                if marker.marker_name == STREAM_READ_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                Some(StreamReadMarkerData::decode(&data.data[..]).unwrap())
            }
            _ => None,
        })
        .collect()
}

fn event_types(history: &History) -> Vec<EventType> {
    let events = history.events.iter();
    events.map(|event| event.event_type()).collect()
}

/// Runs a Workflow that reads Stream "s" once with `wait` and completes when the read resolves.
/// Returns the result of the read.
async fn read_once(starter: &mut CoreWfStarter, wait: Duration) -> ResolveStreamRead {
    let core = starter.get_core_worker().await;
    let run_id = starter.start_wf().await;
    let respond = |commands: Vec<Command>| {
        let completion = WorkflowActivationCompletion::from_cmds(run_id.clone(), commands);
        core.complete_workflow_activation(completion)
    };
    let drive = async {
        core.poll_workflow_activation().await.unwrap();
        respond(vec![read_of(1, "s", wait)]).await.unwrap();
        let result = core.poll_workflow_activation().await.unwrap();
        respond(vec![complete()]).await.unwrap();
        result.jobs
    };
    let jobs = tokio::time::timeout(Duration::from_secs(60), drive)
        .await
        .expect("The read never resolved");
    let [job] = &jobs[..] else {
        panic!("{jobs:?}");
    };
    let Some(Job::ResolveStreamRead(result)) = &job.variant else {
        panic!("{jobs:?}");
    };
    result.clone()
}

/// How the Store fails the first tries of a read.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// The Store returns `StoreUnavailable`.
    Outage,
    /// The Store doesn't answer within the try deadline.
    NoAnswer,
    /// The Store panics.
    Panic,
}

// A Store outage fails no Workflow Task. The read retries past the read time until the Store
// answers, and Workflow code receives the Records.
#[rstest::rstest]
#[case::outage(Fault::Outage)]
#[case::no_answer(Fault::NoAnswer)]
#[case::panic(Fault::Panic)]
#[tokio::test]
async fn a_read_retries_through_an_outage_until_the_store_answers(#[case] fault: Fault) {
    let (store, runtimes) = store(&["s"]).await;
    fill(&store, "s", 2).await;
    match fault {
        Fault::Outage => store.fail_reads(AnyError::store_unavailable("The Store is down"), 3),
        Fault::NoAnswer => store.hold_stream("s"),
        Fault::Panic => store.panic_reads(3),
    }
    let settings = StreamSettings::builder()
        .retry_initial_interval(Duration::from_millis(100))
        .retry_max_interval(Duration::from_millis(100))
        .try_deadline(Duration::from_millis(50))
        .build();
    let runtimes = runtimes
        .with_settings(settings)
        .unwrap()
        .with_read_time(Duration::from_millis(200))
        .unwrap();
    let mut starter = CoreWfStarter::new("a_read_retries_through_an_outage");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let released = store.clone();
    let release = async {
        if fault == Fault::NoAnswer {
            // Past the read time, which no longer ends the read.
            released.wait_until(|store| store.reads().len() == 4).await;
            released.release_stream("s");
        }
    };
    let (result, ()) = tokio::join!(read_once(&mut starter, Duration::ZERO), release);
    let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
        panic!("{result:?}");
    };
    assert_eq!(page.records, store.records("s"));
    let history = starter.get_history().await;
    let types = event_types(&history);
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
}

// A read in an outage holds a Workflow Task with no work for the server until its heartbeat. The
// completion records an empty read marker and forces the next Workflow Task, in which the read
// fails at `outage_deadline`. The marker of that Workflow Task records the failure.
#[tokio::test]
async fn a_read_fails_at_the_outage_deadline_after_a_heartbeat() {
    let (store, runtimes) = store(&["s"]).await;
    store.fail_reads(AnyError::store_unavailable("The Store is down"), usize::MAX);
    let settings = StreamSettings::builder()
        .outage_deadline(HEARTBEAT_TASK_TIMEOUT)
        .build();
    let runtimes = runtimes.with_settings(settings).unwrap();
    let mut starter = CoreWfStarter::new("a_read_fails_at_the_outage_deadline");
    starter.workflow_options.task_timeout = Some(HEARTBEAT_TASK_TIMEOUT);
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let result = read_once(&mut starter, Duration::ZERO).await;
    let Some(resolve_stream_read::Status::Failed(failure)) = &result.status else {
        panic!("{result:?}");
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = &failure.failure_info else {
        panic!("{failure:?}");
    };
    assert_eq!(
        (info.r#type.as_str(), info.non_retryable),
        ("stream_store_unavailable", false)
    );
    let history = starter.get_history().await;
    let types = event_types(&history);
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
    let [heartbeat, failed] = &read_markers(&history)[..] else {
        panic!("{history:?}");
    };
    assert!(heartbeat.reads.is_empty(), "{heartbeat:?}");
    let [entry] = &failed.reads[..] else {
        panic!("{failed:?}");
    };
    let Some(stream_read_result::Result::Failure(recorded)) = &entry.result else {
        panic!("{entry:?}");
    };
    assert_eq!(recorded.message, "The Store is down");
}

// A read asks the Store to wait for a Record only for a share of the read time it has left, so a
// Store that keeps to that wait answers before the read time ends. Workflow code then receives an
// empty page marked `wait_cut`, and can read again from the same offset.
#[tokio::test]
async fn a_read_waits_on_the_store_only_within_its_read_time() {
    let (store, runtimes) = store(&["s"]).await;
    let read_time = Duration::from_millis(200);
    let runtimes = runtimes.with_read_time(read_time).unwrap();
    let mut starter = CoreWfStarter::new("a_read_waits_on_the_store_only_within_its_read_time");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let result = read_once(&mut starter, Duration::from_secs(60)).await;
    let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
        panic!("{result:?}");
    };
    assert!(page.records.is_empty() && page.wait_cut, "{result:?}");
    let waits: Vec<Duration> = store
        .reads()
        .iter()
        .map(|read| read.wait.unwrap().try_into().unwrap())
        .collect();
    let [wait] = waits[..] else {
        panic!("{waits:?}");
    };
    assert!(!wait.is_zero() && wait < read_time, "{wait:?}");
}
