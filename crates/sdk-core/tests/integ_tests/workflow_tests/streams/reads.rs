//! Workflow Stream reads against a dev server, so the server writes the History.

use super::{STORE, complete, store};
use crate::common::CoreWfStarter;
use std::{collections::HashMap, time::Duration};
use temporalio_common::protos::{
    coresdk::{
        workflow_activation::{resolve_stream_read, workflow_activation_job::Variant as Job},
        workflow_commands::{
            ModifyWorkflowProperties, ReadStream, workflow_command::Variant as Command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        common::v1::{Memo, Payload},
        enums::v1::EventType,
    },
};
use temporalio_sdk_core::{StreamSettings, test_help::stream_store::MemoryStore};
use temporalio_streams::{
    StreamStore,
    proto::{
        AppendRecord, AppendRecordsRequest, ClientProducer, Producer, producer::Kind,
        sdk::StreamRef,
    },
};

/// Appends `count` Records to Stream `id` as a client.
pub(super) async fn fill(store: &MemoryStore, id: &str, count: usize) {
    let producer = Producer {
        kind: Some(Kind::Client(ClientProducer {
            namespace: "default".to_string(),
            id: "test".to_string(),
        })),
    };
    let records = (0..count)
        .map(|at| AppendRecord {
            body: Some(Payload::from(at.to_be_bytes().to_vec())),
        })
        .collect();
    let fill = AppendRecordsRequest {
        stream_id: id.to_string(),
        producer: Some(producer),
        records,
    };
    store.append_records(&fill, "").await.unwrap();
}

/// Returns the read of Stream `id` from its start that waits up to `wait` for a Record.
pub(super) fn read_of(seq: u32, id: &str, wait: Duration) -> Command {
    ReadStream {
        seq,
        stream: Some(StreamRef {
            id: id.to_string(),
            store: STORE.to_string(),
        }),
        wait: Some(wait.try_into().unwrap()),
        ..Default::default()
    }
    .into()
}

// A read with no wait whose Store doesn't answer within the read time asks the Store once more,
// because only the Store can say that the Stream has no Record. The second call receives the
// Records, and the Workflow Task records them in its read marker.
#[tokio::test]
async fn a_read_with_no_wait_receives_the_answer_of_the_store() {
    let (store, runtimes) = store(&["s"]).await;
    fill(&store, "s", 2).await;
    store.hold_stream("s");
    // Only the read time can end the held try, not its try deadline.
    let settings = StreamSettings::builder()
        .try_deadline(Duration::from_secs(600))
        .build();
    let runtimes = runtimes
        .with_settings(settings)
        .unwrap()
        .with_read_time(Duration::from_millis(200))
        .unwrap();
    let mut starter = CoreWfStarter::new("a_read_with_no_wait_receives_the_answer");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let read = vec![read_of(1, "s", Duration::ZERO)];
        let completion = WorkflowActivationCompletion::from_cmds(init.run_id.clone(), read);
        core.complete_workflow_activation(completion).await.unwrap();
        // The second request is the one that the read makes when the read time ends.
        store.wait_until(|store| store.reads().len() == 2).await;
        store.release_stream("s");
        let page = core.poll_workflow_activation().await.unwrap();
        let completion = WorkflowActivationCompletion::from_cmds(page.run_id, vec![complete()]);
        core.complete_workflow_activation(completion).await.unwrap();
        page.jobs
    };
    let jobs = tokio::time::timeout(Duration::from_secs(30), drive)
        .await
        .expect("The read never ended");
    let [job] = &jobs[..] else {
        panic!("{jobs:?}");
    };
    let Some(Job::ResolveStreamRead(result)) = &job.variant else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
        panic!("{result:?}");
    };
    assert_eq!(page.records, store.records("s"));
    let waits: Vec<bool> = store
        .reads()
        .iter()
        .map(|read| read.wait.is_some())
        .collect();
    assert_eq!(waits, [false, false]);
    let history = starter.get_history().await;
    let types: Vec<EventType> = history.events.iter().map(|e| e.event_type()).collect();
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

// A memo upsert is work for the server, so the completion of the first Workflow Task doesn't wait
// for the read. It checks the read first, and the check delivers the Records of the Stream.
#[tokio::test]
async fn a_read_with_a_memo_upsert_in_the_first_task_receives_its_page() {
    let (store, runtimes) = store(&["s"]).await;
    fill(&store, "s", 3).await;
    let mut starter = CoreWfStarter::new("a_read_with_a_memo_upsert");
    starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let core = starter.get_core_worker().await;
    starter.start_wf().await;
    let drive = async {
        let init = core.poll_workflow_activation().await.unwrap();
        let fields = HashMap::from([("k".to_string(), Payload::from(vec![1]))]);
        let memo = ModifyWorkflowProperties {
            upserted_memo: Some(Memo { fields }),
        };
        let commands = vec![memo.into(), read_of(1, "s", Duration::from_secs(30))];
        let completion = WorkflowActivationCompletion::from_cmds(init.run_id, commands);
        core.complete_workflow_activation(completion).await.unwrap();
        let page = core.poll_workflow_activation().await.unwrap();
        let completion = WorkflowActivationCompletion::from_cmds(page.run_id, vec![complete()]);
        core.complete_workflow_activation(completion).await.unwrap();
        page.jobs
    };
    let jobs = tokio::time::timeout(Duration::from_secs(20), drive)
        .await
        .expect("The read received no page");
    let [job] = &jobs[..] else {
        panic!("{jobs:?}");
    };
    let Some(Job::ResolveStreamRead(result)) = &job.variant else {
        panic!("{jobs:?}");
    };
    let Some(resolve_stream_read::Status::Page(page)) = &result.status else {
        panic!("{result:?}");
    };
    assert_eq!(page.records, store.records("s"));
    let history = starter.get_history().await;
    let types: Vec<EventType> = history.events.iter().map(|e| e.event_type()).collect();
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::WorkflowPropertiesModified,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionCompleted,
    ];
    assert_eq!(types, expected);
}
