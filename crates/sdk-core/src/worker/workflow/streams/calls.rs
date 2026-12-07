//! The Stream calls of one run.
//!
//! [`WorkflowStreamState`] owns the state machine of each append. It decides which append to a
//! Stream starts next, which activation delivers each result, and what the marker of an activation
//! records. It does no I/O, so a test can drive it step by step. The Worker's
//! [`StreamManager`](super::StreamManager) runs the Store calls that it asks for.
//!
//! # Order
//!
//! The appends to one Stream go to the Store one at a time, in command order. Each Stream, named by
//! its Store and its id, has a queue, and only the first append of a queue runs. The appends to
//! different Streams run side by side.
//!
//! # Activation index
//!
//! A replay must give each result in the same activation as the first run, or a Workflow that
//! races two appends could take another branch. So each marker entry records the index of its
//! activation. The `activation_order` module says how Core counts the index, and how it orders the
//! Stream results and Local Activity results of one activation.
//!
//! # Replay
//!
//! Before the first activation of a Workflow Task, Core looks ahead in History for the markers of
//! the task and gives them to [`WorkflowStreamState::peeked`]. A result whose command Workflow code
//! hasn't issued yet waits for the command. When the replay is over, each append that has no
//! result in History goes live, in `seq` order.
//!
//! A cached run can't take a result that another attempt or Worker recorded. Its live appends wait
//! for the answers of their own Store calls, and only a replaying append takes a result from
//! History. So when a new Workflow Task brings a marker that this run didn't write, Core evicts the
//! run, and the run that replaces it replays from History.

use super::{
    MAX_STORE_NAME_BYTES, StreamRuntimes, TaskState, WorkflowTask,
    manager::{Outcome, Request, StreamResolution},
    marker::PeekedMarker,
};
use crate::worker::workflow::{
    WFMachinesError, machines::stream_append_state_machine::StreamAppendMachine,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fmt,
};
use temporalio_common::protos::coresdk::{
    external_data::{StreamAppendMarkerData, StreamAppendOrigin, StreamAppendResult},
    workflow_activation::workflow_activation_job,
    workflow_commands::AppendToStream,
};
use temporalio_streams::{
    AnyError,
    ids::validate_stream_id,
    proto::{WorkflowProducer, sdk::StreamRef},
};

/// The kind and seq of a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CallKey {
    Append(u32),
}

impl fmt::Display for CallKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallKey::Append(seq) => write!(f, "append {seq}"),
        }
    }
}

/// A Stream result for an activation, with its position among the Stream results and Local
/// Activity resolutions of that activation.
pub(in crate::worker::workflow) struct StreamJob {
    pub(in crate::worker::workflow) sub_index: u32,
    pub(in crate::worker::workflow) job: workflow_activation_job::Variant,
}

/// What Core found in the Stream markers of History, until the replay uses it.
#[derive(Default)]
struct ReplayResults {
    /// The results whose command Workflow code hasn't issued yet, by seq.
    unmatched_appends: HashMap<u32, StreamAppendResult>,
    /// The results whose command came, by the index of the activation that delivers them.
    ready: BTreeSet<(u64, CallKey)>,
    /// The markers by event id. When the replay reaches one of these events, the event goes to
    /// its appends and takes no command from the queue, because a replay sends no marker command.
    markers: HashMap<i64, PeekedMarker>,
}

impl ReplayResults {
    fn has_due_result(&self, activation: u64) -> bool {
        (self.ready.first()).is_some_and(|(index, _)| *index <= activation)
    }

    fn take_due_result(&mut self, activation: u64) -> Option<(u64, CallKey)> {
        if self.has_due_result(activation) {
            self.ready.pop_first()
        } else {
            None
        }
    }

    fn validate_consumed(&self) -> Result<(), WFMachinesError> {
        if let Some(seq) = self.unmatched_appends.keys().min() {
            return Err(WFMachinesError::Nondeterminism(format!(
                "History has a result of Stream {} that Workflow code never issued",
                CallKey::Append(*seq)
            )));
        }
        if let Some((_, call)) = self.ready.first() {
            return Err(WFMachinesError::Nondeterminism(format!(
                "History has a result of Stream {call} that Workflow code never received"
            )));
        }
        Ok(())
    }
}

/// The Stream calls of one run. See the module docs.
pub(in crate::worker::workflow) struct WorkflowStreamState {
    /// The ids of the run. Each append adds the Workflow Task in which it started.
    producer: WorkflowProducer,
    runtimes: StreamRuntimes,
    /// True once a command ended the Workflow or Core evicts the run. The run then starts no call
    /// and delivers no result.
    stopped: bool,
    task: TaskState,
    /// The appends by seq, until History has the marker event of their result. An append whose
    /// result was delivered stays when a command ends the Workflow, because the marker event can
    /// still come.
    appends: BTreeMap<u32, StreamAppendMachine>,
    /// The live appends to each Stream, by Store name and Stream id, in command order. Only the
    /// first one of a queue runs.
    queues: HashMap<(String, String), VecDeque<CallKey>>,
    /// The seq of the last append command. An append with a seq that isn't above it fails.
    last_append: u32,
    /// The live calls whose result waits for an activation.
    done: BTreeSet<CallKey>,
    replay: ReplayResults,
    /// The live results of the current activation, which its marker records.
    marker: StreamAppendMarkerData,
    /// True once the current Workflow Task has a Stream marker.
    marked: bool,
    /// The calls to start and to stop, until the run gives them to the manager.
    requests: Vec<Request>,
}

impl WorkflowStreamState {
    /// Creates the calls of a new run, which writes as the Workflow Producer with these ids.
    pub(crate) fn new(
        namespace: &str,
        workflow_id: &str,
        run_id: &str,
        runtimes: StreamRuntimes,
    ) -> Self {
        Self {
            producer: WorkflowProducer {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
                run_id: run_id.to_string(),
                ..Default::default()
            },
            runtimes,
            stopped: false,
            task: TaskState::NoTask,
            appends: BTreeMap::new(),
            queues: HashMap::new(),
            last_append: 0,
            done: BTreeSet::new(),
            replay: ReplayResults::default(),
            marker: StreamAppendMarkerData::default(),
            marked: false,
            requests: vec![],
        }
    }

    /// Sets the Workflow Task of the run. When a task opens, the first append of each queue
    /// starts.
    pub(crate) fn set_task(&mut self, state: TaskState) {
        if state == TaskState::NoTask {
            self.marked = false;
        }
        self.task = state;
        self.start_heads();
    }

    /// Takes a new `AppendToStream` command. With `replaying`, the run can't start a Store call
    /// now, so the append waits for History.
    pub(crate) fn append(
        &mut self,
        command: AppendToStream,
        replaying: bool,
    ) -> Result<(), WFMachinesError> {
        if self.stopped {
            return Ok(());
        }
        let AppendToStream {
            seq,
            stream,
            bodies,
        } = command;
        // A repeated seq would give two appends one request id, and a Store would treat the
        // second as a resend of the first.
        if seq == 0 {
            return Err(WFMachinesError::Fatal(
                "Stream append has seq 0, and a seq starts at 1".to_string(),
            ));
        }
        if seq <= self.last_append {
            return Err(WFMachinesError::Fatal(format!(
                "Stream append {seq} came after append {}",
                self.last_append
            )));
        }
        self.last_append = seq;
        let call = CallKey::Append(seq);
        let stream = valid_stream(call, stream)?;
        let recorded = self.replay.unmatched_appends.remove(&seq);
        let append = if let Some(entry) = recorded {
            // Lookahead found the result before Workflow code issued the command.
            let mut append = StreamAppendMachine::replaying(seq, stream, bodies);
            let index = append.peek(entry)?;
            self.replay.ready.insert((index, call));
            append
        } else if replaying {
            StreamAppendMachine::replaying(seq, stream, bodies)
        } else {
            let append = StreamAppendMachine::executing(
                seq,
                stream,
                bodies,
                self.task.task(),
                &self.runtimes,
            )?;
            let queue = self.queues.entry(key(append.stream())).or_default();
            queue.push_back(call);
            append
        };
        let queue = key(append.stream());
        self.appends.insert(seq, append);
        self.start_head(&queue);
        Ok(())
    }

    /// Takes the result of a Store call, and starts the next append to the same Stream. Core
    /// orders the results of an activation as it receives them, so the position of this one is the
    /// number of results that already wait, `queued_local_results` in the job queue and the rest
    /// here. Returns false for a result that no append waits for.
    pub(crate) fn resolve(
        &mut self,
        resolution: StreamResolution,
        queued_local_results: usize,
    ) -> bool {
        let StreamResolution {
            call_id,
            seq,
            outcome: Outcome::Append(result),
        } = resolution;
        let Some(append) = self.appends.get_mut(&seq) else {
            return false;
        };
        let sub_index = u32::try_from(queued_local_results + self.done.len()).unwrap_or(u32::MAX);
        if !append.resolve(call_id, result, sub_index) {
            return false;
        }
        let queue = key(append.stream());
        self.done.insert(CallKey::Append(seq));
        // Only the first append of a queue runs, so this one is the first.
        if let Some(calls) = self.queues.get_mut(&queue) {
            calls.pop_front();
            if calls.is_empty() {
                self.queues.remove(&queue);
            }
        }
        self.start_head(&queue);
        true
    }

    /// Returns true if the activation with the index `activation` has a Stream result to deliver.
    pub(in crate::worker::workflow) fn has_jobs(&self, activation: u64) -> bool {
        // A run that stopped its calls delivers no result, even one that History has.
        !self.stopped
            && (self.replay.has_due_result(activation)
                || (self.task.is_open() && !self.done.is_empty()))
    }

    /// Returns the Stream results for the activation with the index `activation`, in the order
    /// of their positions.
    pub(in crate::worker::workflow) fn take_jobs(&mut self, activation: u64) -> Vec<StreamJob> {
        // Another job can need an activation after a command ended the Workflow.
        if self.stopped {
            return vec![];
        }
        let mut jobs = vec![];
        while let Some((index, CallKey::Append(seq))) = self.replay.take_due_result(activation) {
            jobs.push((index, seq, self.deliver_append(seq, index)));
        }
        if self.task.is_open() {
            while let Some(CallKey::Append(seq)) = self.done.pop_first() {
                jobs.push((activation, seq, self.deliver_append(seq, activation)));
            }
        }
        jobs.sort_by_key(|(index, seq, job)| (*index, job.sub_index, *seq));
        jobs.into_iter().map(|(.., job)| job).collect()
    }

    /// Takes a marker that Core found at the event `event_id` when it looked ahead in History.
    /// Each result goes to its append. If Workflow code hasn't issued the command yet, the result
    /// waits for it.
    pub(crate) fn peeked(
        &mut self,
        event_id: i64,
        marker: PeekedMarker,
    ) -> Result<(), WFMachinesError> {
        let PeekedMarker::Append(data) = &marker;
        for append in &data.appends {
            let seq = append.seq;
            if let Some(machine) = self.appends.get_mut(&seq) {
                let index = machine.peek(append.clone())?;
                self.replay.ready.insert((index, CallKey::Append(seq)));
            } else if (self.replay.unmatched_appends)
                .insert(seq, append.clone())
                .is_some()
            {
                return Err(WFMachinesError::Nondeterminism(format!(
                    "History has a second result of Stream append {seq}"
                )));
            }
        }
        self.replay.markers.insert(event_id, marker);
        Ok(())
    }

    /// Takes the event `event_id` if lookahead found a Stream marker there, and returns true.
    /// The run that replays sent no command for that marker, so the event must not go to the
    /// command queue.
    pub(crate) fn replayed_marker_event(&mut self, event_id: i64) -> Result<bool, WFMachinesError> {
        let Some(marker) = self.replay.markers.remove(&event_id) else {
            return Ok(false);
        };
        self.marker_recorded(&marker)?;
        Ok(true)
    }

    /// Takes a marker event of History. Fails if Workflow code hasn't received each result that
    /// the markers of the Workflow Task have, because Workflow code then changed.
    pub(crate) fn marker_recorded(&mut self, data: &PeekedMarker) -> Result<(), WFMachinesError> {
        self.replay.validate_consumed()?;
        let PeekedMarker::Append(data) = data;
        if let Some(origin) = data.pending_origin {
            let task = WorkflowTask::from(origin);
            // An append from an earlier Workflow Task has its origin already, and keeps it.
            for append in self.appends.values_mut() {
                append.restore_origin(task);
            }
        }
        for entry in &data.appends {
            let mut append = self.appends.remove(&entry.seq).ok_or_else(|| {
                WFMachinesError::Nondeterminism(format!(
                    "History has the marker event of Stream append {}, which this run doesn't have",
                    entry.seq
                ))
            })?;
            append.marker_recorded()?;
        }
        Ok(())
    }

    /// Gives the marker command to the machine of each append in `data`.
    pub(crate) fn command_record_marker(
        &mut self,
        data: &PeekedMarker,
    ) -> Result<(), WFMachinesError> {
        let PeekedMarker::Append(data) = data;
        for entry in &data.appends {
            self.appends
                .get_mut(&entry.seq)
                .ok_or_else(|| {
                    WFMachinesError::Nondeterminism(format!(
                        "A Stream marker has no append {}",
                        entry.seq
                    ))
                })?
                .command_record_marker()?;
        }
        Ok(())
    }

    /// Makes each append live that History has no result for, once the replay is over. An append
    /// that started in an earlier Workflow Task keeps that task as its origin.
    pub(crate) fn start_unrecorded_operations(&mut self) -> Result<(), WFMachinesError> {
        // A command with a Store name and one without can be for the same Stream, so the appends
        // enter the queues in seq order.
        for (&seq, append) in &mut self.appends {
            if append.encountered_non_replay_wft(self.task.task(), &self.runtimes)? {
                self.queues
                    .entry(key(append.stream()))
                    .or_default()
                    .push_back(CallKey::Append(seq));
            }
        }
        self.start_heads();
        Ok(())
    }

    /// Drops each unfinished call, because a command ended the Workflow or Core evicts the run.
    /// Core drops a running Local Activity in the same way. After an eviction, the run that
    /// replays sends those appends again. The results that were already delivered stay in their
    /// markers.
    pub(crate) fn stop(&mut self) {
        // A call that Core didn't send yet must not start.
        self.requests
            .retain(|request| matches!(request, Request::Stop(_)));
        let requests = &mut self.requests;
        self.appends.retain(|_, append| {
            requests.extend(append.call_id().map(Request::Stop));
            append.is_delivered()
        });
        self.stopped = true;
        self.queues.clear();
        self.done.clear();
    }

    /// Returns true while Workflow code waits for the result of an append. The run then needs
    /// another Workflow Task.
    pub(crate) fn needs_next_task(&self) -> bool {
        self.appends.values().any(|append| !append.is_delivered())
    }

    /// Returns the number of live calls that keep the Workflow Task open, as a running Local
    /// Activity does.
    pub(crate) fn outstanding(&self) -> usize {
        self.appends
            .values()
            .filter(|append| append.holds_task())
            .count()
    }

    /// Returns the index of the first activation that has a result from History to deliver.
    pub(crate) fn next_ready_activation(&self) -> Option<u64> {
        self.replay.ready.first().map(|(at, _)| *at)
    }

    /// Returns the marker of the live results that the last [`Self::take_jobs`] delivered, if
    /// there were any.
    pub(crate) fn take_marker(&mut self) -> Option<StreamAppendMarkerData> {
        (!self.marker.appends.is_empty()).then(|| std::mem::take(&mut self.marker))
    }

    /// Returns the current Workflow Task as an origin, if Workflow code still waits for the
    /// result of an append that started in it.
    fn pending_origin(&self) -> Option<StreamAppendOrigin> {
        let task = self.task.task()?;
        (self.appends.values())
            .any(|append| !append.is_delivered() && append.origin() == Some(task))
            .then(|| task.into())
    }

    /// Returns the marker with no result that a completion of the Workflow Task needs while a
    /// live append is unfinished. The marker records the task as the origin of the appends that
    /// started in it, so that another Worker can send them again as the same requests. Like any
    /// Stream marker, it also makes a replay of the task deliver each result in its recorded
    /// activation. Returns `None` if the task already has a Stream marker and no append that
    /// started in it is still waiting for its result.
    pub(crate) fn take_completion_marker(&mut self) -> Option<PeekedMarker> {
        if self.done.is_empty() && self.outstanding() == 0 {
            return None;
        }
        let pending_origin = self.pending_origin();
        if self.marked && pending_origin.is_none() {
            return None;
        }
        self.marked = true;
        Some(PeekedMarker::Append(StreamAppendMarkerData {
            pending_origin,
            appends: vec![],
        }))
    }

    pub(crate) fn take_requests(&mut self) -> Vec<Request> {
        std::mem::take(&mut self.requests)
    }

    fn deliver_append(&mut self, seq: u32, index: u64) -> StreamJob {
        let append = self
            .appends
            .get_mut(&seq)
            .expect("A ready append has a machine");
        let (job, sub_index, entry) = append.deliver(index);
        if let Some(entry) = entry {
            self.marker.appends.push(entry);
            self.marked = true;
        }
        StreamJob {
            sub_index,
            job: job.into(),
        }
    }

    /// Starts the first append of each queue. The run does this when a Workflow Task opens and
    /// when the replay is over.
    fn start_heads(&mut self) {
        if !self.task.is_open() {
            return;
        }
        let heads: Vec<CallKey> = (self.queues.values())
            .filter_map(|queue| queue.front().copied())
            .collect();
        for call in heads {
            self.start(call);
        }
    }

    fn start_head(&mut self, queue: &(String, String)) {
        if !self.task.is_open() {
            return;
        }
        if let Some(&call) = self.queues.get(queue).and_then(VecDeque::front) {
            self.start(call);
        }
    }

    fn start(&mut self, call: CallKey) {
        let CallKey::Append(seq) = call;
        if let Some(call) = self
            .appends
            .get_mut(&seq)
            .and_then(|append| append.start(&self.producer))
        {
            self.requests.push(Request::Run(call));
        }
    }
}

/// Returns the Stream of a command. A command with no Stream, with a Stream id that isn't valid,
/// or with a Store name that is too long fails its Workflow Task.
fn valid_stream(call: CallKey, stream: Option<StreamRef>) -> Result<StreamRef, WFMachinesError> {
    let stream =
        stream.ok_or_else(|| WFMachinesError::Fatal(format!("Stream {call} has no Stream")))?;
    let checked = validate_stream_id(&stream.id).and_then(|()| {
        if stream.store.len() > MAX_STORE_NAME_BYTES {
            return Err(AnyError::invalid_argument(format!(
                "The Store name has {} bytes, more than {MAX_STORE_NAME_BYTES}",
                stream.store.len()
            )));
        }
        Ok(())
    });
    checked.map_err(|error| {
        WFMachinesError::Fatal(format!("Stream {call} is invalid: {}", error.message))
    })?;
    Ok(stream)
}

fn key(stream: &StreamRef) -> (String, String) {
    (stream.store.clone(), stream.id.clone())
}
