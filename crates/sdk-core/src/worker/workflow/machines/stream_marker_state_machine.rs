//! The state machine of one Stream marker command.
//!
//! Each `FlushStream` has one `core_stream_flush` marker, in the activation that delivers its
//! result, with the index of that activation. A Workflow Task completion also records a
//! `core_stream_flush` marker with `seq` 0 for each Stream with an append that no marker of the
//! Workflow Task covers. Each Workflow Task that delivers read results has one `core_stream_read`
//! marker, whose command gains the entries of each later delivery until the completion.
//!
//! Each command sent to the server has one machine. This one owns a marker command and checks
//! that the marker in History has its data. Replay sends the same marker commands for the results
//! of `FlushStream` as the first run, built from the results that lookahead found. It sends no
//! marker with `seq` 0, so `WorkflowMachines` applies such an event with no command.

use super::{
    EventInfo, HistEventData, NewMachineWithCommand, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError,
    streams::{ReadEntry, StreamMarker, marker_details, peeked_marker},
};
use std::collections::HashMap;
use temporalio_common::protos::{
    constants::{STREAM_FLUSH_MARKER_NAME, STREAM_READ_MARKER_NAME},
    temporal::api::{
        command::v1::RecordMarkerCommandAttributes, common::v1::Payloads, enums::v1::CommandType,
    },
};

fsm! {
    pub(super) name StreamMarkerMachine;
    command StreamMarkerCommand;
    error WFMachinesError;
    shared_state StreamMarker;

    Created --(CommandRecordMarker) --> CommandIssued;
    CommandIssued --(MarkerRecorded(StreamMarker), shared on_marker_recorded)
      --> MarkerCommandRecorded;
}

/// The machine and command for a marker recording `marker`.
pub(super) fn stream_marker(marker: StreamMarker) -> NewMachineWithCommand {
    let marker_name = match marker {
        StreamMarker::Flush(_) => STREAM_FLUSH_MARKER_NAME,
        StreamMarker::Read(_) => STREAM_READ_MARKER_NAME,
    };
    let attrs = RecordMarkerCommandAttributes {
        marker_name: marker_name.to_owned(),
        details: marker_details(&marker),
        ..Default::default()
    };
    NewMachineWithCommand {
        command: attrs.into(),
        machine: StreamMarkerMachine::from_parts(Created.into(), marker).into(),
    }
}

impl StreamMarkerMachine {
    /// Adds `reads` to the entries of a read marker whose command the run hasn't reported yet.
    /// Returns the details of the command with them.
    pub(super) fn add_reads(&mut self, reads: Vec<ReadEntry>) -> HashMap<String, Payloads> {
        let StreamMarker::Read(marker) = &mut self.shared_state else {
            panic!("Only a read marker takes read entries");
        };
        marker.reads.extend(reads);
        marker_details(&self.shared_state)
    }
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamMarkerCommand {}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Created;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct CommandIssued;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct MarkerCommandRecorded;

impl From<Created> for CommandIssued {
    fn from(_: Created) -> Self {
        Self
    }
}

impl CommandIssued {
    fn on_marker_recorded(
        self,
        sent: &mut StreamMarker,
        recorded: StreamMarker,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        if recorded == *sent {
            return TransitionResult::default();
        }
        let message = match (&recorded, &*sent) {
            // Changed Workflow code issued a `FlushStream` in another activation, or with another
            // result, than History has. The two markers show which field differs.
            (StreamMarker::Flush(recorded), StreamMarker::Flush(sent)) => format!(
                "History has the Stream flush marker {recorded:?}, and this run sent {sent:?}"
            ),
            // Changed Workflow code issued other reads, or received their results in other
            // activations, than History has.
            (StreamMarker::Read(recorded), StreamMarker::Read(sent)) => {
                let pairs = recorded.reads.iter().zip(&sent.reads);
                let at = pairs
                    .take_while(|(recorded, sent)| recorded == sent)
                    .count();
                format!(
                    "History has the Stream read marker entry {:?} at {at}, and this run sent {:?}",
                    recorded.reads.get(at),
                    sent.reads.get(at)
                )
            }
            _ => "History has a Stream marker of another kind than this run sent".to_string(),
        };
        TransitionResult::Err(WFMachinesError::Nondeterminism(message))
    }
}

impl WFMachinesAdapter for StreamMarkerMachine {
    fn adapt_response(
        &self,
        _my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, Self::Error> {
        Ok(vec![])
    }
}

impl TryFrom<HistEventData> for StreamMarkerMachineEvents {
    type Error = WFMachinesError;

    fn try_from(e: HistEventData) -> Result<Self, Self::Error> {
        match peeked_marker(&e.event).transpose()? {
            Some(marker) => Ok(Self::MarkerRecorded(marker)),
            None => Err(WFMachinesError::Nondeterminism(format!(
                "StreamMarkerMachine does not handle {}",
                e.event
            ))),
        }
    }
}

impl TryFrom<CommandType> for StreamMarkerMachineEvents {
    type Error = WFMachinesError;

    fn try_from(c: CommandType) -> Result<Self, Self::Error> {
        match c {
            CommandType::RecordMarker => Ok(Self::CommandRecordMarker),
            _ => Err(WFMachinesError::Nondeterminism(format!(
                "StreamMarkerMachine does not handle command type {c:?}"
            ))),
        }
    }
}
