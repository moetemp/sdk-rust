//! The state machine of one Stream marker command.
//!
//! Core records one `core_stream_append` marker for each activation with append results. The
//! marker holds all of them, each with the index of its activation. For example, if Workflow code
//! receives the results of appends 1 and 2 in one activation and of append 3 in the next, the
//! completion has two markers: one for 1 and 2, and one for 3. A replay then delivers 1 and 2
//! together and 3 after them, as the first run does. A burst of results adds one event to History,
//! not one per append.
//!
//! Core also records a marker with no result when a Workflow Task completes while an append is
//! still waiting for its result, unless the task already has a Stream marker and no append that
//! started in it is still waiting. The marker records the task as the origin of the appends that
//! started in it, so another Worker sends them again as the same requests. Like any Stream marker,
//! it also makes a replay of the task deliver each result in its recorded activation. See
//! `StreamAppendMachine`.
//!
//! # Why a second machine
//!
//! Core pairs each command that it sends with one machine, and gives a History event to the machine
//! of the command that the event answers. An append sends no command to the server, so the marker
//! command is the only one that its machine could own. But one marker holds the results of several
//! appends, and a marker with no result holds none. So no append machine can own the marker
//! command, and this machine owns it instead. It checks that History has the marker that it sends,
//! and passes the command, and later the marker event, to each append that the marker holds. The
//! state of each append stays in its `StreamAppendMachine`, which the run's `WorkflowStreamState`
//! owns.
//!
//! A Local Activity needs no second machine, because each one has a marker of its own. With a
//! marker for each append, a burst of results would add one History event per append, and a
//! marker with no result would still belong to no append.
//!
//! A replay sends no marker command, so it creates no marker machine. Lookahead finds the marker
//! and gives its results to the appends, and Core matches the marker event by its event id. So a
//! replay doesn't check where a marker sits among the command events.

use super::{
    EventInfo, HistEventData, NewMachineWithCommand, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError,
    streams::{PeekedMarker, marker_details, peeked_marker},
};
use temporalio_common::protos::{
    constants::STREAM_APPEND_MARKER_NAME,
    temporal::api::{command::v1::RecordMarkerCommandAttributes, enums::v1::CommandType},
};

fsm! {
    pub(super) name StreamMarkerMachine;
    command StreamMarkerCommand;
    error WFMachinesError;
    shared_state PeekedMarker;

    Created --(CommandRecordMarker, shared on_command_record_marker) --> CommandIssued;
    CommandIssued --(MarkerRecorded(PeekedMarker), shared on_marker_recorded)
      --> MarkerCommandRecorded;
}

/// Returns the machine and the command of a marker that records `data`. Fails if the data is over
/// the size limit of a marker.
pub(super) fn stream_marker(data: PeekedMarker) -> Result<NewMachineWithCommand, WFMachinesError> {
    let (name, details) = match &data {
        PeekedMarker::Append(append) => (STREAM_APPEND_MARKER_NAME, marker_details(append)?),
    };
    let attrs = RecordMarkerCommandAttributes {
        marker_name: name.to_owned(),
        details,
        ..Default::default()
    };
    Ok(NewMachineWithCommand {
        command: attrs.into(),
        machine: StreamMarkerMachine::from_parts(Created.into(), data).into(),
    })
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamMarkerCommand {
    /// Give the marker command to the appends that the marker holds.
    #[display("Issued")]
    Issued(PeekedMarker),
    /// History has the marker, so its appends are done.
    #[display("Recorded")]
    Recorded(PeekedMarker),
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Created;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct CommandIssued;

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct MarkerCommandRecorded;

impl Created {
    fn on_command_record_marker(
        self,
        data: &mut PeekedMarker,
    ) -> StreamMarkerMachineTransition<CommandIssued> {
        TransitionResult::ok([StreamMarkerCommand::Issued(data.clone())], CommandIssued)
    }
}

impl CommandIssued {
    fn on_marker_recorded(
        self,
        sent: &mut PeekedMarker,
        recorded: PeekedMarker,
    ) -> StreamMarkerMachineTransition<MarkerCommandRecorded> {
        // Only a cached run that another attempt or Worker overtook can see another marker here,
        // so the error fails the Workflow Task, and the run replays.
        if recorded != *sent {
            return TransitionResult::Err(WFMachinesError::Fatal(
                "History has another Stream marker than the one that this run sent".to_string(),
            ));
        }
        TransitionResult::ok(
            [StreamMarkerCommand::Recorded(recorded)],
            MarkerCommandRecorded,
        )
    }
}

impl WFMachinesAdapter for StreamMarkerMachine {
    fn adapt_response(
        &self,
        my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, Self::Error> {
        Ok(vec![match my_command {
            StreamMarkerCommand::Issued(data) => MachineResponse::StreamMarkerIssued(data),
            StreamMarkerCommand::Recorded(data) => MachineResponse::StreamMarkerRecorded(data),
        }])
    }
}

impl TryFrom<HistEventData> for StreamMarkerMachineEvents {
    type Error = WFMachinesError;

    fn try_from(e: HistEventData) -> Result<Self, Self::Error> {
        match peeked_marker(&e.event) {
            Some(data) => Ok(Self::MarkerRecorded(data?)),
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

#[cfg(test)]
mod tests {
    use super::{super::TemporalStateMachine, *};
    use temporalio_common::protos::{
        coresdk::external_data::{StreamAppendMarkerData, StreamAppendOrigin},
        temporal::api::{
            enums::v1::EventType,
            history::v1::{HistoryEvent, MarkerRecordedEventAttributes},
        },
    };

    // A cached run sends a marker, and another attempt of the Workflow Task completes first, with
    // a marker of its own. Workflow code is the same in both, so the error must fail the task and
    // must not fail the Workflow as nondeterministic.
    #[test]
    fn another_marker_in_history_fails_the_task() {
        let marker = |attempt| StreamAppendMarkerData {
            appends: vec![],
            pending_origin: Some(StreamAppendOrigin {
                started_event_id: 3,
                attempt,
                ..Default::default()
            }),
        };
        let mut machine = stream_marker(PeekedMarker::Append(marker(1)))
            .unwrap()
            .machine;
        machine.handle_command(CommandType::RecordMarker).unwrap();
        let attrs = MarkerRecordedEventAttributes {
            marker_name: STREAM_APPEND_MARKER_NAME.to_string(),
            details: marker_details(&marker(2)).unwrap(),
            ..Default::default()
        };
        let event = HistEventData {
            event: HistoryEvent {
                event_type: EventType::MarkerRecorded as i32,
                attributes: Some(attrs.into()),
                ..Default::default()
            },
            replaying: false,
            current_task_is_last_in_history: true,
        };
        let error = machine.handle_event(event).unwrap_err();
        assert!(matches!(error, WFMachinesError::Fatal(_)), "{error:?}");
    }
}
