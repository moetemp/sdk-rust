//! The state machine of one Stream subscription, from its `SubscribeStream` command to its end.
//!
//! The states say what Core does for the subscription in the Store. The run decides when to read
//! and when to deliver a page, because that depends on all its subscriptions and on the Workflow
//! Task (see `stream_reads`). A subscription has at most one read call and one page at a time.
//!
//! Workflow code can stop awaiting a subscription while its read waits. The read goes on, and the
//! next time that Workflow code awaits the subscription, Core uses its result.

use super::{
    EventInfo, HistEventData, MachineError, OnEventWrapper, StateMachine, TransitionResult,
    WFMachinesAdapter, fsm, workflow_machines::MachineResponse,
};
use crate::worker::workflow::{
    WFMachinesError, fatal, nondeterminism,
    streams::{
        StreamEffect, Subscription,
        manager::{ReadCall, StreamCall},
        read_failure,
    },
};
use prost::Message;
use std::time::{Duration, Instant};
use temporalio_common::protos::{
    coresdk::{
        external_data::StreamFailure,
        workflow_activation::{ResolveStreamRead, StreamRecords, resolve_stream_read},
    },
    temporal::api::enums::v1::CommandType,
};
use temporalio_streams::proto::{ReadRecordsRequest, StreamRecord};

/// The least time between a small page and the next read. Records that come one by one then share an
/// activation and a Store call.
const SMALL_PAGE_PAUSE: Duration = Duration::from_millis(100);
/// The time between a read that found the storage service down and the next one. It doubles with
/// each failure, up to the maximum.
const FIRST_RETRY_PAUSE: Duration = Duration::from_millis(100);
const MAX_RETRY_PAUSE: Duration = Duration::from_secs(1);

fsm! {
    pub(super) name StreamSubscriptionMachine;
    command StreamSubscriptionCommand;
    error WFMachinesError;
    shared_state SharedState;

    // The Store can have Records after the cursor.
    Idle --(Read(ReadLimits), shared on_read) --> Reading;
    // The last read found no Record.
    CaughtUp --(Read(ReadLimits), shared on_read) --> Reading;

    Reading --(Returned(ReadResult), shared on_returned) --> PageReady;
    Reading --(Returned(ReadResult), shared on_returned) --> CaughtUp;
    Reading --(Returned(ReadResult), shared on_returned) --> Idle;

    PageReady --(Deliver(Instant), shared on_deliver) --> Idle;
    // A refusal ends the subscription.
    PageReady --(Deliver(Instant), shared on_deliver) --> Ended;

    Idle --(Cancel) --> Ended;
    CaughtUp --(Cancel) --> Ended;
    Reading --(Cancel, on_cancel) --> Ended;
    PageReady --(Cancel) --> Ended;
}

/// What a read has for Workflow code.
#[derive(Debug, Clone)]
pub(super) enum Page {
    /// At least one Record.
    Records(Vec<StreamRecord>),
    /// The Store refused the read.
    Refused(StreamFailure),
}

/// The result of a read call.
#[derive(Debug)]
pub(super) enum ReadResult {
    Page(Page),
    NoRecord,
    /// The storage service was down at this time, or it didn't respond.
    Unavailable(Instant),
}

/// How much the next read call reads, and until when it waits for a Record.
#[derive(Debug, Clone, Copy)]
pub(super) struct ReadLimits {
    pub(super) max_bytes: i64,
    pub(super) until: Instant,
}

pub(super) fn new_stream_subscription(subscription: Subscription) -> StreamSubscriptionMachine {
    let shared = SharedState {
        subscription,
        awaited: false,
        call: 0,
        not_before: None,
        failures: 0,
    };
    StreamSubscriptionMachine::from_parts(Idle.into(), shared)
}

impl StreamSubscriptionMachine {
    pub(super) fn subscription(&self) -> &Subscription {
        &self.shared_state.subscription
    }

    /// Returns true if Workflow code awaits the subscription and it hasn't ended.
    pub(super) fn is_awaited(&self) -> bool {
        self.shared_state.awaited && !self.has_ended()
    }

    pub(super) fn set_awaited(&mut self, awaited: bool) {
        self.shared_state.awaited = awaited;
    }

    pub(super) fn has_ended(&self) -> bool {
        matches!(self.state(), StreamSubscriptionMachineState::Ended(_))
    }

    /// Returns true while the Store hasn't responded to the read call.
    pub(super) fn is_reading(&self) -> bool {
        matches!(self.state(), StreamSubscriptionMachineState::Reading(_))
    }

    pub(super) fn has_page(&self) -> bool {
        matches!(self.state(), StreamSubscriptionMachineState::PageReady(_))
    }

    /// Returns true if `call` is the read call that waits for a response. The response to a call that
    /// Core stopped can still arrive.
    pub(super) fn waits_for(&self, call: u32) -> bool {
        self.is_reading() && self.shared_state.call == call
    }

    pub(super) fn handle(
        &mut self,
        event: StreamSubscriptionMachineEvents,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        let event_name = event.to_string();
        let commands = OnEventWrapper::on_event_mut(self, event).map_err(|e| match e {
            MachineError::InvalidTransition => fatal!(
                "Invalid transition of Stream subscription {} on {event_name} in {}",
                self.shared_state.subscription.seq,
                self.state()
            ),
            MachineError::Underlying(e) => e,
        })?;
        let mut responses = vec![];
        for command in commands {
            responses.extend(self.adapt_response(command, None)?);
        }
        Ok(responses)
    }
}

#[derive(Clone)]
pub(super) struct SharedState {
    /// The command of the subscription. Its `after_offset` is the cursor, which moves to the last
    /// Record of each page that Core delivers.
    subscription: Subscription,
    /// Workflow code awaits the subscription.
    awaited: bool,
    /// The number of the last read call.
    call: u32,
    /// When the next read call can start.
    not_before: Option<Instant>,
    /// The number of read calls since the last one that the storage service responded to.
    failures: u32,
}

#[derive(Debug, derive_more::Display)]
pub(super) enum StreamSubscriptionCommand {
    #[display("Read")]
    Read(ReadCall),
    #[display("StopRead")]
    StopRead,
    #[display("Deliver")]
    Deliver(resolve_stream_read::Status),
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Idle;

impl Idle {
    fn on_read(
        self,
        shared: &mut SharedState,
        limits: ReadLimits,
    ) -> StreamSubscriptionMachineTransition<Reading> {
        shared.call += 1;
        let subscription = &shared.subscription;
        let call = ReadCall {
            seq: subscription.seq,
            call: shared.call,
            store: subscription.stream.store.clone(),
            not_before: shared.not_before.take(),
            until: limits.until,
            request: ReadRecordsRequest {
                stream_id: subscription.stream.id.clone(),
                after_offset: subscription.after_offset.clone(),
                max_records: subscription.max_records,
                max_bytes: limits.max_bytes.min(subscription.max_bytes),
                ..Default::default()
            },
        };
        TransitionResult::commands([StreamSubscriptionCommand::Read(call)])
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct CaughtUp;

impl CaughtUp {
    fn on_read(
        self,
        shared: &mut SharedState,
        limits: ReadLimits,
    ) -> StreamSubscriptionMachineTransition<Reading> {
        Idle.on_read(shared, limits)
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Reading;

impl Reading {
    fn on_returned(
        self,
        shared: &mut SharedState,
        result: ReadResult,
    ) -> StreamSubscriptionMachineTransition<PageReadyOrCaughtUpOrIdle> {
        let state = match result {
            ReadResult::Page(page) => PageReady(page).into(),
            ReadResult::NoRecord => CaughtUp.into(),
            ReadResult::Unavailable(now) => {
                let pause = FIRST_RETRY_PAUSE * (1 << shared.failures.min(4));
                shared.failures += 1;
                shared.not_before = Some(now + pause.min(MAX_RETRY_PAUSE));
                return TransitionResult::ok([], Idle.into());
            }
        };
        shared.failures = 0;
        TransitionResult::ok([], state)
    }

    fn on_cancel(self) -> StreamSubscriptionMachineTransition<Ended> {
        TransitionResult::commands([StreamSubscriptionCommand::StopRead])
    }
}

#[derive(Debug, Clone, derive_more::Display)]
#[display("PageReady")]
pub(super) struct PageReady(Page);

impl PageReady {
    fn on_deliver(
        self,
        shared: &mut SharedState,
        now: Instant,
    ) -> StreamSubscriptionMachineTransition<IdleOrEnded> {
        let records = match self.0 {
            Page::Records(records) => records,
            Page::Refused(failure) => {
                let failed = resolve_stream_read::Status::Failed(read_failure(&failure));
                let deliver = StreamSubscriptionCommand::Deliver(failed);
                return TransitionResult::ok([deliver], Ended.into());
            }
        };
        let subscription = &mut shared.subscription;
        let bytes: usize = records.iter().map(Message::encoded_len).sum();
        let small = records.len() * 2 < subscription.max_records as usize
            && bytes as i64 * 2 < subscription.max_bytes;
        shared.not_before = small.then(|| now + SMALL_PAGE_PAUSE);
        if let Some(last) = records.last() {
            subscription.after_offset = last.offset.clone();
        }
        let records = resolve_stream_read::Status::Records(StreamRecords { records });
        TransitionResult::ok([StreamSubscriptionCommand::Deliver(records)], Idle.into())
    }
}

#[derive(Debug, Default, Clone, derive_more::Display)]
pub(super) struct Ended;

impl From<Idle> for Ended {
    fn from(_: Idle) -> Self {
        Self
    }
}

impl From<CaughtUp> for Ended {
    fn from(_: CaughtUp) -> Self {
        Self
    }
}

impl From<PageReady> for Ended {
    fn from(_: PageReady) -> Self {
        Self
    }
}

impl WFMachinesAdapter for StreamSubscriptionMachine {
    fn adapt_response(
        &self,
        my_command: Self::Command,
        _event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        let seq = self.shared_state.subscription.seq;
        Ok(vec![match my_command {
            StreamSubscriptionCommand::Read(call) => {
                MachineResponse::Stream(StreamEffect::Read(StreamCall::Read(call)))
            }
            StreamSubscriptionCommand::StopRead => {
                MachineResponse::Stream(StreamEffect::Read(StreamCall::StopRead { seq }))
            }
            StreamSubscriptionCommand::Deliver(status) => ResolveStreamRead {
                seq,
                status: Some(status),
            }
            .into(),
        }])
    }
}

// A subscription has no command for the server and no event in History, so no event converts.
impl TryFrom<HistEventData> for StreamSubscriptionMachineEvents {
    type Error = WFMachinesError;

    fn try_from(e: HistEventData) -> Result<Self, Self::Error> {
        Err(nondeterminism!(
            "StreamSubscriptionMachine does not handle {}",
            e.event
        ))
    }
}

impl TryFrom<CommandType> for StreamSubscriptionMachineEvents {
    type Error = WFMachinesError;

    fn try_from(c: CommandType) -> Result<Self, Self::Error> {
        Err(nondeterminism!(
            "StreamSubscriptionMachine does not handle command type {c:?}"
        ))
    }
}
