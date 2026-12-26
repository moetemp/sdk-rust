//! What a run keeps for the Stream subscriptions of its Workflow code, and the checks of the read
//! commands.
//!
//! Each subscription has a state machine, `StreamSubscriptionMachine`. This module has the values
//! that all subscriptions of the run share.

use super::{Work, WorkflowStreamState, checked};
use crate::worker::workflow::{WFMachinesError, WFT_HEARTBEAT_TIMEOUT_FRACTION};
use std::time::{Duration, Instant};
use temporalio_common::protos::coresdk::workflow_commands::SubscribeStream;
use temporalio_streams::{AnyReason, ids::validate_offset, proto::sdk::StreamRef};

/// Maximum number of Records in one page.
const MAX_PAGE_RECORDS: u32 = 256;
/// Maximum size of the Records in one page, except for a single larger Record.
const MAX_PAGE_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum time that a Workflow Task stays open for reads, from the end of its replay.
///
/// A Signal, an Update, an Activity result and a Query of the run wait for the end of the Workflow
/// Task, so this is also the longest delay that a busy Stream causes for them.
const MAX_TASK_TIME: Duration = Duration::from_secs(8);

/// A valid `SubscribeStream` command.
#[derive(Clone, Debug)]
pub(in crate::worker::workflow) struct Subscription {
    pub(in crate::worker::workflow) seq: u32,
    pub(in crate::worker::workflow) stream: StreamRef,
    pub(in crate::worker::workflow) after_offset: Vec<u8>,
    pub(in crate::worker::workflow) max_records: i32,
    pub(in crate::worker::workflow) max_bytes: i64,
}

/// Why a Workflow Task in which Workflow code awaits a subscription has to complete.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::worker::workflow) enum TaskEnd {
    /// The Workflow Task took too long, or Core can't read at all. Core makes no last read and asks
    /// for a new Workflow Task.
    Limit,
    /// Something else waits for the completion. Core makes the last reads now. If one finds a
    /// Record, Core asks for a new Workflow Task and delivers it there.
    Hurry,
    /// The Streams are quiet, so Core makes the last reads. If one finds a Record, Core delivers it
    /// and the Workflow Task goes on.
    Quiet,
}

/// What else the run has to do in its Workflow Task. It can end the wait for Records.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::worker::workflow) struct RunState {
    /// A query waits for lang. Its answer completes the Workflow Task, so no page can go before it.
    pub(in crate::worker::workflow) query_waits: bool,
    /// The run has to leave the cache.
    pub(in crate::worker::workflow) evicts: bool,
    /// The Worker shuts down.
    pub(in crate::worker::workflow) shuts_down: bool,
}

/// The values that all subscriptions of a run share.
#[derive(Default)]
pub(in crate::worker::workflow) struct Reads {
    /// The `seq` of the last `SubscribeStream` command. A new subscription's `seq` must be greater.
    last_seq: u32,
    pub(in crate::worker::workflow) run: RunState,
    /// When Core received the last Workflow Task.
    received_at: Option<Instant>,
    /// When the live Workflow Task has to complete, if Workflow code awaits a subscription. `None`
    /// until the replay before it ends.
    limit: Option<Instant>,
    /// The end of the read window. Until then, Core waits for a Record of a quiet Stream. The
    /// window goes on in the next Workflow Task if Core asked for that one. `None` means that it
    /// ended.
    window: Option<Instant>,
    /// The Workflow Task delivered a page or a refusal.
    pub(in crate::worker::workflow) delivered: bool,
    /// Core made the last reads because of [`TaskEnd::Hurry`], and makes no other read in the
    /// Workflow Task until it delivers a page.
    pub(in crate::worker::workflow) made_last_reads: bool,
    /// Why Core can't read a Stream, if a deploy has to fix it. Core fails the Workflow Task with it.
    pub(in crate::worker::workflow) setup_failure: Option<String>,
}

impl Reads {
    pub(in crate::worker::workflow) fn task_received(&mut self, at: Instant) {
        self.received_at = Some(at);
        self.limit = None;
    }

    /// Returns the time since Core received the Workflow Task.
    pub(in crate::worker::workflow) fn time_since_received(&self, now: Instant) -> Duration {
        self.received_at.map_or(Duration::ZERO, |at| now - at)
    }

    /// Starts the time for reads in a Workflow Task with this `timeout`, once the replay before it
    /// ended. Returns false if it already started.
    pub(in crate::worker::workflow) fn task_went_live(
        &mut self,
        now: Instant,
        timeout: Option<Duration>,
    ) -> bool {
        let (Some(received_at), None) = (self.received_at, self.limit) else {
            return false;
        };
        let limit = now + MAX_TASK_TIME;
        let heartbeat =
            timeout.map(|timeout| received_at + timeout.mul_f32(WFT_HEARTBEAT_TIMEOUT_FRACTION));
        self.limit = Some(heartbeat.map_or(limit, |heartbeat| heartbeat.min(limit)));
        self.delivered = false;
        self.made_last_reads = false;
        true
    }

    /// Notes that Core delivered a page.
    pub(in crate::worker::workflow) fn page_delivered(&mut self) {
        self.delivered = true;
        self.made_last_reads = false;
    }

    /// Lets Core wait for a Record until `until` at least.
    pub(in crate::worker::workflow) fn extend_window(&mut self, until: Instant) {
        self.window = self.window.max(Some(until));
    }

    /// Ends the read window, because the run doesn't wait for Records in the Worker any more.
    pub(in crate::worker::workflow) fn end_window(&mut self) {
        self.window = None;
    }

    /// Returns the end of the read window if it isn't over.
    pub(in crate::worker::workflow) fn open_window(&self, now: Instant) -> Option<Instant> {
        self.window.filter(|until| now < *until)
    }

    /// Returns when the live Workflow Task has to complete.
    pub(in crate::worker::workflow) fn limit(&self) -> Option<Instant> {
        self.limit
    }

    /// Fails if Workflow code never opened subscription `seq`.
    pub(in crate::worker::workflow) fn check_opened(
        &self,
        seq: u32,
    ) -> Result<(), WFMachinesError> {
        if seq == 0 || seq > self.last_seq {
            return Err(WFMachinesError::Stream(format!(
                "Lang never opened Stream subscription {seq}"
            )));
        }
        Ok(())
    }
}

impl WorkflowStreamState {
    /// Returns the length of the read window of `store`.
    pub(in crate::worker::workflow) fn read_window(&self, store: &str) -> Duration {
        self.runtimes.settings(store).read_window
    }

    /// Checks a new `SubscribeStream` command.
    ///
    /// Returns `None` if a command already ended the Workflow or the run stopped its Stream work.
    /// The caller then ignores the command.
    pub(in crate::worker::workflow) fn checked_subscription(
        &mut self,
        command: SubscribeStream,
    ) -> Result<Option<Subscription>, WFMachinesError> {
        if self.work != Work::Running {
            return Ok(None);
        }
        let SubscribeStream {
            seq,
            stream,
            after_offset,
            max_records,
            max_bytes,
        } = command;
        if seq <= self.reads.last_seq {
            return Err(WFMachinesError::Stream(format!(
                "Stream subscription has seq {seq}, and it must be greater than {}",
                self.reads.last_seq
            )));
        }
        self.reads.last_seq = seq;
        let stream = checked(stream, || format!("Stream subscription {seq}"))?;
        // A replay reads the Records again, so it needs the Store too.
        self.runtimes.check_store(&stream)?;
        let offset = format!("The after_offset of Stream subscription {seq}");
        validate_offset(&after_offset, &offset, AnyReason::InvalidArgument)
            .map_err(|error| WFMachinesError::Stream(error.message))?;
        let max_records = match max_records {
            0 => MAX_PAGE_RECORDS,
            max => max.min(MAX_PAGE_RECORDS),
        };
        let max_bytes = match max_bytes {
            0 => MAX_PAGE_BYTES,
            max => max.min(MAX_PAGE_BYTES),
        };
        Ok(Some(Subscription {
            seq,
            stream,
            after_offset,
            max_records: max_records as i32,
            max_bytes: max_bytes as i64,
        }))
    }
}
