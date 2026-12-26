//! Drives the Stream subscriptions of a run. It decides when Core reads, when Core delivers a page,
//! and how long the reads keep the Workflow Task open.
//!
//! The state machine of a subscription says what Core does for it in the Store. The decisions here
//! depend on all subscriptions of the run and on its Workflow Task.

use super::{MachineKey, Machines, Result, WFMachinesError, WorkflowMachines};
use crate::worker::workflow::{
    machines::stream_subscription_state_machine::{
        Page, ReadLimits, ReadResult, StreamSubscriptionMachine,
        StreamSubscriptionMachineEvents as Event, new_stream_subscription,
    },
    streams::recorded,
};
use std::{collections::BTreeSet, time::Instant};
use temporalio_common::protos::coresdk::{
    workflow_activation::workflow_activation_job, workflow_commands::SubscribeStream,
};
use temporalio_streams::{AnyReason, ReadError, ReadReason, proto::ReadRecordsResponse};

/// Maximum size of the pages that the read calls of a run ask for together.
const MAX_RUN_READ_BYTES: i64 = 16 * 1024 * 1024;

impl WorkflowMachines {
    pub(super) fn subscribe_stream(&mut self, command: SubscribeStream) -> Result<()> {
        if let Some(subscription) = self.streams.checked_subscription(command)? {
            let seq = subscription.seq;
            let machine = new_stream_subscription(subscription);
            let mkey = self.all_machines.insert(machine.into());
            self.stream_subscriptions.insert(seq, mkey);
        }
        Ok(())
    }

    /// Ends subscription `seq`. Does nothing if it already ended.
    pub(super) fn cancel_stream_subscription(&mut self, seq: u32) -> Result<()> {
        self.streams.reads.check_opened(seq)?;
        match self.stream_subscriptions.get(&seq) {
            Some(mkey) => self.subscription_event(*mkey, Event::Cancel),
            None => Ok(()),
        }
    }

    /// Ends every subscription, because a command ended the Workflow.
    pub(super) fn end_stream_subscriptions(&mut self) -> Result<()> {
        for mkey in self.stream_subscriptions.clone().into_values() {
            self.subscription_event(mkey, Event::Cancel)?;
        }
        Ok(())
    }

    /// Sets the subscriptions that Workflow code awaits.
    pub(crate) fn await_stream_subscriptions(&mut self, seqs: Vec<u32>) -> Result<()> {
        for seq in &seqs {
            self.streams.reads.check_opened(*seq)?;
        }
        let awaited = BTreeSet::from_iter(seqs);
        for (seq, mkey) in self.stream_subscriptions.clone() {
            self.subscription_mut(mkey)
                .set_awaited(awaited.contains(&seq));
        }
        Ok(())
    }

    /// Handles the response of the Store to read call `call` of subscription `seq`.
    pub(super) fn stream_read_returned(
        &mut self,
        seq: u32,
        call: u32,
        response: Result<ReadRecordsResponse, ReadError>,
    ) -> Result<()> {
        let Some(mkey) = self.stream_subscriptions.get(&seq).copied() else {
            return Ok(());
        };
        if !self.subscription(mkey).waits_for(call) {
            return Ok(());
        }
        let result = match response {
            Ok(page) if page.records.is_empty() => ReadResult::NoRecord,
            Ok(page) => ReadResult::Page(Page::Records(page.records)),
            Err(error) => match error.reason {
                ReadReason::NotFound
                | ReadReason::Expired
                | ReadReason::OffsetTooHigh
                | ReadReason::Other(AnyReason::StoreCorrupt) => {
                    ReadResult::Page(Page::Refused(recorded(&error)))
                }
                ReadReason::Other(AnyReason::StoreUnavailable) => {
                    ReadResult::Unavailable(Instant::now())
                }
                // The setup of the Worker or the Store is wrong. A deploy can fix it, so the
                // Workflow must not get an error that it can't undo.
                _ => {
                    let id = &self.subscription(mkey).subscription().stream.id;
                    let failure = format!("Core can't read Stream `{id}`: {error}");
                    self.streams.reads.setup_failure = Some(failure);
                    ReadResult::NoRecord
                }
            },
        };
        self.subscription_event(mkey, Event::Returned(result))
    }

    /// Does what the subscriptions need now. Call it when lang has no outstanding activation and
    /// something changed, for example a read returned.
    ///
    /// It queues the page of each awaited subscription for the next activation. If `query_waits`, a
    /// query goes first, and its answer completes the Workflow Task. Then it starts the next reads.
    pub(crate) fn drive_stream_reads(&mut self, query_waits: bool) -> Result<()> {
        if !self.can_read_streams() {
            return Ok(());
        }
        // A retry of a failed Workflow Task sends its appends again. So Core first completes a
        // Workflow Task that already has something for History, and fails the next one.
        if !self.has_output()
            && let Some(failure) = self.streams.reads.setup_failure.take()
        {
            return Err(WFMachinesError::Stream(failure));
        }
        let now = Instant::now();
        let over = self.stream_reads_are_over(now);
        // Workflow code can reject an Update. History then doesn't have the Update, and a replay has
        // the page alone in its activation.
        let has_update = self
            .drive_me
            .peek_pending_jobs()
            .iter()
            .any(|job| matches!(job.variant, workflow_activation_job::Variant::DoUpdate(_)));
        // Each Workflow Task delivers at least once, so a run with slow replays makes progress.
        let delivers = !query_waits && !has_update && !(over && self.streams.reads.delivered);
        for mkey in self.awaited_subscriptions() {
            if delivers && self.subscription(mkey).has_page() {
                self.subscription_event(mkey, Event::Deliver(now))?;
                self.streams.reads.delivered = true;
            }
        }
        self.start_stream_reads()
    }

    /// Starts a read for each awaited subscription that has no read and no page.
    pub(crate) fn start_stream_reads(&mut self) -> Result<()> {
        let Some(until) = self.streams.reads.limit() else {
            return Ok(());
        };
        if !self.can_read_streams() || self.stream_reads_are_over(Instant::now()) {
            return Ok(());
        }
        let awaited = self.awaited_subscriptions();
        let limits = ReadLimits {
            max_bytes: MAX_RUN_READ_BYTES / awaited.len().max(1) as i64,
            until,
        };
        for mkey in awaited {
            let subscription = self.subscription(mkey);
            if !subscription.is_reading() && !subscription.has_page() {
                self.subscription_event(mkey, Event::Read(limits))?;
            }
        }
        Ok(())
    }

    /// Returns true if the Workflow Task has to complete and reads can't keep it open.
    fn stream_reads_are_over(&self, now: Instant) -> bool {
        let reads = &self.streams.reads;
        reads.setup_failure.is_some() || reads.limit().is_none_or(|limit| now >= limit)
    }

    /// Returns true while the Workflow Task stays open for a read.
    pub(crate) fn stream_reads_hold_task(&self) -> bool {
        self.can_read_streams()
            && !self.stream_reads_are_over(Instant::now())
            && self
                .awaited_subscriptions()
                .into_iter()
                .any(|mkey| self.subscription(mkey).is_reading())
    }

    /// Returns true if Workflow code still awaits Records after this Workflow Task, and nothing but
    /// a new Workflow Task can deliver them.
    pub(super) fn stream_reads_need_next_task(&self) -> bool {
        self.can_read_streams() && !self.awaited_subscriptions().is_empty()
    }

    /// Returns when Core completes the Workflow Task at the latest because of reads. Returns `None`
    /// if Workflow code awaits no subscription.
    pub(crate) fn stream_reads_limit(&self) -> Option<Instant> {
        let limit = self.streams.reads.limit();
        limit.filter(|_| self.stream_reads_need_next_task())
    }

    /// Returns true if the run can read a Stream for Workflow code now. A replay takes the reads from
    /// History, and a replay Worker has no server for the Workflow Task.
    fn can_read_streams(&self) -> bool {
        !self.replaying && !self.worker_config.replay_only && !self.workflow_is_finished()
    }

    /// Returns the open subscriptions that Workflow code awaits, in the order of their `seq`.
    fn awaited_subscriptions(&self) -> Vec<MachineKey> {
        let subscriptions = self.stream_subscriptions.values().copied();
        subscriptions
            .filter(|mkey| self.subscription(*mkey).is_awaited())
            .collect()
    }

    fn subscription_event(&mut self, mkey: MachineKey, event: Event) -> Result<()> {
        if self.subscription(mkey).has_ended() {
            return Ok(());
        }
        let responses = self.subscription_mut(mkey).handle(event)?;
        self.process_machine_responses(mkey, responses)
    }

    fn subscription(&self, mkey: MachineKey) -> &StreamSubscriptionMachine {
        let Machines::StreamSubscriptionMachine(machine) = self.machine(mkey) else {
            unreachable!("The machine is a Stream subscription machine");
        };
        machine
    }

    fn subscription_mut(&mut self, mkey: MachineKey) -> &mut StreamSubscriptionMachine {
        let Machines::StreamSubscriptionMachine(machine) = self.machine_mut(mkey) else {
            unreachable!("The machine is a Stream subscription machine");
        };
        machine
    }
}
