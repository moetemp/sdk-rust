//! The activation index, and the order of the Stream results and Local Activity results inside
//! one activation.
//!
//! Core counts the activations of each Workflow Task from 0. Every activation counts except empty
//! and query-only ones, also one that leaves no trace in History, such as one for a rejected
//! update. The count restarts at each Workflow Task, so such an activation doesn't shift the
//! indexes in later tasks. When an activation delivers a Local Activity result or a Stream result,
//! the marker of that result records the index. A replay holds each result until the activation
//! with that index.
//!
//! When no job needs an activation, a replay looks at the results that it still holds. If the
//! Workflow Task has a Stream marker or the History has chunking off, the replay raises the index
//! to that of the next held result. It sends no empty activation, and Workflow code receives the
//! same results together as in the first run. In any other task, the replay gives every held
//! Local Activity result in the current activation.
//!
//! Inside one activation, Stream results and Local Activity results share one slot of the job
//! order, and Workflow code that races two of them can branch on which one comes first. So their
//! order is the order in which Core receives them, and the marker of each result records its
//! position in the slot as `activation_sub_index`. A replay puts each result back at its
//! position. For example, if Core receives Local Activity 1, then append 1, then Local Activity
//! 2, Workflow code receives them in that order, and their markers record positions 0, 1 and 2.
//!
//! In a Workflow Task with no Stream marker, a replay can give the results of several
//! activations together, so it ignores the positions and queues the Local Activity results in the
//! order of their markers. A marker from older Core records no position either.

/// Counts the activations of the current Workflow Task. See the module docs.
#[derive(Default)]
pub(super) struct ActivationOrder {
    /// The index of the next activation of the Workflow Task. The first one has index 0.
    index: u64,
    /// True if History has a Stream marker in the current Workflow Task, also one with no result.
    /// A replay then gives each result of the task in its recorded activation.
    has_stream_marker: bool,
    /// The lowest recorded index of the Local Activity results that wait for the next activation.
    local_result: Option<u64>,
}

impl ActivationOrder {
    pub(super) fn start_task(&mut self) {
        // Already queued Local Activity jobs keep their recorded indexes until delivery.
        self.index = 0;
        self.has_stream_marker = false;
    }

    pub(super) fn observe_stream_marker(&mut self) {
        self.has_stream_marker = true;
    }

    /// Returns true if a replay must give the results of the task in their recorded activations.
    pub(super) fn preserves_groups(&self, chunking_disabled: bool) -> bool {
        chunking_disabled || self.has_stream_marker
    }

    pub(super) fn has_stream_marker(&self) -> bool {
        self.has_stream_marker
    }

    pub(super) fn current_index(&self) -> u64 {
        self.index
    }

    pub(super) fn activation_emitted(&mut self, all_query: bool) {
        // Empty and query-only activations leave no History event for replay to count. Any other
        // activation takes every queued result.
        if !all_query {
            self.index += 1;
            self.local_result = None;
        }
    }

    /// Raises the index to the first activation that has a recorded result. Core then sends no
    /// empty activation before that one.
    pub(super) fn advance_to_next_result(&mut self, local: Option<u64>, stream: Option<u64>) {
        if let Some(next) = local.into_iter().chain(stream).min() {
            self.index = self.index.max(next);
        }
    }

    /// Returns the index of the activation that delivers the next results. A result that History
    /// has for a later activation waits.
    pub(super) fn result_activation(
        &self,
        next_local_marker: Option<u64>,
        ready_stream: Option<u64>,
    ) -> u64 {
        if !self.has_stream_marker {
            return self.index;
        }
        // One chunk of History can raise the index past several recorded activations. Only the
        // results of the earliest one go into this activation.
        [next_local_marker, ready_stream, self.local_result]
            .into_iter()
            .flatten()
            .fold(self.index, u64::min)
    }

    pub(super) fn queue_local_result(&mut self, index: Option<u64>) {
        self.local_result = self.local_result.into_iter().chain(index).min();
    }
}
