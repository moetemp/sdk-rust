//! The activation index of the Local Activity results inside one Workflow Task.
//!
//! Core counts the activations of each Workflow Task from 0. Every activation counts except empty
//! and query-only ones. The count restarts at each Workflow Task, so such an activation doesn't
//! shift the indexes in later tasks. When an activation delivers a Local Activity result, the
//! marker of that result records the index. A replay has each result until the activation with
//! that index.
//!
//! When no job needs an activation, a replay looks at the results that it still has. If the
//! History has chunking off, the replay raises the index to the next held result. It doesn't send
//! any empty activation.

/// Counts the activations of the current Workflow Task. See the module docs.
#[derive(Default)]
pub(super) struct ActivationOrder {
    /// Index of the next activation in the current Workflow Task.
    index: u64,
}

impl ActivationOrder {
    pub(super) fn start_task(&mut self) {
        self.index = 0;
    }

    pub(super) fn current_index(&self) -> u64 {
        self.index
    }

    pub(super) fn activation_emitted(&mut self, all_query: bool) {
        // Empty and query-only activations leave no History event for replay.
        if !all_query {
            self.index += 1;
        }
    }

    /// Raises the index to the activation of the next recorded result. Then, Core doesn't send any
    /// empty activation before that one.
    pub(super) fn advance_to_next_result(&mut self, local: Option<u64>) {
        if let Some(next) = local {
            self.index = self.index.max(next);
        }
    }
}
