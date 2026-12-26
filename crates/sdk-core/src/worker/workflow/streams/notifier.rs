//! Wakes the parked runs of a Task Queue.
//!
//! A run parks when Workflow code waits for a Record of a quiet Stream. Core then completes the
//! Workflow Task, and leaves a watch in the Store that has the ids in this module.

use sha2::{Digest, Sha256};

/// The Task Queue whose runs a notifier wakes.
#[derive(Debug, Default)]
pub(crate) struct NotifierQueue {
    pub(crate) namespace: String,
    pub(crate) task_queue: String,
}

impl NotifierQueue {
    /// Returns the id of the notifier for the watches in `store`.
    ///
    /// The id is a hash, so it has a fixed length and no character that a Store has to escape.
    pub(super) fn notifier(&self, store: &str) -> String {
        let mut hash = Sha256::new();
        for part in [&self.namespace[..], &self.task_queue, store] {
            // Without its length, the end of one part could move into the next one.
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        let hash = hash.finalize();
        hash.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

/// Returns the id of the watches of a run.
pub(super) fn watch_id(run_id: &str, workflow_id: &str) -> String {
    // The run id comes first, because a Workflow id can have a slash.
    format!("{run_id}/{workflow_id}")
}
