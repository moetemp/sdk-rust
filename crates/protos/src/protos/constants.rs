//! Contains various constants that are used by core when storing/serializing data

/// Used as `marker_name` field when recording patch markers
pub const PATCH_MARKER_NAME: &str = "core_patch";

/// Used as `marker_name` field when recording local activity markers
pub const LOCAL_ACTIVITY_MARKER_NAME: &str = "core_local_activity";

/// Used as `marker_name` field when recording the result of a Stream flush
pub const STREAM_FLUSH_MARKER_NAME: &str = "core_stream_flush";

/// Used as `marker_name` field when recording the pages of Stream reads
pub const STREAM_READ_MARKER_NAME: &str = "core_stream_read";

/// Signal name the read watcher sends to force a Workflow Task for a parked read. It carries no
/// input, and Core drops it before Workflow code could see it.
pub const STREAM_WAKE_SIGNAL_NAME: &str = "__temporal_stream_wake";
