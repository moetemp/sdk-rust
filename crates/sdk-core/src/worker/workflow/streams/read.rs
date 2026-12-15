//! The answer of the Store to a live read, and the job that delivers a read result.

use super::{
    digest::digest,
    failure_of,
    marker::{ReadEntry, ReadResult},
};
use prost::Message;
use std::num::{NonZeroU32, NonZeroU64};
use temporalio_common::protos::coresdk::{
    external_data::StreamFailure,
    workflow_activation::{ResolveStreamRead, StreamPage, resolve_stream_read},
};
use temporalio_streams::{proto::StreamRecord, record::field_len};

/// What the Store call of a live read returned, with the Records of its page.
#[derive(Debug)]
pub(crate) struct ReadAnswer {
    pub(crate) result: ReadResult,
    pub(crate) records: Vec<StreamRecord>,
}

impl ReadAnswer {
    /// The answer of a page of `records`, or of a refusal.
    pub(crate) fn new(answer: Result<Vec<StreamRecord>, StreamFailure>) -> Self {
        let records = match answer {
            Ok(records) => records,
            Err(failure) => {
                return Self {
                    result: ReadResult::Failure(failure),
                    records: vec![],
                };
            }
        };
        // The runtime trims a page to the `max_records` of its read, which is an `i32`.
        let count = u32::try_from(records.len()).expect("A page has at most `i32::MAX` Records");
        let result = match NonZeroU32::new(count) {
            None => ReadResult::Empty,
            Some(record_count) => {
                let bytes = u64::try_from(record_bytes(&records))
                    .expect("The size of a page fits in a `u64`");
                ReadResult::Page {
                    record_count,
                    digest: digest(&records),
                    record_bytes: NonZeroU64::new(bytes)
                        .expect("A page with Records has a nonzero size"),
                }
            }
        };
        Self { result, records }
    }

    /// The empty page of a read whose wait the read time cut.
    pub(crate) fn cut() -> Self {
        Self {
            result: ReadResult::Cut,
            records: vec![],
        }
    }
}

/// Returns the size of `records` as a Store counts it for the `max_bytes` of a page, with the
/// framing bytes of each Record.
pub(crate) fn record_bytes(records: &[StreamRecord]) -> usize {
    records
        .iter()
        .map(|record| field_len(record.encoded_len()))
        .sum()
}

/// Builds the job that delivers the read result of `entry` to Workflow code, with `records` as
/// its page.
pub(crate) fn read_job(entry: &ReadEntry, records: Vec<StreamRecord>) -> ResolveStreamRead {
    let page = |wait_cut| resolve_stream_read::Status::Page(StreamPage { records, wait_cut });
    let status = match &entry.result {
        ReadResult::Page { .. } | ReadResult::Empty => page(false),
        ReadResult::Cut => page(true),
        ReadResult::Failure(failure) => resolve_stream_read::Status::Failed(failure_of(failure)),
    };
    ResolveStreamRead {
        seq: entry.seq,
        status: Some(status),
    }
}
