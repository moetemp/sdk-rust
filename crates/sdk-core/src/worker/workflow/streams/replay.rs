//! Reads the Records a replay delivers to Workflow code.
//!
//! A read marker holds no Records, because a page can be far larger than a History event may be.
//! For each page it holds the offset the page starts after, the Record count and a digest (see
//! [`digest`](super::digest)). Replay must deliver the same Records as the original run, or Workflow
//! code could take a different branch, so it reads them from the Store again and checks the digest
//! before the machines deliver the page. Records that changed or are gone fail with a
//! `StreamReplayError`, so the Store must keep the Records for as long as the Workflow can replay.
//!
//! # Parts
//!
//! A History can have more Records than fit in memory, so replay reads them a part at a time, and
//! reads the next part only once Workflow code has received the one before it. A part is the next
//! read markers whose recorded bytes fit in one Workflow Task's Record budget, and at least one
//! marker. For example, with a 16 MiB budget and markers that recorded 10, 4 and 8 MiB, the first
//! part takes the first two markers and the next part the third. The machines can peek the next
//! Workflow Task's markers before Workflow code has received the part before them, so a replay
//! holds the Records of at most two parts.

use super::{
    StreamRuntimes,
    digest::{Digest, digest},
    is_outage,
    marker::{ReadMarker, ReadResult, StreamMarker, is_read_marker, peeked_marker},
    reads::MAX_TASK_RECORD_BYTES,
};
use crate::worker::{
    WorkerConfig,
    workflow::{
        NextPageReq, PermittedWFT, UnstoredWftFailInfo, WFMachinesError, WftFailureKind,
        history_update::{HistoryPaginator, HistoryUpdate},
        wft_extraction::{FetchedPage, HistfetchRC, WFTExtractorOutput},
    },
};
use backon::{BackoffBuilder, ExponentialBuilder};
use futures_util::{
    StreamExt,
    future::{self, Either},
    stream,
};
use prost::Message;
use std::{
    collections::{HashMap, VecDeque},
    pin::pin,
    sync::Arc,
    time::Duration,
};
use temporalio_common::protos::{
    coresdk::workflow_completion,
    temporal::api::{failure::v1::failure::FailureInfo, history::v1::HistoryEvent},
};
use temporalio_streams::{
    AnyReason, ReadReason,
    proto::{ReadRecordsRequest, StreamRecord, sdk::StreamRef},
    record::field_len,
};
use tokio::{sync::watch, time::Instant};
use tracing::debug;

/// How long replay retries a Store that is down before it fails the Workflow Task.
const REPLAY_RETRY_BOUND: Duration = Duration::from_secs(3);
/// How many of a part's entries read their Records from the Store at a time.
const REPLAY_CONCURRENCY: usize = 8;
/// How many runs read their replay Records at a time, across the Worker.
pub(crate) const REPLAY_READ_RUNS: usize = 4;
/// Jitter on a retry wait, so many runs don't retry in lockstep.
const RETRY_RANDOMIZATION: f64 = 0.2;
/// The longest error message a replay failure records.
const MAX_MESSAGE_BYTES: usize = 2000;

/// Why a replay can't deliver the Records of a read entry.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ReplayError {
    /// The Store has fewer or other Records after the entry's offset than the original run
    /// received.
    Gone(String),
    /// The Store didn't answer, or this Worker can't read from it, so another attempt may still
    /// read the Records.
    Unavailable(String),
}

impl From<ReplayError> for WFMachinesError {
    fn from(error: ReplayError) -> Self {
        match error {
            ReplayError::Gone(message) => WFMachinesError::StreamReplay(message),
            ReplayError::Unavailable(message) => WFMachinesError::Stream(message),
        }
    }
}

/// The failure type of a [`WFMachinesError::StreamReplay`], which a Worker can be configured to
/// fail the Workflow for. History keeps the type, so it must never change.
const STREAM_REPLAY_ERROR_TYPE: &str = "StreamReplayError";

pub(crate) fn set_replay_failure_type(failure: &mut workflow_completion::Failure) {
    if let Some(FailureInfo::ApplicationFailureInfo(info)) = failure
        .failure
        .as_mut()
        .and_then(|failure| failure.failure_info.as_mut())
    {
        info.r#type = STREAM_REPLAY_ERROR_TYPE.to_string();
    }
}

pub(crate) fn is_stream_replay_failure(failure: &workflow_completion::Failure) -> bool {
    let info = failure
        .failure
        .as_ref()
        .and_then(|failure| failure.failure_info.as_ref());
    matches!(info, Some(FailureInfo::ApplicationFailureInfo(info))
        if info.r#type == STREAM_REPLAY_ERROR_TYPE)
}

/// The Records replay read for each read entry of one marker, by entry index. `None` for an entry
/// that needs no Records, such as a failure or an empty page.
pub(crate) type MarkerReads = Vec<Option<Result<Vec<StreamRecord>, ReplayError>>>;

/// The Records replay read for the read markers of a History.
#[derive(Debug, Default)]
pub(crate) struct ReplayReads {
    /// Maps a marker's event id to the Records read for its entries.
    pub(crate) reads: HashMap<i64, MarkerReads>,
    /// The event id of the first read marker whose Records haven't been read yet.
    pub(crate) unread: Option<i64>,
}

impl ReplayReads {
    /// Whether `update` has a read marker with no Records yet, which replay must read before the
    /// machines apply the events.
    pub(crate) fn needed_by(update: &HistoryUpdate) -> bool {
        update.stream_reads.is_none() && update.get_events().iter().any(is_read_marker)
    }

    pub(crate) fn take(&mut self, event_id: i64) -> MarkerReads {
        self.reads.remove(&event_id).unwrap_or_default()
    }

    pub(crate) fn extend(&mut self, part: ReplayReads) {
        self.reads.extend(part.reads);
        self.unread = part.unread;
    }
}

/// A read of the Records a replay needs for its History's markers. The Worker's task slots bound
/// these reads, since each is for a task holding a slot.
#[derive(derive_more::Debug)]
pub(in crate::worker::workflow) enum StreamRecordsReq {
    /// The first part, for a run new to the cache, before it replays.
    #[debug("NewRun")]
    NewRun(Box<PermittedWFT>, Arc<HistfetchRC>),
    /// The next part, for a completion waiting for it.
    #[debug("NextPart")]
    NextPart(Box<NextPageReq>, Arc<HistfetchRC>),
    /// The first part of a new History page, for a completion waiting for it.
    #[debug("HistoryPage")]
    HistoryPage(Box<NextPageReq>, HistoryUpdate, Arc<HistfetchRC>),
}

impl StreamRecordsReq {
    pub(in crate::worker::workflow) fn failure_context(
        &self,
    ) -> (String, Option<UnstoredWftFailInfo>, Arc<HistfetchRC>) {
        match self {
            Self::NewRun(pwft, rc) => {
                let work = &pwft.work;
                let info = UnstoredWftFailInfo {
                    task_token: work.task_token.clone(),
                    workflow_id: work.execution.workflow_id.clone(),
                    attempt: work.attempt,
                    workflow_type: work.workflow_type.clone(),
                    kind: WftFailureKind::for_history_fetch(work.legacy_query.is_some()),
                };
                (work.execution.run_id.clone(), Some(info), rc.clone())
            }
            Self::NextPart(req, rc) | Self::HistoryPage(req, _, rc) => {
                (req.paginator.run_id.clone(), None, rc.clone())
            }
        }
    }

    pub(in crate::worker::workflow) async fn read(self) -> WFTExtractorOutput {
        let (req, update, rc) = match self {
            Self::NewRun(mut pwft, rc) => {
                let PermittedWFT {
                    work, paginator, ..
                } = pwft.as_mut();
                ReplayReader::read_first_part(paginator, &mut work.update).await;
                return WFTExtractorOutput::FetchResult(*pwft, rc);
            }
            Self::NextPart(mut req, rc) => {
                let reader = req.paginator.stream_reader.as_mut();
                let reader = reader.expect("A paginator with unread Stream Records has a reader");
                let reads = reader.read_next().await;
                (req, FetchedPage::StreamRecords(reads), rc)
            }
            Self::HistoryPage(mut req, mut update, rc) => {
                ReplayReader::read_first_part(&mut req.paginator, &mut update).await;
                (req, FetchedPage::History(update), rc)
            }
        };
        WFTExtractorOutput::NextPage {
            paginator: req.paginator,
            update,
            span: req.span,
            rc,
        }
    }
}

/// A read marker whose Records haven't been read yet.
#[derive(Debug)]
struct UnreadMarker {
    event_id: i64,
    /// The number of read entries in the marker.
    len: usize,
    /// The read entries that need Records from the Store.
    entries: Vec<UnreadEntry>,
}

impl UnreadMarker {
    /// The Record bytes the entries recorded. History sets them, so they can be any size.
    fn recorded_bytes(&self) -> usize {
        let bytes = self
            .entries
            .iter()
            .fold(0_u64, |sum, entry| sum.saturating_add(entry.record_bytes));
        usize::try_from(bytes).unwrap_or(usize::MAX)
    }
}

/// What replay needs from a read entry to read its Records again.
#[derive(Debug)]
struct UnreadEntry {
    /// The entry's index among its marker's read entries.
    index: usize,
    stream: StreamRef,
    after_offset: Vec<u8>,
    count: u64,
    digest: Digest,
    record_bytes: u64,
}

/// Reads the Records of one run's read markers for its replay, a part at a time.
#[derive(Debug)]
pub(crate) struct ReplayReader {
    runtimes: StreamRuntimes,
    unread: VecDeque<UnreadMarker>,
}

impl ReplayReader {
    pub(crate) fn new(runtimes: StreamRuntimes) -> Self {
        let unread = VecDeque::new();
        Self { runtimes, unread }
    }

    /// Queues the read markers of `events`, and returns the Record bytes they recorded.
    pub(crate) fn queue<'a>(&mut self, events: impl Iterator<Item = &'a HistoryEvent>) -> u64 {
        let mut recorded = 0_u64;
        for event in events {
            let Some(Ok(StreamMarker::Read(ReadMarker { reads, .. }))) = peeked_marker(event)
            else {
                continue;
            };
            let unread = |(index, entry): (usize, &super::marker::ReadEntry)| {
                let ReadResult::Page {
                    record_count,
                    digest,
                    record_bytes,
                } = &entry.result
                else {
                    return None;
                };
                Some(UnreadEntry {
                    index,
                    stream: entry.stream.clone(),
                    after_offset: entry.after_offset.clone(),
                    count: u64::from(record_count.get()),
                    digest: *digest,
                    record_bytes: record_bytes.get(),
                })
            };
            let entries: Vec<UnreadEntry> = reads.iter().enumerate().filter_map(unread).collect();
            recorded = entries
                .iter()
                .fold(recorded, |sum, e| sum.saturating_add(e.record_bytes));
            if !entries.is_empty() {
                self.unread.push_back(UnreadMarker {
                    event_id: event.event_id,
                    len: reads.len(),
                    entries,
                });
            }
        }
        recorded
    }

    pub(crate) fn has_unread(&self) -> bool {
        !self.unread.is_empty()
    }

    /// Reads the Records of the next part (see the module docs).
    pub(crate) async fn read_next(&mut self) -> ReplayReads {
        let max_bytes = usize::try_from(MAX_TASK_RECORD_BYTES).unwrap_or(usize::MAX);
        let mut reads = ReplayReads::default();
        // Markers are taken by their recorded bytes before any Store call, so the entries of every
        // marker taken can be read concurrently.
        let (mut entries, mut taken_bytes) = (vec![], 0_usize);
        while let Some(marker) = self.unread.pop_front() {
            let marker_bytes = marker.recorded_bytes();
            if !reads.reads.is_empty() && taken_bytes.saturating_add(marker_bytes) > max_bytes {
                self.unread.push_front(marker);
                break;
            }
            taken_bytes = taken_bytes.saturating_add(marker_bytes);
            reads.reads.insert(marker.event_id, vec![None; marker.len]);
            entries.extend(
                marker
                    .entries
                    .into_iter()
                    .map(|entry| (marker.event_id, entry)),
            );
        }
        reads.unread = self.unread.front().map(|marker| marker.event_id);
        // Each Store has its own deadline, so one Store's outage doesn't end reads of another.
        let deadlines: HashMap<String, Deadline> = entries
            .iter()
            .map(|(_, entry)| (entry.stream.store.clone(), Deadline::default()))
            .collect();
        let (reader, deadlines) = (&*self, &deadlines);
        let mut read = stream::iter(entries)
            .map(|(event_id, entry)| async move {
                let deadline = &deadlines[&entry.stream.store];
                (
                    event_id,
                    entry.index,
                    reader.read_entry(&entry, deadline).await,
                )
            })
            .buffer_unordered(REPLAY_CONCURRENCY);
        while let Some((event_id, index, result)) = read.next().await {
            let marker = reads
                .reads
                .get_mut(&event_id)
                .expect("Each entry has its marker");
            marker[index] = Some(result);
        }
        reads
    }

    pub(crate) fn add_to(paginator: &mut HistoryPaginator, config: &WorkerConfig) {
        paginator
            .stream_reader
            .get_or_insert_with(|| Self::new(config.stream_runtimes.clone()));
    }

    async fn read_first_part(paginator: &mut HistoryPaginator, update: &mut HistoryUpdate) {
        if let Some(reader) = &mut paginator.stream_reader {
            let recorded = reader.queue(update.get_events().iter());
            if recorded > 0 {
                debug!(
                    run_id = %paginator.run_id,
                    recorded_bytes = recorded,
                    "The replay reads the Records of the read markers of its History again"
                );
            }
            update.stream_reads = Some(reader.read_next().await);
        }
    }

    async fn read_entry(
        &self,
        entry: &UnreadEntry,
        deadline: &Deadline,
    ) -> Result<Vec<StreamRecord>, ReplayError> {
        let (stream, count) = (&entry.stream, entry.count);
        let range = || {
            format!(
                "the {count} Records of Stream `{}` in Store `{}` after {}",
                stream.id,
                stream.store,
                offset_text(&entry.after_offset)
            )
        };
        let Some(runtime) = self.runtimes.get(&stream.store) else {
            return Err(ReplayError::Unavailable(cut(format!(
                "This Worker has no Stream runtime for the Store `{}`, so it can't read {}",
                stream.store,
                range()
            ))));
        };
        let gone = |why: String| {
            ReplayError::Gone(cut(format!("The Store doesn't have {}: {why}", range())))
        };
        let settings = self.runtimes.settings(&stream.store);
        let recorded = usize::try_from(entry.record_bytes).unwrap_or(usize::MAX);
        let mut records: Vec<StreamRecord> = vec![];
        let mut bytes = 0_usize;
        let mut request = ReadRecordsRequest {
            stream_id: stream.id.clone(),
            after_offset: entry.after_offset.clone(),
            ..Default::default()
        };
        let mut waits = retry_waits(&settings);
        while (records.len() as u64) < count {
            let left = count - records.len() as u64;
            request.max_records = i32::try_from(left).unwrap_or(i32::MAX);
            // Past the recorded bytes the hint is 0, which means no cap, so a replay whose Records
            // grew reads the rest in pages of the Store's size.
            request.max_bytes = i64::try_from(recorded.saturating_sub(bytes)).unwrap_or(i64::MAX);
            let read = runtime.read_records(&request);
            let read = tokio::time::timeout(settings.try_deadline, read);
            // Once the deadline passes, no try starts, and one in flight stops.
            let answer = match future::select(pin!(deadline.passed()), pin!(read)).await {
                Either::Left((first_error, _)) => {
                    return Err(ReplayError::Unavailable(cut(format!(
                        "The Store is unavailable, so the replay can't read {} within \
                         {REPLAY_RETRY_BOUND:?} of its first failed try: {first_error}",
                        range()
                    ))));
                }
                Either::Right((answer, _)) => answer,
            };
            let error = match answer {
                Ok(Ok(page)) => {
                    waits = retry_waits(&settings);
                    let Some(last) = page.records.last() else {
                        return Err(gone(format!("it has only {} of them", records.len())));
                    };
                    let page_bytes = page
                        .records
                        .iter()
                        .map(|record| field_len(record.encoded_len()));
                    bytes = bytes.saturating_add(page_bytes.sum::<usize>());
                    if bytes as u64 > MAX_TASK_RECORD_BYTES {
                        return Err(gone(
                            "its Records exceed the Workflow read byte limit".to_string(),
                        ));
                    }
                    request.after_offset.clone_from(&last.offset);
                    records.extend(page.records);
                    continue;
                }
                // These say what this Worker can't do, not what the Store lost, so another Worker
                // may still read the Records.
                Ok(Err(error))
                    if matches!(
                        error.reason,
                        ReadReason::Other(
                            AnyReason::FormatTooNew
                                | AnyReason::InvalidArgument
                                | AnyReason::Unsupported
                        )
                    ) =>
                {
                    return Err(ReplayError::Unavailable(cut(format!(
                        "This Worker can't read {}: {error}",
                        range()
                    ))));
                }
                Ok(Err(error)) if !is_outage(&error) => {
                    return Err(gone(error.to_string()));
                }
                Ok(Err(error)) => error.to_string(),
                Err(_) => format!("The Store gave no answer in {:?}", settings.try_deadline),
            };
            let left = deadline.start(REPLAY_RETRY_BOUND, error);
            let wait = next_wait(&mut waits);
            tokio::time::sleep(wait.min(left)).await;
        }
        // The runtime trims a live page to the read's `max_records`, so a Store that returns more
        // here must be cut to the recorded count, or the replay digests more Records than the run.
        records.truncate(usize::try_from(count).unwrap_or(usize::MAX));
        if digest(&records) != entry.digest {
            return Err(gone("it has other Records".to_string()));
        }
        Ok(records)
    }
}

/// The exponential backoff a replay retry waits, with jitter so runs don't retry in lockstep.
fn retry_waits(settings: &super::StreamSettings) -> impl Iterator<Item = Duration> {
    ExponentialBuilder::new()
        .with_min_delay(settings.retry_initial_interval)
        .with_factor(2.0)
        .with_max_delay(settings.retry_max_interval)
        .without_max_times()
        .build()
}

fn next_wait(waits: &mut impl Iterator<Item = Duration>) -> Duration {
    let wait = waits.next().unwrap_or_default();
    let jitter = 1.0 + RETRY_RANDOMIZATION * (rand::random::<f64>() - 0.5) * 2.0;
    wait.mul_f64(jitter.max(0.0))
}

/// The deadline of a replay's tries on one Store: the time of the first failed try, the bound
/// after it, and that try's error. A bound past the end of the clock never passes.
#[derive(Default)]
struct Deadline(watch::Sender<Option<(Instant, Duration, String)>>);

impl Deadline {
    /// Starts the deadline `bound` from now, unless a try failed before, and returns the time left.
    fn start(&self, bound: Duration, error: String) -> Duration {
        self.0.send_if_modified(|start| {
            let unset = start.is_none();
            start.get_or_insert_with(|| (Instant::now(), bound, error));
            unset
        });
        let start = self.0.borrow();
        let (from, bound, _) = start.as_ref().expect("The deadline is set");
        bound.saturating_sub(from.elapsed())
    }

    /// The error of the first failed try, once the deadline passes.
    async fn passed(&self) -> String {
        let mut deadline = self.0.subscribe();
        let start = deadline
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|start| start.clone());
        let Some((from, bound, error)) = start else {
            // The sender is gone only as the replay tears down, so let this read lose the race with
            // a plain error instead of panicking a Worker thread.
            return "the replay's deadline ended".to_string();
        };
        // A zero sleep waits for the next timer tick, so a deadline that has passed must return
        // immediately, or a try that fails immediately would win every time.
        let left = bound.saturating_sub(from.elapsed());
        if !left.is_zero() {
            tokio::time::sleep(left).await;
        }
        error
    }
}

pub(crate) fn offset_text(offset: &[u8]) -> String {
    if offset.is_empty() {
        return "the start".to_string();
    }
    let hex: String = offset.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("offset {hex}")
}

/// Cuts a message to [`MAX_MESSAGE_BYTES`] on a character boundary, ending in `...`.
fn cut(mut message: String) -> String {
    if message.len() > MAX_MESSAGE_BYTES {
        let mut end = MAX_MESSAGE_BYTES - "...".len();
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
        message.push_str("...");
    }
    message
}
