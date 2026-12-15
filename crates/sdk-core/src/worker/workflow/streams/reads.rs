//! The `ReadStream` commands of a run.
//!
//! A read asks the Store for one page, the Records after `after_offset`, up to `max_records` of
//! them and `max_bytes` of their size. Core makes one Store call for each read, and the answer
//! returns to the run as a local input, as the answer of a flush does. The result takes its
//! position among the results of its activation on arrival, and its activation index at delivery.
//!
//! # Workflow Task
//!
//! A read can wait for a Record, so Workflow code sees a new Record soon after a writer appends
//! it. Such a read must not hold its Workflow Task open for the whole wait, and it must not ask
//! for a Workflow Task while its Stream has nothing new.
//!
//! * The reads of a Workflow Task hold it open for its read time at most. A read that still waits
//!   for a Record when the read time ends receives an empty page with `wait_cut` set. The call of
//!   the read ends itself, so the run needs no timer for it (see `manager`).
//! * A read holds the Workflow Task only while the Workflow Task has no work for the server.
//!   Otherwise the completion waits only for a check of each running read, one Store call with no
//!   wait and a short deadline. So a completion stops no read that the Store has Records for.
//! * A completion that asks for no new Workflow Task stops each read with no result. The read
//!   starts again when the next Workflow Task opens.
//! * After the heartbeat of a Workflow Task, no read starts and no result is delivered until the
//!   next Workflow Task, so a read doesn't delay the completion at the heartbeat.
//! * A read whose Store call is in an outage goes on across Workflow Tasks, as an unanswered flush
//!   does, and the read time doesn't end it. It holds a Workflow Task with no work for the server
//!   until its heartbeat, and each completion asks for a new Workflow Task. After the outage
//!   deadline the read fails with `StoreUnavailable`, and the marker records the failure.
//! * After an empty page, the next read from the same Stream and offset in the Workflow Task runs
//!   as a check, and so does a read that starts after the read time. If the check finds nothing,
//!   the read waits for the next Workflow Task. So a loop that reads again after each empty page
//!   holds the Workflow Task for one `wait` at most.
//!
//! # Limits
//!
//! One Workflow Task delivers at most [`MAX_TASK_READ_RESULTS`] read results,
//! [`MAX_TASK_RECORD_BYTES`] of Records and [`MAX_READ_MARKER_BYTES`] of marker. The results fit in
//! the order of their positions, up to the first one that doesn't fit. The rest wait for the next
//! Workflow Task, and the completion asks for one. A read that starts after the last result that
//! fits waits for the next Workflow Task too.
//!
//! # Marker
//!
//! The `core_stream_read` marker of a Workflow Task has an entry for each read result that it
//! delivered. The first delivery creates the marker command, before the commands of its
//! activation, and each later delivery adds its entries to that command.

use super::{
    StreamItem, StreamKey, Work, WorkflowStreamState, checked, key,
    manager::{ReadAheadCall, ReadAheadOutcome, ReadCall, ReadMode, ReadOutcome},
    marker::{ReadEntry, ReadMarker, ReadResult},
    read::{ReadAnswer, record_bytes},
    replay::MarkerReads,
};
use crate::worker::workflow::{WFMachinesError, WFT_HEARTBEAT_TIMEOUT_FRACTION};
use prost::Message;
use std::{
    collections::HashSet,
    mem,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
use temporalio_common::protos::coresdk::{
    external_data::StreamReadSource, workflow_commands::ReadStream,
};
use temporalio_streams::{
    AnyReason,
    ids::validate_offset,
    proto::{ReadRecordsRequest, StreamRecord, sdk::StreamRef},
    record::field_len,
};

/// The id of the next Store call of a read. A read id is unique within the process, so a late
/// answer to an evicted run can't match a read of the run that replaced it.
static READ_IDS: AtomicU64 = AtomicU64::new(0);

/// The page size of a read whose command sets no `max_records`.
const DEFAULT_PAGE_RECORDS: i32 = 256;

/// The page size in bytes of a read whose command sets no `max_bytes`.
const DEFAULT_PAGE_BYTES: i64 = 4 << 20;

/// The most Record bytes that one Workflow Task delivers across all of its reads.
pub(super) const MAX_TASK_RECORD_BYTES: u64 = 16 << 20;

/// The most read results that one Workflow Task delivers. Without it, Workflow code that reads an
/// empty Stream in a loop with no wait would receive result after result in one Workflow Task.
const MAX_TASK_READ_RESULTS: usize = 256;

/// The most bytes of entries and Streams in the read marker of one Workflow Task, half of the 2 MB
/// that a History event can hold.
const MAX_READ_MARKER_BYTES: usize = 1 << 20;

/// The share of the time until the heartbeat that bounds the read time, so the answer of the last
/// read arrives before the heartbeat.
const HEARTBEAT_READ_MARGIN: f64 = 0.9;

/// The end of the read time of a Workflow Task, once it is set.
#[derive(Default)]
pub(crate) struct ReadLimit(Option<Instant>);

impl ReadLimit {
    /// Returns the read time left of a Workflow Task received at `start` with timeout `timeout`,
    /// for a read time of `read_time`, or half the timeout if that is `None`. The first call sets
    /// the end. The caller makes it once the replay of the Workflow Task is over, so replay takes
    /// nothing from the read time.
    pub(crate) fn left(
        &mut self,
        read_time: Option<Duration>,
        start: Instant,
        timeout: Duration,
    ) -> Duration {
        // The answers of the reads arrive before the heartbeat of the Workflow Task.
        let latest = start
            + timeout.mul_f64(f64::from(WFT_HEARTBEAT_TIMEOUT_FRACTION) * HEARTBEAT_READ_MARGIN);
        let time = read_time.unwrap_or(timeout / 2);
        let end = self.0.get_or_insert_with(|| {
            let now = Instant::now();
            now.checked_add(time).map_or(latest, |end| end.min(latest))
        });
        end.saturating_duration_since(Instant::now())
    }

    /// Clears the end, for a new Workflow Task.
    pub(crate) fn reset(&mut self) {
        self.0 = None;
    }
}

/// The most read-ahead calls in flight and pages held for a run. It bounds the entries one
/// activation can make and the memory of a cached run.
const READ_AHEAD_LIMIT: usize = 8;

/// One `ReadStream` command until Workflow code receives its result.
pub(super) struct Read {
    stream: StreamRef,
    /// Sent by each Store call of the read.
    request: ReadRecordsRequest,
    /// How long the command asks the read to wait for a Record.
    wait: Duration,
    /// Set when Workflow code reads on from the end of the page, so Core reads the next one ahead.
    read_ahead: bool,
    state: ReadState,
}

/// A read-ahead of a position, which reads the next page of a Stream after a delivered one.
pub(super) enum ReadAhead {
    /// A read-ahead Store call runs under this id.
    InFlight(u64),
    /// A non-empty page is held for the next read of the position, its Records in order.
    Held(Vec<StreamRecord>),
}

/// Whether a held page of these Records fits a read's `max_records` and `max_bytes`, so the read
/// receives it whole. A larger page stays held, and the read makes its own Store call.
fn fits_read(records: &[StreamRecord], request: &ReadRecordsRequest) -> bool {
    let records_ok = i32::try_from(records.len()).is_ok_and(|count| count <= request.max_records);
    let bytes_ok =
        i64::try_from(record_bytes(records)).is_ok_and(|bytes| bytes <= request.max_bytes);
    records_ok && bytes_ok
}

enum ReadState {
    /// The read waits for replay to end.
    WaitsForReplay,
    /// No Store call runs. The read starts when a Workflow Task opens with room for its result.
    Waiting,
    /// The Store call with this read id runs.
    Running(u64),
    /// The check with this read id runs. The completion of the Workflow Task waits for it.
    Checking(u64),
    /// The Store call with this read id is in an outage. It goes on across Workflow Tasks until
    /// the Store answers or the outage deadline passes, and each completion asks for a new
    /// Workflow Task.
    Outage(u64),
    /// The Store answered. The entry of the marker waits for its activation, with the Records.
    Answered(ReadEntry, Vec<StreamRecord>),
    /// A replay read the recorded entry from History and the Records from the Store again. The
    /// entry waits for its recorded activation, with the re-read Records.
    Recorded(ReadEntry, Vec<StreamRecord>),
}

/// Whether the reads of the run can start and deliver results.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReadTask {
    /// The run has no live Workflow Task.
    NoTask,
    /// A live Workflow Task is open.
    Open,
    /// The heartbeat of the Workflow Task is due, and its completion comes next.
    Completing,
}

/// What the deliveries of the current Workflow Task used of its limits.
#[derive(Clone, Default)]
pub(super) struct TaskReads {
    results: usize,
    record_bytes: u64,
    marker_bytes: usize,
    /// The Streams of the read marker of the Workflow Task, in the order of its `sources`.
    streams: Vec<StreamKey>,
    /// The Stream and offset of each empty page that the Workflow Task delivered.
    empty_pages: Vec<(StreamKey, Vec<u8>)>,
}

impl TaskReads {
    /// The Record bytes and marker bytes that `entry` would add in the activation with index
    /// `activation`, and whether its Stream is already in the marker.
    fn measure(&self, entry: &ReadEntry, activation: u64) -> (u64, usize, bool) {
        let page = match entry.result {
            ReadResult::Page { record_bytes, .. } => record_bytes.get(),
            ReadResult::Empty | ReadResult::Cut | ReadResult::Failure(_) => 0,
        };
        let stream = key(&entry.stream);
        let known = self.streams.iter().position(|known| *known == stream);
        let source = known.unwrap_or(self.streams.len());
        let source = u32::try_from(source).expect("The Streams of a marker fit in a `u32`");
        let mut proto = entry.proto(source);
        proto.activation_index = activation;
        let mut bytes = field_len(proto.encoded_len());
        if known.is_none() {
            let source = StreamReadSource {
                stream_id: entry.stream.id.clone(),
                store: entry.stream.store.clone(),
            };
            bytes += field_len(source.encoded_len());
        }
        (page, bytes, known.is_some())
    }

    /// Whether `entry` fits the limits left in the Workflow Task, in the activation with index
    /// `activation`. A Workflow Task that delivered no Records yet takes a page of any size.
    fn fits(&self, entry: &ReadEntry, activation: u64) -> bool {
        if self.results >= MAX_TASK_READ_RESULTS {
            return false;
        }
        let (page, bytes, _) = self.measure(entry, activation);
        (self.record_bytes == 0 || self.record_bytes.saturating_add(page) <= MAX_TASK_RECORD_BYTES)
            && self.marker_bytes + bytes <= MAX_READ_MARKER_BYTES
    }

    /// Adds `entry` to the deliveries of the Workflow Task, in the activation with index
    /// `activation`, if it fits the limits.
    fn add(&mut self, entry: &ReadEntry, activation: u64) -> bool {
        if !self.fits(entry, activation) {
            return false;
        }
        let (page, bytes, known) = self.measure(entry, activation);
        self.results += 1;
        self.record_bytes += page;
        self.marker_bytes += bytes;
        let stream = key(&entry.stream);
        if matches!(entry.result, ReadResult::Empty | ReadResult::Cut) {
            self.empty_pages
                .push((stream.clone(), entry.after_offset.clone()));
        }
        if !known {
            self.streams.push(stream);
        }
        true
    }
}

impl WorkflowStreamState {
    /// Handles a new `ReadStream` command. A `held` read can't start yet, and it waits for replay
    /// to end. `result_position` is where a read served from a held page takes its place among the
    /// results of the activation that delivers it.
    pub(crate) fn read(
        &mut self,
        command: ReadStream,
        held: bool,
        result_position: u32,
    ) -> Result<(), WFMachinesError> {
        if self.work != Work::Running {
            return Ok(());
        }
        let ReadStream {
            seq,
            stream,
            after_offset,
            wait,
            max_records,
            max_bytes,
            read_ahead,
        } = command;
        if seq <= self.last_read {
            return Err(WFMachinesError::Fatal(format!(
                "Stream read has seq {seq}, and it must be greater than {}",
                self.last_read
            )));
        }
        self.last_read = seq;
        let stream = checked(stream, || format!("Stream read {seq}"))?;
        let invalid = |message: String| {
            WFMachinesError::Fatal(format!("Stream read {seq} is invalid: {message}"))
        };
        validate_offset(&after_offset, "The offset", AnyReason::InvalidArgument)
            .map_err(|error| invalid(error.message))?;
        let maximums = [
            ("max_records", i64::from(max_records)),
            ("max_bytes", max_bytes),
        ];
        if let Some((field, max)) = maximums.into_iter().find(|(_, max)| *max < 0) {
            return Err(invalid(format!(
                "The `{field}` of the read is {max}, which is negative"
            )));
        }
        let wait = wait
            .map(Duration::try_from)
            .transpose()
            .map_err(|_| invalid("The wait of the read is negative".to_string()))?;
        let room = i64::try_from(MAX_TASK_RECORD_BYTES).expect("The Record limit fits in an `i64`");
        let request = ReadRecordsRequest {
            stream_id: stream.id.clone(),
            after_offset,
            max_records: match max_records {
                0 => DEFAULT_PAGE_RECORDS,
                max => max,
            },
            // A page must fit a Workflow Task that delivered no Records yet.
            max_bytes: match max_bytes {
                0 => DEFAULT_PAGE_BYTES,
                max => max,
            }
            .min(room),
            wait: None,
        };
        let state = if let Some((entry, records)) = self.unmatched_reads.remove(&seq) {
            // Lookahead already found the recorded result of this read, so it doesn't call the
            // Store.
            ReadState::Recorded(entry, records)
        } else if held {
            ReadState::WaitsForReplay
        } else {
            self.runtimes.check_store(&stream)?;
            self.read_from_buffer(&stream, &request, seq, result_position)
        };
        let read = Read {
            stream,
            request,
            wait: wait.unwrap_or(Duration::ZERO),
            read_ahead,
            state,
        };
        self.reads.insert(seq, read);
        self.start_read(seq);
        Ok(())
    }

    /// The state of a new read that may read from the read-ahead buffer. A held page that fits the
    /// read's limits becomes its result with no Store call, recorded as a normal read entry so
    /// replay reads it again from the Store. A read at a position whose read-ahead call is still
    /// running stops that call and reads fresh, so one position never has two Store calls.
    fn read_from_buffer(
        &mut self,
        stream: &StreamRef,
        request: &ReadRecordsRequest,
        seq: u32,
        result_position: u32,
    ) -> ReadState {
        let position = (key(stream), request.after_offset.clone());
        let fits = matches!(
            self.read_aheads.get(&position),
            Some(ReadAhead::Held(records)) if fits_read(records, request)
        );
        if fits {
            let Some(ReadAhead::Held(records)) = self.read_aheads.remove(&position) else {
                unreachable!("The held page was just matched");
            };
            let answer = ReadAnswer::new(Ok(records));
            let entry = ReadEntry {
                seq,
                stream: stream.clone(),
                activation_index: 0,
                activation_sub_index: result_position,
                after_offset: request.after_offset.clone(),
                result: answer.result,
            };
            return ReadState::Answered(entry, answer.records);
        }
        if let Some(ReadAhead::InFlight(id)) = self.read_aheads.get(&position) {
            let id = *id;
            self.read_aheads.remove(&position);
            self.items.push(StreamItem::StopRead(id));
        }
        ReadState::Waiting
    }

    /// Starts a read-ahead after the last Record of a delivered live page, if the run has room and
    /// holds no page or call for the next position yet. None starts after the heartbeat, since the
    /// delivery that calls this happens only while the Workflow Task is open.
    fn start_read_ahead(
        &mut self,
        stream: &StreamRef,
        after_offset: Vec<u8>,
        max_records: i32,
        max_bytes: i64,
    ) {
        let position = (key(stream), after_offset.clone());
        if self.read_task != ReadTask::Open
            || self.read_aheads.len() >= READ_AHEAD_LIMIT
            || self.read_aheads.contains_key(&position)
        {
            return;
        }
        let id = READ_IDS.fetch_add(1, Ordering::Relaxed);
        self.read_aheads.insert(position, ReadAhead::InFlight(id));
        self.items.push(StreamItem::ReadAhead(ReadAheadCall {
            id,
            stream: stream.clone(),
            request: ReadRecordsRequest {
                stream_id: stream.id.clone(),
                after_offset,
                max_records,
                max_bytes,
                wait: None,
            },
        }));
    }

    /// Takes the outcome of a read-ahead call. A non-empty page is held for the next read of its
    /// position. Nothing held ends the chain. An outcome for a call the run stopped does nothing.
    pub(super) fn read_ahead_answered(&mut self, id: u64, outcome: ReadAheadOutcome) {
        let position = self.read_aheads.iter().find_map(|(position, ahead)| {
            matches!(ahead, ReadAhead::InFlight(call) if *call == id).then(|| position.clone())
        });
        let Some(position) = position else {
            return;
        };
        match outcome {
            ReadAheadOutcome::Page(records) => {
                self.read_aheads.insert(position, ReadAhead::Held(records));
            }
            ReadAheadOutcome::Nothing => {
                self.read_aheads.remove(&position);
            }
        }
    }

    /// Stops the read-ahead calls in flight. A page that already arrived stays held for a later
    /// read.
    fn stop_read_ahead_calls(&mut self) {
        let stopping: Vec<u64> = self
            .read_aheads
            .values()
            .filter_map(|ahead| match ahead {
                ReadAhead::InFlight(id) => Some(*id),
                ReadAhead::Held(_) => None,
            })
            .collect();
        for id in stopping {
            self.items.push(StreamItem::StopRead(id));
        }
        self.read_aheads
            .retain(|_, ahead| matches!(ahead, ReadAhead::Held(_)));
    }

    /// Takes the outcome of the Store call of read `seq`, at position `sub_index` among the
    /// results of its activation. The outcome of a call that the run stopped does nothing.
    pub(super) fn read_answered(
        &mut self,
        seq: u32,
        read_id: u64,
        outcome: ReadOutcome,
        sub_index: u32,
    ) {
        let Some(read) = self.reads.get_mut(&seq) else {
            return;
        };
        match read.state {
            ReadState::Running(call) | ReadState::Checking(call) | ReadState::Outage(call)
                if call == read_id => {}
            _ => return,
        }
        let answer = match outcome {
            ReadOutcome::Answered(answer) => answer,
            ReadOutcome::FoundNothing => {
                read.state = ReadState::Waiting;
                return;
            }
            ReadOutcome::Outage => {
                read.state = ReadState::Outage(read_id);
                return;
            }
        };
        let entry = ReadEntry {
            seq,
            stream: read.stream.clone(),
            activation_index: 0,
            activation_sub_index: sub_index,
            after_offset: read.request.after_offset.clone(),
            result: answer.result,
        };
        read.state = ReadState::Answered(entry, answer.records);
    }

    /// Takes a read marker found during History lookahead, with the Records that replay read for
    /// its entries. Each result goes to its read, which can wait from an earlier Workflow Task, or
    /// waits for the command if Workflow code hasn't issued it yet. A changed or missing Record
    /// fails the Workflow Task.
    pub(crate) fn peeked_read(
        &mut self,
        marker: ReadMarker,
        mut records: MarkerReads,
    ) -> Result<(), WFMachinesError> {
        for (index, entry) in marker.reads.into_iter().enumerate() {
            let records = match records.get_mut(index).and_then(Option::take) {
                Some(result) => result?,
                // An entry with no Records, such as an empty page, a cut page or a failure.
                None => vec![],
            };
            let seq = entry.seq;
            if let Some(read) = self.reads.get_mut(&seq) {
                read.state = ReadState::Recorded(entry, records);
            } else if seq <= self.last_read {
                return Err(WFMachinesError::Fatal(format!(
                    "History has a result of Stream read {seq}, which isn't waiting for one"
                )));
            } else {
                self.unmatched_reads.insert(seq, (entry, records));
            }
        }
        Ok(())
    }

    /// The recorded activation index of the first read result that a replay still has to deliver.
    pub(super) fn next_recorded_activation(&self) -> Option<u64> {
        self.reads
            .values()
            .filter_map(|read| match &read.state {
                ReadState::Recorded(entry, _) => Some(entry.activation_index),
                _ => None,
            })
            .min()
    }

    /// The number of read results waiting for an activation.
    pub(super) fn answered_reads(&self) -> usize {
        let reads = self.reads.values();
        reads
            .filter(|read| matches!(read.state, ReadState::Answered(..)))
            .count()
    }

    /// The number of reads with a running Store call that isn't a check, also in an outage. They
    /// hold the Workflow Task open while it has no work for the server.
    pub(crate) fn running_reads(&self) -> usize {
        let reads = self.reads.values();
        reads
            .filter(|read| matches!(read.state, ReadState::Running(_) | ReadState::Outage(_)))
            .count()
    }

    /// Whether Workflow code waits for the result of a read.
    pub(crate) fn waits_for_reads(&self) -> bool {
        !self.reads.is_empty()
    }

    /// The number of running checks, which hold the Workflow Task open.
    pub(crate) fn running_checks(&self) -> usize {
        let reads = self.reads.values();
        reads
            .filter(|read| matches!(read.state, ReadState::Checking(_)))
            .count()
    }

    /// The ids of the reads with an outstanding Store call, running, in a check, or in an outage.
    pub(crate) fn read_call_ids(&self) -> HashSet<u64> {
        self.reads
            .values()
            .filter_map(|read| match read.state {
                ReadState::Running(id) | ReadState::Checking(id) | ReadState::Outage(id) => {
                    Some(id)
                }
                ReadState::WaitsForReplay
                | ReadState::Waiting
                | ReadState::Answered(..)
                | ReadState::Recorded(..) => None,
            })
            .collect()
    }

    /// The reads that count against the result limit of the current Workflow Task, delivered or
    /// not. A read with a Store call, an answer or a delivery is in play for this Workflow Task.
    fn started_reads(&self) -> usize {
        self.task_reads.results
            + self.running_reads()
            + self.running_checks()
            + self.answered_reads()
    }

    /// Whether a read needs the next Workflow Task, because its result waits for it, because its
    /// Store call is in an outage, or because the limits or the heartbeat of this Workflow Task
    /// hold its start back.
    pub(super) fn reads_need_next_task(&self) -> bool {
        let held_back =
            self.started_reads() >= MAX_TASK_READ_RESULTS || self.read_task == ReadTask::Completing;
        self.reads.values().any(|read| match read.state {
            ReadState::Answered(..) | ReadState::Outage(_) => true,
            ReadState::Waiting => held_back,
            // A replayed result waits for its activation, which replay reaches on its own.
            ReadState::WaitsForReplay
            | ReadState::Running(_)
            | ReadState::Checking(_)
            | ReadState::Recorded(..) => false,
        })
    }

    /// Replaces the Store call of each running read with a check, before a completion that has
    /// work for the server.
    pub(crate) fn check_running_reads(&mut self) {
        if self.read_task != ReadTask::Open {
            return;
        }
        let running = self.reads.iter_mut();
        for (seq, read) in running {
            let ReadState::Running(stopped) = read.state else {
                continue;
            };
            self.items.push(StreamItem::StopRead(stopped));
            let read_id = READ_IDS.fetch_add(1, Ordering::Relaxed);
            read.state = ReadState::Checking(read_id);
            self.items.push(StreamItem::Read(ReadCall {
                seq: *seq,
                read_id,
                stream: read.stream.clone(),
                request: read.request.clone(),
                mode: ReadMode::Check,
            }));
        }
    }

    /// Stops the start of reads and the delivery of their results until the next Workflow Task,
    /// once the heartbeat of the Workflow Task is due.
    pub(crate) fn heartbeat_due(&mut self) {
        if self.read_task == ReadTask::Open {
            self.read_task = ReadTask::Completing;
        }
    }

    /// Whether the activation with index `activation` delivers a read result. The first answered
    /// read by position decides, because `deliverable_reads` delivers it first and stops at the
    /// first result that doesn't fit.
    pub(super) fn delivers_a_read(&self, activation: u64) -> bool {
        // A replayed result delivers at its recorded activation, so neither the limits nor a read
        // task that already closed hold it. This check stays above the read-task guard.
        let recorded = self.reads.values().any(|read| {
            matches!(&read.state,
                ReadState::Recorded(entry, _) if entry.activation_index <= activation)
        });
        if recorded {
            return true;
        }
        if self.read_task != ReadTask::Open {
            return false;
        }
        let answered = self.reads.values().filter_map(|read| match &read.state {
            ReadState::Answered(entry, _) => Some(entry),
            _ => None,
        });
        let first = answered.min_by_key(|entry| entry.activation_sub_index);
        first.is_some_and(|entry| self.task_reads.fits(entry, activation))
    }

    /// Returns the `seq` of each read result that the activation with index `activation` delivers,
    /// in the order of their positions, and the limits that they use.
    pub(super) fn deliverable_reads(&self, activation: u64) -> (Vec<u32>, TaskReads) {
        // A replayed result delivers at its recorded activation, in sub-index order, with no limit
        // check and even after the read task closed. The original run already fit it, and the
        // marker is rebuilt from the entries. This check stays above the read-task guard.
        let mut recorded: Vec<(u32, &ReadEntry)> = self
            .reads
            .iter()
            .filter_map(|(seq, read)| match &read.state {
                ReadState::Recorded(entry, _) if entry.activation_index <= activation => {
                    Some((*seq, entry))
                }
                _ => None,
            })
            .collect();
        if !recorded.is_empty() {
            recorded.sort_unstable_by_key(|(_, entry)| entry.activation_sub_index);
            let seqs = recorded.into_iter().map(|(seq, _)| seq).collect();
            return (seqs, self.task_reads.clone());
        }
        if self.read_task != ReadTask::Open {
            return (vec![], self.task_reads.clone());
        }
        let mut answered: Vec<(u32, &ReadEntry)> = self
            .reads
            .iter()
            .filter_map(|(seq, read)| match &read.state {
                ReadState::Answered(entry, _) => Some((*seq, entry)),
                _ => None,
            })
            .collect();
        answered.sort_unstable_by_key(|(_, entry)| entry.activation_sub_index);
        let mut used = self.task_reads.clone();
        let mut deliverable = vec![];
        for (seq, entry) in answered {
            if !used.add(entry, activation) {
                break;
            }
            deliverable.push(seq);
        }
        (deliverable, used)
    }

    /// Takes the read results for the activation with index `activation`, as the entries of the
    /// marker with their Records. The caller queues the job of each one at its
    /// `activation_sub_index`.
    pub(in crate::worker::workflow) fn take_read_results(
        &mut self,
        activation: u64,
    ) -> Vec<(ReadEntry, Vec<StreamRecord>)> {
        // Other jobs can still cause activations after a command ends the Workflow.
        if self.work != Work::Running {
            return vec![];
        }
        let (deliverable, used) = self.deliverable_reads(activation);
        self.task_reads = used;
        let mut results = vec![];
        let mut read_aheads = vec![];
        for seq in deliverable {
            let read = self
                .reads
                .remove(&seq)
                .expect("A deliverable read is present");
            let read_ahead = read.read_ahead;
            let stream = read.stream.clone();
            let (max_records, max_bytes) = (read.request.max_records, read.request.max_bytes);
            let (entry, records, live) = match read.state {
                // A live result takes the index of the activation that delivers it.
                ReadState::Answered(entry, records) => (
                    ReadEntry {
                        activation_index: activation,
                        ..entry
                    },
                    records,
                    true,
                ),
                // A replayed result keeps its recorded activation index and sub index.
                ReadState::Recorded(entry, records) => (entry, records, false),
                _ => unreachable!("A deliverable read is answered or recorded"),
            };
            // A live page with read-ahead starts the next read after its last Record. A replayed
            // page never does, so read-ahead stays live only.
            if live
                && read_ahead
                && let Some(last) = records.last()
            {
                read_aheads.push((stream, last.offset.clone(), max_records, max_bytes));
            }
            results.push((entry, records));
        }
        for (stream, after_offset, max_records, max_bytes) in read_aheads {
            self.start_read_ahead(&stream, after_offset, max_records, max_bytes);
        }
        // A result that waits for the next Workflow Task goes before any result that arrives
        // after it, so its position is renumbered from 0.
        let mut waiting: Vec<&mut ReadEntry> = self
            .reads
            .values_mut()
            .filter_map(|read| match &mut read.state {
                ReadState::Answered(entry, _) => Some(entry),
                _ => None,
            })
            .collect();
        waiting.sort_unstable_by_key(|entry| entry.activation_sub_index);
        for (position, entry) in (0..).zip(waiting) {
            entry.activation_sub_index = position;
        }
        results
    }

    /// Stops the Store call of each read with no result. The read starts again when the next
    /// Workflow Task opens, with that task's read time. So a Stream with no new Records costs no
    /// Workflow Task, and a read that a forced task carries over gets the read time of the next
    /// task, not what is left of the old one. A read in an outage goes on, since it forces a new
    /// Workflow Task.
    pub(crate) fn stop_idle_reads(&mut self) {
        for read in self.reads.values_mut() {
            if let ReadState::Running(read_id) | ReadState::Checking(read_id) = read.state {
                read.state = ReadState::Waiting;
                self.items.push(StreamItem::StopRead(read_id));
            }
        }
    }

    /// Clears the limits of a Workflow Task, whose completion closes its read marker. Until the
    /// next Workflow Task opens, no read starts and no result is delivered.
    pub(crate) fn read_task_completed(&mut self) {
        self.task_reads = TaskReads::default();
        self.read_task = ReadTask::NoTask;
        self.stop_read_ahead_calls();
    }

    /// The reads that a completion parks: each one waits for a Record with no Store call running.
    /// A read with no wait never parks, since only the Store can say that the Stream has no Record.
    /// Each entry is a Stream and the offset its read waits past, for the watcher to poll.
    pub(crate) fn parked_reads(&self) -> Vec<(StreamRef, Vec<u8>)> {
        self.reads
            .values()
            .filter(|read| matches!(read.state, ReadState::Waiting) && !read.wait.is_zero())
            .map(|read| (read.stream.clone(), read.request.after_offset.clone()))
            .collect()
    }

    /// Starts each read that waited for replay, and each read that waits when a Workflow Task
    /// opens, in `seq` order. A read that a check left waiting starts only in the next Workflow
    /// Task. The first read with no runtime for its Store fails the Workflow Task, so it is the
    /// same one each time.
    pub(super) fn start_waiting_reads(&mut self) -> Result<(), WFMachinesError> {
        let opens = self.read_task == ReadTask::NoTask;
        if opens {
            self.read_task = ReadTask::Open;
        }
        let mut starting = vec![];
        for (seq, read) in &mut self.reads {
            let replayed = matches!(read.state, ReadState::WaitsForReplay);
            if replayed {
                self.runtimes.check_store(&read.stream)?;
                read.state = ReadState::Waiting;
            }
            if replayed || (opens && matches!(read.state, ReadState::Waiting)) {
                starting.push(*seq);
            }
        }
        for seq in starting {
            self.start_read(seq);
        }
        Ok(())
    }

    /// Drops each read whose result Workflow code hasn't received, and stops its Store call. Drops
    /// the read-ahead buffer too, since the command ends the Workflow or the run is broken.
    pub(super) fn drop_reads(&mut self) {
        for read in mem::take(&mut self.reads).into_values() {
            if let ReadState::Running(read_id)
            | ReadState::Checking(read_id)
            | ReadState::Outage(read_id) = read.state
            {
                self.items.push(StreamItem::StopRead(read_id));
            }
        }
        for ahead in mem::take(&mut self.read_aheads).into_values() {
            if let ReadAhead::InFlight(id) = ahead {
                self.items.push(StreamItem::StopRead(id));
            }
        }
    }

    /// Starts the Store call of read `seq` if it waits, and the Workflow Task is open with room for
    /// its result. A read from the Stream and offset of an empty page of the Workflow Task runs as
    /// a check. The reads a Workflow Task starts, delivered or not, stay under the result limit, so
    /// a backlog starts no Store call whose result the Workflow Task can't hold.
    fn start_read(&mut self, seq: u32) {
        if self.read_task != ReadTask::Open || self.started_reads() >= MAX_TASK_READ_RESULTS {
            return;
        }
        let waiting = self.reads.get_mut(&seq);
        let Some(read) = waiting.filter(|read| matches!(read.state, ReadState::Waiting)) else {
            return;
        };
        let read_id = READ_IDS.fetch_add(1, Ordering::Relaxed);
        let page = (key(&read.stream), read.request.after_offset.clone());
        let (state, mode) = if self.task_reads.empty_pages.contains(&page) {
            (ReadState::Checking(read_id), ReadMode::Check)
        } else {
            (ReadState::Running(read_id), ReadMode::Page(read.wait))
        };
        read.state = state;
        self.items.push(StreamItem::Read(ReadCall {
            seq,
            read_id,
            stream: read.stream.clone(),
            request: read.request.clone(),
            mode,
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        StreamRuntimes,
        test_help::stream_store::MemoryStore,
        worker::workflow::streams::{
            ReadMarker, StreamMarker, digest::digest, marker_details, read::ReadAnswer,
        },
    };
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::{
        collections::HashMap,
        num::{NonZeroU32, NonZeroU64},
        sync::Arc,
    };
    use temporalio_common::protos::coresdk::external_data::StreamFailure;
    use temporalio_streams::{StreamRuntime, record::StoreLimits};

    fn state() -> WorkflowStreamState {
        let runtime = StreamRuntime::new(Arc::new(MemoryStore::default()), StoreLimits::default());
        let runtimes = StreamRuntimes::new([("mem".to_string(), Arc::new(runtime))]).unwrap();
        let mut state = WorkflowStreamState::new("n", "w", "r", runtimes);
        state.start_unrecorded_operations().unwrap();
        state
    }

    fn command(seq: u32, id: &str) -> ReadStream {
        ReadStream {
            seq,
            stream: Some(StreamRef {
                id: id.to_string(),
                store: "mem".to_string(),
            }),
            ..Default::default()
        }
    }

    /// Returns the `seq` and read id of each Store call that `state` started, and `seq` 0 with the
    /// read id of each call that it stopped.
    fn calls(state: &mut WorkflowStreamState) -> Vec<(u32, u64)> {
        let items = state.take_items().into_iter();
        items
            .map(|item| match item {
                StreamItem::Read(call) => (call.seq, call.read_id),
                StreamItem::StopRead(read_id) => (0, read_id),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    fn page(record_bytes: u64) -> ReadAnswer {
        ReadAnswer {
            result: ReadResult::Page {
                record_count: NonZeroU32::MIN,
                digest: digest(&[]),
                record_bytes: NonZeroU64::new(record_bytes).expect("A page has nonzero bytes"),
            },
            records: vec![],
        }
    }

    /// The size of the read marker with `entries`, as History receives it.
    fn marker_size(entries: &[ReadEntry]) -> usize {
        let marker = StreamMarker::Read(ReadMarker {
            reads: entries.to_vec(),
            counts_earlier_tasks: false,
        });
        marker_details(&marker)["data"].payloads[0].data.len()
    }

    // The results of a Workflow Task fit its limits, in the order of their arrival. The first one
    // that doesn't fit waits for the next Workflow Task with each one after it, and keeps its
    // place before the results that arrive later. A read that starts after the last result of a
    // full Workflow Task waits for the next Workflow Task too.
    #[test]
    fn a_task_delivers_the_results_that_fit_its_limits_in_the_order_of_arrival() {
        let mut reached = [0; 3];
        for seed in 0..150 {
            let mut rng = StdRng::seed_from_u64(seed);
            // Big pages, small results, or failures with long messages, to reach each limit.
            let mode = rng.random_range(0..3);
            let mut state = state();
            let count: u32 = rng.random_range(1..600);
            for seq in 1..=count {
                let id = format!("s{}", rng.random_range(0..4));
                state.read(command(seq, &id), false, 0).unwrap();
            }
            let mut running: Vec<(u32, u64)> = calls(&mut state);
            // The model holds the results in the order of arrival, and the entries of the task.
            let (mut arrived, mut task): (Vec<u32>, Vec<ReadEntry>) = (vec![], vec![]);
            // The marker size of the task, or more while it is far from the limit.
            let (mut task_bytes, mut task_size) = (0, 0);
            let mut answers = HashMap::new();
            for activation in 0.. {
                // A backlog starts at most 256 reads a Workflow Task, so the rest wait in the
                // state until a later Workflow Task starts them.
                if running.is_empty() && arrived.is_empty() && !state.waits_for_reads() {
                    break;
                }
                let batch = rng.random_range(0..=running.len().min(300));
                for (seq, read_id) in running.drain(..batch) {
                    let failure = |bytes| ReadAnswer {
                        result: ReadResult::Failure(StreamFailure {
                            reason: "STREAM_ERROR_REASON_NOT_FOUND".to_string(),
                            message: "x".repeat(bytes),
                        }),
                        records: vec![],
                    };
                    let answer = match (mode, rng.random_range(0..4)) {
                        (2, _) => failure(rng.random_range(3000..8000)),
                        (0, 0..=1) => page(rng.random_range(1..9 << 20)),
                        (_, 0..=1) => page(rng.random_range(1..2000)),
                        (_, 2) => ReadAnswer {
                            result: ReadResult::Empty,
                            records: vec![],
                        },
                        _ => failure(rng.random_range(0..100)),
                    };
                    answers.insert(seq, answer.result.clone());
                    let position = u32::try_from(state.answered_reads()).unwrap();
                    state.read_answered(seq, read_id, ReadOutcome::Answered(answer), position);
                    arrived.push(seq);
                }
                // The model delivers the longest run of results in arrival order that fits.
                // A result that waits has its place in arrival order as its position.
                let mut delivered = 0;
                for (position, seq) in (0..).zip(&arrived) {
                    let result = answers[seq].clone();
                    let (bytes, message) = match &result {
                        ReadResult::Page { record_bytes, .. } => (record_bytes.get(), 0),
                        ReadResult::Failure(failure) => (0, failure.message.len()),
                        ReadResult::Empty | ReadResult::Cut => (0, 0),
                    };
                    let entry = ReadEntry {
                        seq: *seq,
                        stream: state.reads[seq].stream.clone(),
                        activation_index: activation,
                        activation_sub_index: position,
                        after_offset: vec![],
                        result,
                    };
                    // An entry and its Stream have fewer than 100 bytes besides the message, so
                    // only a marker near the limit needs its exact size.
                    let bound = message + 100;
                    let near = task_size + bound > MAX_READ_MARKER_BYTES;
                    let with = || [task.as_slice(), std::slice::from_ref(&entry)].concat();
                    let exact = near.then(|| marker_size(&with()));
                    let full = task.len() == MAX_TASK_READ_RESULTS;
                    let over = task_bytes > 0 && task_bytes + bytes > MAX_TASK_RECORD_BYTES;
                    if full || over || exact.is_some_and(|size| size > MAX_READ_MARKER_BYTES) {
                        // A Workflow Task starts at most 256 reads, so the result count never bounds
                        // delivery before the start does. The late read below covers the start
                        // bound.
                        if over {
                            reached[1] += 1;
                        } else if !full {
                            reached[2] += 1;
                        }
                        break;
                    }
                    task.push(entry);
                    task_bytes += bytes;
                    task_size = exact.unwrap_or(task_size + bound);
                    delivered += 1;
                }
                arrived.drain(..delivered);
                let taken = state.take_read_results(activation).into_iter();
                let taken: Vec<ReadEntry> = taken.map(|(entry, _)| entry).collect();
                assert_eq!(taken, task[task.len() - delivered..], "seed {seed}");
                assert_eq!(
                    state.task_reads.marker_bytes,
                    marker_size(&task),
                    "seed {seed}"
                );
                // The results that wait keep their order, from position 0.
                let mut waiting: Vec<(u32, u32)> = state
                    .reads
                    .iter()
                    .filter_map(|(seq, read)| match &read.state {
                        ReadState::Answered(entry, _) => Some((entry.activation_sub_index, *seq)),
                        _ => None,
                    })
                    .collect();
                waiting.sort_unstable();
                let positions: Vec<u32> = (0..).take(waiting.len()).collect();
                let (sub_indexes, seqs): (Vec<u32>, Vec<u32>) = waiting.into_iter().unzip();
                assert_eq!((sub_indexes, &seqs), (positions, &arrived), "seed {seed}");
                // A result waiting to deliver, or a read a full Workflow Task held back, needs the
                // next Workflow Task.
                let held_back = state.started_reads() >= MAX_TASK_READ_RESULTS;
                let waiting = state
                    .reads
                    .values()
                    .any(|read| matches!(read.state, ReadState::Waiting));
                assert_eq!(
                    state.reads_need_next_task(),
                    !arrived.is_empty() || (waiting && held_back),
                    "seed {seed}"
                );
                if task.len() == MAX_TASK_READ_RESULTS {
                    let seq = state.last_read + 1;
                    state.read(command(seq, "late"), false, 0).unwrap();
                    assert_eq!(calls(&mut state), [], "seed {seed}");
                    assert!(state.needs_next_task(), "seed {seed}");
                    reached[0] += 1;
                }
                // Completing the Workflow Task starts the reads a full one held back. With no
                // running read left, the completion is what makes progress.
                if !arrived.is_empty() || running.is_empty() || rng.random_bool(0.3) {
                    state.read_task_completed();
                    state.start_unrecorded_operations().unwrap();
                    running.extend(calls(&mut state));
                    task.clear();
                    (task_bytes, task_size) = (0, 0);
                }
            }
        }
        assert!(reached.iter().all(|count| *count > 0), "{reached:?}");
    }

    // A completion that asks for no new Workflow Task stops each read with no result, so a quiet
    // Stream costs no Workflow Task. The next Workflow Task starts the read again, and the answer
    // of the stopped call delivers nothing. The command that ends the Workflow drops each read.
    #[test]
    fn only_the_running_call_of_a_read_delivers_its_result() {
        let mut state = state();
        state.read(command(1, "s"), false, 0).unwrap();
        let [(1, stopped)] = calls(&mut state)[..] else {
            panic!("One read starts");
        };
        state.read_task_completed();
        state.stop_idle_reads();
        assert_eq!(calls(&mut state), [(0, stopped)]);
        assert!(!state.needs_next_task());
        state.read_answered(1, stopped, ReadOutcome::Answered(page(1)), 0);
        assert_eq!(state.waiting_results(), 0);

        state.start_unrecorded_operations().unwrap();
        let [(1, running)] = calls(&mut state)[..] else {
            panic!("The read starts again");
        };
        assert_ne!(running, stopped);
        state.read_answered(1, running, ReadOutcome::Answered(page(1)), 0);
        assert_eq!(state.waiting_results(), 1);
        assert!(state.has_jobs(0) && state.needs_next_task());

        state.read(command(2, "s"), false, 0).unwrap();
        let [(2, dropped)] = calls(&mut state)[..] else {
            panic!("A second read starts");
        };
        state.end_workflow();
        assert_eq!(calls(&mut state), [(0, dropped)]);
        assert!(!state.has_jobs(0) && state.take_read_results(0).is_empty());
    }

    // A forced completion stops a read with a running call, so it starts again with the read time
    // of the next Workflow Task. A read in an outage keeps its call and goes on.
    #[test]
    fn a_forced_task_re_times_a_running_read_and_leaves_an_outage() {
        let mut state = state();
        state.read(command(1, "s"), false, 0).unwrap();
        state.read(command(2, "t"), false, 0).unwrap();
        let [(1, running), (2, outage)] = calls(&mut state)[..] else {
            panic!("Two reads start");
        };
        state.read_answered(2, outage, ReadOutcome::Outage, 0);
        state.read_task_completed();
        state.stop_idle_reads();
        assert_eq!(calls(&mut state), [(0, running)]);
        assert!(state.needs_next_task());

        state.start_unrecorded_operations().unwrap();
        let [(1, again)] = calls(&mut state)[..] else {
            panic!("Only the running read starts again");
        };
        assert_ne!(again, running);
        let ids = state.read_call_ids();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&again) && ids.contains(&outage) && !ids.contains(&running));
    }

    // A read command with any invalid field is refused as fatal. A valid read sets the seq first,
    // so the seq check doesn't hide the field under test.
    #[test]
    fn an_invalid_read_command_is_refused() {
        for seed in 0..60 {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut state = state();
            state.read(command(1, "s"), false, 0).unwrap();
            state.take_items();
            let mut bad = command(2, "s");
            match rng.random_range(0..5) {
                0 => bad.seq = rng.random_range(0..=1),
                1 => bad.stream = None,
                2 => bad.max_records = -rng.random_range(1..=i32::MAX),
                3 => bad.max_bytes = -rng.random_range(1..=i64::MAX),
                _ => {
                    bad.wait = Some(prost_types::Duration {
                        seconds: -1,
                        nanos: 0,
                    })
                }
            }
            let error = state.read(bad, false, 0).unwrap_err();
            assert!(
                matches!(error, WFMachinesError::Fatal(_)),
                "seed {seed}: {error:?}"
            );
        }
    }

    /// Returns the mode of each Store call that `state` started.
    fn modes(state: &mut WorkflowStreamState) -> Vec<(u32, ReadMode)> {
        let items = state.take_items().into_iter();
        items
            .filter_map(|item| match item {
                StreamItem::Read(call) => Some((call.seq, call.mode)),
                _ => None,
            })
            .collect()
    }

    fn empty() -> ReadOutcome {
        ReadOutcome::Answered(ReadAnswer {
            result: ReadResult::Empty,
            records: vec![],
        })
    }

    // After the heartbeat, no read starts and no result is delivered, and the completion asks for
    // the next Workflow Task. That Workflow Task starts the read and delivers the result.
    #[test]
    fn after_the_heartbeat_reads_wait_for_the_next_task() {
        let mut state = state();
        state.read(command(1, "s"), false, 0).unwrap();
        let [(1, running)] = calls(&mut state)[..] else {
            panic!("Read 1 starts");
        };
        state.heartbeat_due();
        state.read(command(2, "s"), false, 0).unwrap();
        state.check_running_reads();
        assert_eq!(calls(&mut state), []);
        state.read_answered(1, running, ReadOutcome::Answered(page(1)), 0);
        assert!(!state.has_jobs(0) && state.needs_next_task());
        state.read_task_completed();
        state.start_unrecorded_operations().unwrap();
        assert!(state.has_jobs(0));
        assert_eq!(modes(&mut state), [(2, ReadMode::Page(Duration::ZERO))]);
    }

    // Before a completion with work for the server, a check replaces the call of each running
    // read. A check that finds nothing leaves its read to the next Workflow Task, and one that
    // finds Records delivers them. After an empty page, the next read from the same Stream and
    // offset runs as a check.
    #[test]
    fn a_check_that_finds_nothing_leaves_its_read_to_the_next_task() {
        let mut state = state();
        state.read(command(1, "s"), false, 0).unwrap();
        state.read(command(2, "t"), false, 0).unwrap();
        let [(1, first), (2, second)] = calls(&mut state)[..] else {
            panic!("Both reads start");
        };
        state.check_running_reads();
        let checks = calls(&mut state);
        let [(0, stop_1), (1, check_1), (0, stop_2), (2, check_2)] = checks[..] else {
            panic!("{checks:?}");
        };
        assert_eq!((stop_1, stop_2), (first, second));
        assert_eq!(state.running_checks(), 2);
        state.read_answered(1, check_1, ReadOutcome::FoundNothing, 0);
        state.read_answered(2, check_2, ReadOutcome::Answered(page(1)), 0);
        assert_eq!((state.running_checks(), state.waiting_results()), (0, 1));
        let delivered = state.take_read_results(0).into_iter();
        let delivered: Vec<u32> = delivered.map(|(entry, _)| entry.seq).collect();
        assert_eq!(delivered, [2]);
        assert!(!state.needs_next_task());

        state.read_task_completed();
        state.start_unrecorded_operations().unwrap();
        let [(1, page_call)] = calls(&mut state)[..] else {
            panic!("Read 1 starts again");
        };
        state.read_answered(1, page_call, empty(), 0);
        assert_eq!(state.take_read_results(1).len(), 1);
        state.read(command(3, "s"), false, 0).unwrap();
        state.read(command(4, "t"), false, 0).unwrap();
        let expected = [(3, ReadMode::Check), (4, ReadMode::Page(Duration::ZERO))];
        assert_eq!(modes(&mut state), expected);
    }

    // A Store outage fails no Workflow Task. The read stays in flight across Workflow Tasks, no
    // check or completion stops it, and each completion asks for a new Workflow Task. Workflow code
    // receives the answer that ends the outage.
    #[test]
    fn a_read_in_an_outage_fails_no_task_and_goes_on_across_tasks() {
        let mut state = state();
        state.read(command(1, "s"), false, 0).unwrap();
        let [(1, running)] = calls(&mut state)[..] else {
            panic!("Read 1 starts");
        };
        state.read_answered(1, running, ReadOutcome::Outage, 0);
        assert_eq!(state.running_reads(), 1);
        assert!(state.needs_next_task());
        state.check_running_reads();
        assert_eq!(calls(&mut state), []);
        state.heartbeat_due();
        state.read_task_completed();
        state.start_unrecorded_operations().unwrap();
        assert_eq!(calls(&mut state), []);
        let failure = ReadAnswer {
            result: ReadResult::Failure(StreamFailure {
                reason: "STREAM_ERROR_REASON_STORE_UNAVAILABLE".to_string(),
                message: "Down".to_string(),
            }),
            records: vec![],
        };
        state.read_answered(1, running, ReadOutcome::Answered(failure), 0);
        let delivered = state.take_read_results(0);
        let [(entry, _)] = &delivered[..] else {
            panic!("The read delivers its failure");
        };
        assert!(matches!(entry.result, ReadResult::Failure(_)), "{entry:?}");
        assert!(!state.needs_next_task());
    }

    // The read time counts from when the run sets the limit, once its replay is over, and not from
    // when the Workflow Task came.
    #[test]
    fn the_read_limit_counts_from_when_it_is_set() {
        let mut limit = ReadLimit::default();
        let start = Instant::now() - Duration::from_millis(400);
        let read_time = Some(Duration::from_millis(250));
        let left = limit.left(read_time, start, Duration::from_secs(60));
        assert!(
            !left.is_zero() && left <= Duration::from_millis(250),
            "{left:?}"
        );
    }

    // The read time never reaches the heartbeat of a Workflow Task. One task keeps the end it set,
    // and the next task resets it, so each task gives a read its own read time.
    #[test]
    fn the_read_time_stays_under_the_heartbeat_and_resets_per_task() {
        let mut limit = ReadLimit::default();
        let (now, timeout) = (Instant::now(), Duration::from_secs(10));
        let bound =
            timeout.mul_f64(f64::from(WFT_HEARTBEAT_TIMEOUT_FRACTION) * HEARTBEAT_READ_MARGIN);
        let left = limit.left(Some(Duration::from_secs(60)), now, timeout);
        assert!(
            left <= bound && left + Duration::from_secs(1) >= bound,
            "{left:?}"
        );
        // The same task keeps the end, so a later call returns no more read time.
        let again = limit.left(Some(Duration::from_secs(60)), now, timeout);
        assert!(again <= left, "{again:?} {left:?}");
        // The next task resets the end, so a short read time applies in full.
        limit.reset();
        let fresh = limit.left(Some(Duration::from_millis(250)), Instant::now(), timeout);
        assert!(fresh > Duration::from_millis(150) && fresh <= Duration::from_millis(250));
    }

    /// A read that reads on, so Core reads the next page ahead.
    fn read_ahead_command(seq: u32, id: &str, after: &[u8]) -> ReadStream {
        ReadStream {
            after_offset: after.to_vec(),
            read_ahead: true,
            ..command(seq, id)
        }
    }

    /// A single-page read at an offset.
    fn command_at(seq: u32, id: &str, after: &[u8]) -> ReadStream {
        ReadStream {
            after_offset: after.to_vec(),
            ..command(seq, id)
        }
    }

    /// A read that waits `wait` for a Record.
    fn waiting_command(seq: u32, id: &str, wait: Duration) -> ReadStream {
        ReadStream {
            wait: Some(wait.try_into().expect("The wait fits a proto `Duration`")),
            ..command(seq, id)
        }
    }

    /// Records at the given offsets, in order.
    fn records(offsets: &[u8]) -> Vec<StreamRecord> {
        offsets
            .iter()
            .map(|&offset| StreamRecord {
                producer: None,
                body: None,
                offset: vec![offset],
            })
            .collect()
    }

    /// A read answer whose page holds the Records at these offsets.
    fn answer(offsets: &[u8]) -> ReadOutcome {
        ReadOutcome::Answered(ReadAnswer::new(Ok(records(offsets))))
    }

    /// The read id of each call that `state` stopped.
    fn stops(state: &mut WorkflowStreamState) -> Vec<u64> {
        state
            .take_items()
            .into_iter()
            .filter_map(|item| match item {
                StreamItem::StopRead(id) => Some(id),
                _ => None,
            })
            .collect()
    }

    // When Core delivers the page of a read with `read_ahead`, it reads the next page ahead. The
    // next read at that position receives the held page with no Store call.
    #[test]
    fn a_held_page_serves_the_next_read_with_no_store_call() {
        let mut state = state();
        state
            .read(read_ahead_command(1, "s", &[]), false, 0)
            .unwrap();
        let [(1, running)] = calls(&mut state)[..] else {
            panic!("The read starts");
        };
        state.read_answered(1, running, answer(&[1, 2]), 0);
        assert_eq!(state.take_read_results(0).len(), 1);
        // Delivering the page starts a read-ahead after its last Record.
        let items = state.take_items();
        let [StreamItem::ReadAhead(ahead)] = &items[..] else {
            panic!("{items:?}");
        };
        assert_eq!(ahead.request.after_offset, vec![2]);
        let id = ahead.id;
        state.read_ahead_answered(id, ReadAheadOutcome::Page(records(&[3, 4])));
        // The next read at that position is served from the held page, with no Store call.
        state.read(command_at(2, "s", &[2]), false, 0).unwrap();
        assert!(state.take_items().is_empty());
        let delivered = state.take_read_results(1);
        let [(_, served)] = &delivered[..] else {
            panic!("The read delivers the held page");
        };
        assert_eq!(*served, records(&[3, 4]));
    }

    // A run holds at most eight read-ahead calls or pages. A ninth delivered page starts none.
    #[test]
    fn a_run_holds_at_most_eight_read_aheads() {
        let mut state = state();
        for seq in 1..=9 {
            let id = format!("s{seq}");
            state
                .read(read_ahead_command(seq, &id, &[]), false, 0)
                .unwrap();
        }
        for (seq, read_id) in calls(&mut state) {
            let position = u32::try_from(state.answered_reads()).unwrap();
            state.read_answered(seq, read_id, answer(&[9]), position);
        }
        assert_eq!(state.take_read_results(0).len(), 9);
        let started = state
            .take_items()
            .into_iter()
            .filter(|item| matches!(item, StreamItem::ReadAhead(_)))
            .count();
        assert_eq!(started, READ_AHEAD_LIMIT);
        assert_eq!(state.read_aheads.len(), READ_AHEAD_LIMIT);
    }

    // The completion of a Workflow Task stops the read-ahead calls in flight, and asks for no new
    // Workflow Task for them. A page that arrived before the completion stays held.
    #[test]
    fn a_completion_stops_read_ahead_calls_and_keeps_held_pages() {
        let mut state = state();
        state
            .read(read_ahead_command(1, "s", &[]), false, 0)
            .unwrap();
        let [(1, first)] = calls(&mut state)[..] else {
            panic!("Read 1 starts");
        };
        state.read_answered(1, first, answer(&[1]), 0);
        assert_eq!(state.take_read_results(0).len(), 1);
        let items = state.take_items();
        let [StreamItem::ReadAhead(held)] = &items[..] else {
            panic!("{items:?}");
        };
        state.read_ahead_answered(held.id, ReadAheadOutcome::Page(records(&[2])));
        state
            .read(read_ahead_command(2, "t", &[]), false, 0)
            .unwrap();
        let [(2, second)] = calls(&mut state)[..] else {
            panic!("Read 2 starts");
        };
        state.read_answered(2, second, answer(&[5]), 0);
        assert_eq!(state.take_read_results(1).len(), 1);
        let items = state.take_items();
        let [StreamItem::ReadAhead(running)] = &items[..] else {
            panic!("{items:?}");
        };
        let running = running.id;
        state.read_task_completed();
        assert_eq!(stops(&mut state), [running]);
        assert!(!state.needs_next_task());
        let [ReadAhead::Held(_)] = &state.read_aheads.values().collect::<Vec<_>>()[..] else {
            panic!("The held page stays");
        };
    }

    // Eviction drops the read-ahead buffer of the run.
    #[test]
    fn abandon_drops_the_read_ahead_buffer() {
        let mut state = state();
        state
            .read(read_ahead_command(1, "s", &[]), false, 0)
            .unwrap();
        let [(1, running)] = calls(&mut state)[..] else {
            panic!("The read starts");
        };
        state.read_answered(1, running, answer(&[1]), 0);
        state.take_read_results(0);
        state.take_items();
        assert_eq!(state.read_aheads.len(), 1);
        state.abandon();
        assert!(state.read_aheads.is_empty());
    }

    // The command that ends the Workflow stops the read-ahead calls and drops the held pages.
    #[test]
    fn the_command_that_ends_the_workflow_stops_read_ahead() {
        let mut state = state();
        state
            .read(read_ahead_command(1, "s", &[]), false, 0)
            .unwrap();
        let [(1, running)] = calls(&mut state)[..] else {
            panic!("The read starts");
        };
        state.read_answered(1, running, answer(&[1]), 0);
        state.take_read_results(0);
        let items = state.take_items();
        let [StreamItem::ReadAhead(ahead)] = &items[..] else {
            panic!("{items:?}");
        };
        let id = ahead.id;
        state.end_workflow();
        assert_eq!(stops(&mut state), [id]);
        assert!(state.read_aheads.is_empty());
    }

    // A read-ahead that finds nothing, fails, or has no free slot holds nothing and ends the
    // chain. It fails no Workflow Task, and the next read at the position reads the Store itself.
    #[test]
    fn a_failed_read_ahead_fails_no_task_and_reads_fresh() {
        let mut state = state();
        state
            .read(read_ahead_command(1, "s", &[]), false, 0)
            .unwrap();
        let [(1, running)] = calls(&mut state)[..] else {
            panic!("The read starts");
        };
        state.read_answered(1, running, answer(&[1]), 0);
        state.take_read_results(0);
        let items = state.take_items();
        let [StreamItem::ReadAhead(ahead)] = &items[..] else {
            panic!("{items:?}");
        };
        state.read_ahead_answered(ahead.id, ReadAheadOutcome::Nothing);
        assert!(state.read_aheads.is_empty());
        assert!(!state.needs_next_task());
        state.read(command_at(2, "s", &[1]), false, 0).unwrap();
        let [(2, _)] = calls(&mut state)[..] else {
            panic!("The read makes its own Store call");
        };
    }

    // A completion parks a read that waits for a Record with no Store call. A read with no wait
    // never parks, and a read with a Store call running is not parked either.
    #[test]
    fn a_completion_parks_the_reads_that_wait_for_a_record() {
        let mut state = state();
        state
            .read(waiting_command(1, "a", Duration::from_secs(60)), false, 0)
            .unwrap();
        state.read(command(2, "b"), false, 0).unwrap();
        // Both reads have a Store call running, so neither is parked yet.
        assert_eq!(calls(&mut state).len(), 2);
        assert!(state.parked_reads().is_empty());
        // The completion idles the reads. The one with a wait parks. The no-wait read goes on as a
        // check in the next task, so it doesn't park.
        state.stop_idle_reads();
        let stream = StreamRef {
            id: "a".to_string(),
            store: "mem".to_string(),
        };
        assert_eq!(state.parked_reads(), vec![(stream, vec![])]);
    }
}
