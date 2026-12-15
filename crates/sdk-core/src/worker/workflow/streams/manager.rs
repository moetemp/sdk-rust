//! Opens the append queues of a Worker's runs, and runs the consumer of each queue in its own
//! tokio task. A Store that gives the queue back has Core's consumer write it. It also runs the
//! Store call of each read in its own tokio task.
//!
//! Core's consumer writes one append at a time, and resends an append through a Store outage up to
//! a deadline. Then it refuses that append and every later one of the queue. [`StreamSettings`]
//! has the retry and outage rules, and the limit of requests in flight to each Store.
//!
//! # Order of answers
//!
//! The answers of one queue reach the run in queue order, from one tokio task that waits for them
//! one by one. The result of a `FlushStream` comes from the answers before it, so an answer that
//! overtook an earlier one could put a refusal in the wrong result.
//!
//! # Reads
//!
//! The read time of the Workflow Task bounds the Store call of a read, in two ways. The read waits
//! for a Record for at most [`READ_WAIT_SHARE`] of the time left, so a Store that answers at the
//! end of the wait still answers in time. And the call ends when the read time does. A read that
//! waits for a Record then receives a page with no Records and `wait_cut` set. A read with no wait
//! goes on as a check, because only the Store can say that the Stream has no Record after the
//! offset.
//!
//! A try of a read is in an outage when the Store returns `StoreUnavailable`, panics, or doesn't
//! answer within `try_deadline` plus the wait that the try asks for. From its first such try, a
//! read retries as an append does, the read time no longer bounds it, and it ends only with an
//! answer of the Store or, after `outage_deadline`, with the failure of its last try.

use super::{
    RunningRead, StreamRuntimes, StreamSettings, is_outage,
    read::{ReadAnswer, record_bytes},
    reads::MAX_TASK_RECORD_BYTES,
    recorded,
};
use crate::worker::{
    client::WorkerClient,
    workflow::{
        LocalResolution, LocalResolutionMsg,
        workflow_stream::{LocalInput, LocalInputs},
    },
};
use backon::{BackoffBuilder, ExponentialBuilder};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use temporalio_client::jittered;
use temporalio_common::protos::constants::STREAM_WAKE_SIGNAL_NAME;
use temporalio_streams::{
    AnyReason, AppendConsumer, AppendError, AppendItem, AppendQueue, Flushed, PendingFlush,
    ReadError, StreamAppender, StreamError, StreamRuntime,
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, ReadRecordsRequest, ReadRecordsResponse,
        StreamRecord, sdk::StreamRef,
    },
};
use tokio::{
    runtime::Handle,
    sync::{Semaphore, mpsc, mpsc::UnboundedSender},
    task::AbortHandle,
    time::Instant,
};
use tokio_util::task::AbortOnDropHandle;
use tonic::Code;
use tracing::{Span, debug, warn};

/// Maximum jitter of a retry wait, as a fraction of the wait. Client call retries use the same
/// value.
const RETRY_RANDOMIZATION: f64 = 0.2;

/// The shortest time between two Store calls of a read whose Store answers with no Records
/// before the wait of the read is over.
pub(super) const MIN_ASK_AGAIN: Duration = Duration::from_millis(100);

/// The share of the read time left that a read waits for a Record. The rest leaves room for the
/// answer of a Store that answers at the end of the wait.
pub(super) const READ_WAIT_SHARE: f64 = 0.9;

/// How long the Store can take to answer a Store call with no wait that the read time doesn't
/// bound. Such a call holds the Workflow Task open, so its deadline is short.
const READ_CHECK_DEADLINE: Duration = Duration::from_secs(1);

/// How long each try of a watch waits for a Record. A watch holds no Workflow Task, so it waits a
/// long time and reads again, to cut the Store calls on a quiet Stream.
const WATCH_WAIT: Duration = Duration::from_secs(30);

/// An answer that a run receives from the manager.
#[derive(Debug)]
pub(crate) enum StreamResolution {
    /// The answer to a flush that the run pushed.
    Flush { flush_id: u64, flushed: Flushed },
    /// The outcome of the Store call of read `seq`.
    Read {
        seq: u32,
        read_id: u64,
        outcome: ReadOutcome,
    },
    /// The outcome of a read-ahead Store call, by its id.
    ReadAhead { id: u64, outcome: ReadAheadOutcome },
}

/// What the Store call of a read gives its run.
#[derive(Debug)]
pub(crate) enum ReadOutcome {
    /// The result for Workflow code.
    Answered(ReadAnswer),
    /// A check found no Record, so the read waits for the next Workflow Task.
    FoundNothing,
    /// A try of the read is in an outage. The call goes on across Workflow Tasks.
    Outage,
}

/// What a read-ahead Store call gives its run. A read-ahead that finds Records holds them for the
/// next read of the position. One that finds nothing, fails, or has no free request slot ends the
/// chain.
#[derive(Debug)]
pub(crate) enum ReadAheadOutcome {
    /// The Records read ahead, always at least one.
    Page(Vec<StreamRecord>),
    /// Nothing is held, and the chain ends.
    Nothing,
}

/// The Store call of a read.
#[derive(Debug)]
pub(crate) struct ReadCall {
    pub(crate) seq: u32,
    /// Lets the run tell the answer of this call from the answer of a call that it stopped.
    pub(crate) read_id: u64,
    pub(crate) stream: StreamRef,
    /// Sent by each Store call of the read, with the wait that is left.
    pub(crate) request: ReadRecordsRequest,
    pub(crate) mode: ReadMode,
}

/// How the Store call of a read asks for its page.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ReadMode {
    /// Waits up to this long for a Record, within the read time.
    Page(Duration),
    /// Makes one Store call with no wait and the deadline [`READ_CHECK_DEADLINE`], so the
    /// completion of the Workflow Task waits for it only briefly.
    Check,
}

/// A read-ahead Store call, which reads the next page of a Stream after a delivered one.
#[derive(Debug)]
pub(crate) struct ReadAheadCall {
    /// Tells the answer of this call apart, and names it for a stop.
    pub(crate) id: u64,
    pub(crate) stream: StreamRef,
    /// Reads with no wait, and the request slot of the Store only when one is free.
    pub(crate) request: ReadRecordsRequest,
}

/// The parked reads of a run, watched for a Record so Core wakes the run before its read timer.
#[derive(Debug)]
pub(super) struct WatchRequest {
    pub(super) workflow_id: String,
    pub(super) run_id: String,
    /// Fixed per parking, so the server dedupes a resend of the wake Signal.
    pub(super) request_id: String,
    /// One per parked read: the Stream it reads, and the offset it waits past.
    pub(super) reads: Vec<(StreamRef, Vec<u8>)>,
}

/// Opens the append queues of a Worker's runs, and runs their consumers on the Worker's tokio
/// runtime, so a slow Store never blocks the thread that drives the runs.
pub(crate) struct StreamManager {
    runtimes: StreamRuntimes,
    handle: Handle,
    /// Signals a run that waits on a Stream, from the watcher.
    client: Arc<dyn WorkerClient>,
    /// The local inputs of the runs, which receive the flush answers and the heartbeat timeouts.
    pub(super) local_tx: UnboundedSender<LocalInput>,
    /// The free request slots of each Store, keyed by Store name.
    slots: HashMap<String, Arc<Semaphore>>,
    /// The free watch slots of each Store, keyed by Store name. A Store with the wake off for it
    /// has no entry.
    watch_slots: HashMap<String, Arc<Semaphore>>,
}

impl StreamManager {
    /// Creates a manager that runs consumers on the current tokio runtime, which must be the
    /// Worker's, and sends each flush answer to its run through `local_tx`.
    pub(in crate::worker::workflow) fn new(
        runtimes: StreamRuntimes,
        client: Arc<dyn WorkerClient>,
        local_tx: UnboundedSender<LocalInput>,
    ) -> Self {
        let slots = runtimes
            .stores()
            .map(|store| {
                let limit = runtimes.settings(store).max_concurrent_requests;
                (store.to_string(), Arc::new(Semaphore::new(limit)))
            })
            .collect();
        let watch_slots = runtimes
            .stores()
            .filter_map(|store| {
                let limit = runtimes.settings(store).max_concurrent_watches;
                (limit > 0).then(|| (store.to_string(), Arc::new(Semaphore::new(limit))))
            })
            .collect();
        Self {
            runtimes,
            handle: Handle::current(),
            client,
            local_tx,
            slots,
            watch_slots,
        }
    }

    /// Opens the queue of the run `run_id` for `stream`, and starts the tokio task that consumes it
    /// and forwards its answers.
    pub(super) fn open(&self, run_id: &str, stream: &StreamRef) -> RunAppender {
        let store = &stream.store;
        let runtime = self
            .runtimes
            .get(store)
            .cloned()
            .expect("The run pushes nothing to a Store with no runtime");
        let settings = self.runtimes.settings(store);
        let slots = self.slots[store].clone();
        let (appender, queue) = runtime.open_appender();
        let (pending, mut flushes) = mpsc::unbounded_channel::<Pending>();
        let local_tx = self.local_tx.clone();
        let run_id = run_id.to_string();
        let task = self.handle.spawn(async move {
            let consume = async {
                match runtime.consume_appends(queue) {
                    AppendConsumer::Taken(consumer) => consumer.await,
                    AppendConsumer::Declined(queue) => {
                        write_appends(queue, &runtime, settings, &slots).await
                    }
                }
            };
            let forward = async {
                while let Some((flush_id, pending, refused)) = flushes.recv().await {
                    // A dropped flush leaves its appends unknown, so no later answer is forwarded.
                    // Ending the tokio task makes the run fail the Workflow Task at its heartbeat.
                    let Ok(flushed) = pending.await else {
                        break;
                    };
                    let flushed = Flushed::new(flushed.last_offset, flushed.refusal.or(refused));
                    let input = LocalInputs::LocalResolution(LocalResolutionMsg {
                        run_id: run_id.clone(),
                        res: LocalResolution::Stream(StreamResolution::Flush { flush_id, flushed }),
                    });
                    let span = Span::current();
                    let _ = local_tx.send(LocalInput { input, span });
                }
            };
            // The forwarder goes first, so an answer is on its way to the run before the consumer
            // reads on. A consumer can answer its last flush and end in one poll.
            tokio::pin!(forward);
            tokio::select! {
                biased;
                () = &mut forward => {}
                () = consume => forward.await,
            }
        });
        RunAppender {
            appender,
            pending,
            task: task.abort_handle(),
        }
    }

    /// Starts the Store call of `call` for the run `run_id`, and sends its outcome to the run. A
    /// call in [`ReadMode::Page`] ends after the read time that `read_time` returns, and runs as a
    /// check if that read time is over. Dropping the returned handle stops the call.
    pub(super) fn read(
        &self,
        run_id: &str,
        call: ReadCall,
        read_time: impl FnOnce() -> Duration,
    ) -> RunningRead {
        let store = &call.stream.store;
        let runtime = self
            .runtimes
            .get(store)
            .cloned()
            .expect("The run reads from no Store with no runtime");
        let settings = self.runtimes.settings(store);
        let slots = self.slots[store].clone();
        let local_tx = self.local_tx.clone();
        let run_id = run_id.to_string();
        let span = Span::current();
        let ReadCall {
            seq,
            read_id,
            request,
            mode,
            ..
        } = call;
        let mode = match mode {
            ReadMode::Page(wait) => Bound::Page {
                wait,
                read_time: read_time(),
            },
            ReadMode::Check => Bound::Check,
        };
        let answered = Arc::new(AtomicBool::new(false));
        let task_answered = answered.clone();
        let handle = AbortOnDropHandle::new(self.handle.spawn(async move {
            let send = |outcome| {
                let input = LocalInputs::LocalResolution(LocalResolutionMsg {
                    run_id: run_id.clone(),
                    res: LocalResolution::Stream(StreamResolution::Read {
                        seq,
                        read_id,
                        outcome,
                    }),
                });
                let span = span.clone();
                let _ = local_tx.send(LocalInput { input, span });
            };
            // An outage is not the final answer, so the read stays outstanding after one.
            let outage = || send(ReadOutcome::Outage);
            let outcome = read_call(&runtime, request, mode, settings, &slots, outage).await;
            task_answered.store(true, Ordering::Release);
            send(outcome);
        }));
        RunningRead { handle, answered }
    }

    /// Reads the next page of a Stream ahead of the read that asks for it. The call takes a request
    /// slot only when one is free, makes one try with no wait, and is not retried, so it never
    /// delays a read or an append and never holds or fails a Workflow Task.
    pub(super) fn read_ahead(&self, run_id: &str, call: ReadAheadCall) -> RunningRead {
        let store = &call.stream.store;
        let runtime = self
            .runtimes
            .get(store)
            .cloned()
            .expect("The run reads from no Store with no runtime");
        let settings = self.runtimes.settings(store);
        let slots = self.slots[store].clone();
        let local_tx = self.local_tx.clone();
        let run_id = run_id.to_string();
        let span = Span::current();
        let ReadAheadCall { id, request, .. } = call;
        let answered = Arc::new(AtomicBool::new(false));
        let task_answered = answered.clone();
        let handle = AbortOnDropHandle::new(self.handle.spawn(async move {
            let outcome = read_ahead_call(&runtime, request, settings, &slots).await;
            task_answered.store(true, Ordering::Release);
            let input = LocalInputs::LocalResolution(LocalResolutionMsg {
                run_id,
                res: LocalResolution::Stream(StreamResolution::ReadAhead { id, outcome }),
            });
            let _ = local_tx.send(LocalInput { input, span });
        }));
        RunningRead { handle, answered }
    }

    /// Watches each parked read of `request` for a Record, and sends the run one wake Signal when
    /// a Record arrives on any of them. Each watch waits with a slot from its Store's watch pool,
    /// so it never takes a slot from an append or a live read. A read on a Store with the wake off
    /// is left for the run's next Workflow Task. Dropping the returned handle stops the watch.
    pub(super) fn watch(&self, request: WatchRequest) -> RunWatch {
        let WatchRequest {
            workflow_id,
            run_id,
            request_id,
            reads,
        } = request;
        let watchers = reads
            .into_iter()
            .filter_map(|(stream, after_offset)| {
                let store = &stream.store;
                let runtime = self.runtimes.get(store).cloned()?;
                let slots = self.watch_slots.get(store).cloned()?;
                let settings = self.runtimes.settings(store);
                let request = ReadRecordsRequest {
                    stream_id: stream.id,
                    after_offset,
                    max_records: 1,
                    max_bytes: 1,
                    wait: Some(
                        prost_types::Duration::try_from(WATCH_WAIT)
                            .expect("WATCH_WAIT fits a proto `Duration`"),
                    ),
                };
                Some(WatchOne {
                    runtime,
                    slots,
                    settings,
                    request,
                })
            })
            .collect();
        let client = self.client.clone();
        let task = self.handle.spawn(watch_task(
            watchers,
            client,
            workflow_id,
            run_id,
            request_id,
        ));
        RunWatch {
            task: task.abort_handle(),
        }
    }
}

/// A pushed flush with its id, and the refusal of the check of the append before it, if any.
type Pending = (u64, PendingFlush, Option<AppendError>);

/// The caller's end of one append queue of a run, and the tokio task that consumes the queue and
/// forwards its answers. Dropping it ends the queue and stops the tokio task.
pub(super) struct RunAppender {
    appender: StreamAppender,
    pending: mpsc::UnboundedSender<Pending>,
    task: AbortHandle,
}

impl RunAppender {
    pub(super) fn append(
        &self,
        request: AppendRecordsRequest,
        request_id: String,
    ) -> Result<(), AppendError> {
        self.appender.append(request, request_id)
    }

    /// Pushes flush `flush_id`. Its answer reports `refused` unless the Store refused an append
    /// first.
    pub(super) fn flush(&self, flush_id: u64, refused: Option<AppendError>) {
        let pending = self.appender.flush();
        // A send fails only once the tokio task has ended. The run then fails the Workflow Task
        // at its heartbeat.
        let _ = self.pending.send((flush_id, pending, refused));
    }

    /// Whether the tokio task has ended, as after a dropped flush. Its flushes then never receive
    /// an answer.
    pub(super) fn ended(&self) -> bool {
        self.task.is_finished()
    }
}

impl Drop for RunAppender {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// A running watch of a run's parked reads. Dropping it stops the watch and the Store calls in
/// flight, as when the run's next Workflow Task opens or the run leaves the cache.
pub(super) struct RunWatch {
    task: AbortHandle,
}

impl Drop for RunWatch {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The watch of one parked read, on its Store's runtime and watch pool.
struct WatchOne {
    runtime: Arc<StreamRuntime>,
    slots: Arc<Semaphore>,
    settings: StreamSettings,
    request: ReadRecordsRequest,
}

/// Watches the parked reads, and sends one wake Signal when the first of them finds a Record or
/// fails with an error that isn't an outage. A read with no watcher (its Store has the wake off)
/// is left out, and a run with none sends no Signal.
async fn watch_task(
    watchers: Vec<WatchOne>,
    client: Arc<dyn WorkerClient>,
    workflow_id: String,
    run_id: String,
    request_id: String,
) {
    if watchers.is_empty() {
        return;
    }
    let mut tries: FuturesUnordered<_> = watchers.into_iter().map(watch_one).collect();
    // The first read to resolve wakes the run. The rest stop with this task.
    tries.next().await;
    send_wake(&*client, workflow_id, run_id, request_id).await;
}

/// Reads the Stream with a long wait, over and over, until a Record arrives or the read fails with
/// an error that isn't an outage. A read that waits out its wait with no Record reads again, and
/// one in an outage backs off as an append does, with no deadline. The watch holds a slot only
/// while a read is in flight.
async fn watch_one(w: WatchOne) {
    let WatchOne {
        runtime,
        slots,
        settings,
        request,
    } = w;
    let backoff = || {
        ExponentialBuilder::new()
            .with_min_delay(settings.retry_initial_interval)
            .with_factor(2.0)
            .with_max_delay(settings.retry_max_interval)
            .without_max_times()
            .build()
    };
    let mut outage = None;
    loop {
        let slot = slots
            .acquire()
            .await
            .expect("Nothing closes the watch slots of a Store");
        let read = runtime.read_records(&request);
        let answer = tokio::time::timeout(settings.try_deadline + WATCH_WAIT, read).await;
        drop(slot);
        let outage_now = match answer {
            // A Record arrived, so wake the run. Its read reads the page again in the next task.
            Ok(Ok(page)) if !page.records.is_empty() => return,
            // The wait ended with no Record, so read again with a fresh backoff.
            Ok(Ok(_)) => false,
            // An outage, or no answer in time, backs off and reads again.
            Ok(Err(error)) if is_outage(&error) => true,
            Err(_) => true,
            // Any other Store error wakes the run, so its read receives the error in the next task.
            Ok(Err(_)) => return,
        };
        if outage_now {
            let waits = outage.get_or_insert_with(backoff);
            let wait = jittered(waits.next().unwrap_or_default(), RETRY_RANDOMIZATION);
            tokio::time::sleep(wait).await;
        } else {
            outage = None;
        }
    }
}

/// Sends one wake Signal to the run, and resends it with the same request id while the server
/// returns a retryable error, so the server dedupes a resend. Stops on a closed run, the Signal
/// limit, a permission error, or an error it doesn't expect.
async fn send_wake(
    client: &dyn WorkerClient,
    workflow_id: String,
    run_id: String,
    request_id: String,
) {
    let mut waits = ExponentialBuilder::new()
        .with_min_delay(Duration::from_millis(100))
        .with_factor(2.0)
        .with_max_delay(Duration::from_secs(2))
        .without_max_times()
        .build();
    loop {
        let sent = client
            .signal_workflow_execution(
                workflow_id.clone(),
                run_id.clone(),
                STREAM_WAKE_SIGNAL_NAME.to_string(),
                request_id.clone(),
            )
            .await;
        let status = match sent {
            Ok(_) => return,
            Err(status) => status,
        };
        match status.code() {
            Code::NotFound => {
                debug!(run_id, "The run is closed, so its Stream wake Signal stops");
                return;
            }
            Code::InvalidArgument => {
                warn!(
                    run_id,
                    "The run reached its Signal limit, so its Stream wake Signal stops"
                );
                return;
            }
            Code::PermissionDenied | Code::Unauthenticated => {
                warn!(
                    run_id,
                    "The Worker may not Signal the run, so its Stream wake Signal stops"
                );
                return;
            }
            Code::DataLoss
            | Code::Internal
            | Code::Unknown
            | Code::ResourceExhausted
            | Code::Aborted
            | Code::OutOfRange
            | Code::Unavailable => {
                let wait = jittered(waits.next().unwrap_or_default(), RETRY_RANDOMIZATION);
                tokio::time::sleep(wait).await;
            }
            other => {
                warn!(run_id, ?other, "A Stream wake Signal failed and stops");
                return;
            }
        }
    }
}

/// Core's consumer of an append queue, for a Store that declines the queue. It writes one append
/// at a time with [`StreamRuntime::append_records`], and resends an append through an outage,
/// under `settings`. After it refuses an append for an outage, it refuses the rest of the queue
/// with no request. `slots` limits the requests in flight to the Store.
async fn write_appends(
    mut queue: AppendQueue,
    runtime: &StreamRuntime,
    settings: StreamSettings,
    slots: &Semaphore,
) {
    let (mut last_offset, mut refusal) = (None, None);
    let mut stopped: Option<AppendError> = None;
    while let Some(item) = queue.next().await {
        match item {
            AppendItem::Append {
                request,
                request_id,
            } => {
                let answer = match &stopped {
                    Some(refused) => Err(refused.clone()),
                    None => tries(settings, slots, runtime, &request, &request_id).await,
                };
                match answer {
                    // An empty offset keeps the last one, so a flush returns the offset the Store
                    // set, not the empty answer of a later append.
                    Ok(appended) if !appended.last_offset.is_empty() => {
                        last_offset = Some(appended.last_offset)
                    }
                    Ok(_) => {}
                    Err(refused) => {
                        // A later Worker sends a refused append again, so a later append written
                        // now would come before it in the Stream.
                        if is_outage(&refused) {
                            stopped = Some(refused.clone());
                        }
                        _ = refusal.get_or_insert(refused);
                    }
                }
            }
            AppendItem::Flush(answer) => {
                answer.answer(Flushed::new(last_offset.take(), refusal.take()));
            }
        }
    }
}

/// Sends the request, and resends it while the Store reports an outage or doesn't answer. The
/// outage starts when the first try fails, and the first failed try after `outage_deadline`
/// returns its failure as the refusal. The request id lets the Store recognize a resend.
async fn tries(
    settings: StreamSettings,
    slots: &Semaphore,
    runtime: &StreamRuntime,
    request: &AppendRecordsRequest,
    request_id: &str,
) -> Result<AppendRecordsResponse, AppendError> {
    let mut waits = ExponentialBuilder::new()
        .with_min_delay(settings.retry_initial_interval)
        .with_factor(2.0)
        .with_max_delay(settings.retry_max_interval)
        .without_max_times()
        .build();
    let mut outage = None;
    loop {
        // The wait for a slot doesn't count against `try_deadline`.
        let slot = slots.acquire().await;
        let slot = slot.expect("Nothing closes the request slots of a Store");
        let send = runtime.append_records(request, request_id);
        let answer = tokio::time::timeout(settings.try_deadline, send).await;
        drop(slot);
        let error = match answer {
            Ok(Err(error)) if is_outage(&error) => error,
            Ok(answer) => return answer,
            Err(_) => StreamError::store_unavailable(format!(
                "The Store gave no answer in {:?}",
                settings.try_deadline
            )),
        };
        if outage.get_or_insert_with(Instant::now).elapsed() >= settings.outage_deadline {
            return Err(error);
        }
        // Jitter keeps many runs from retrying in lockstep.
        let wait = jittered(waits.next().unwrap_or_default(), RETRY_RANDOMIZATION);
        tokio::time::sleep(wait).await;
    }
}

/// What bounds the Store call of a read before an outage.
#[derive(Clone, Copy, Debug)]
enum Bound {
    /// A read that waits up to `wait` for a Record, within `read_time`. A read time that is over
    /// makes the read a check.
    Page { wait: Duration, read_time: Duration },
    /// A check, one try with no wait and the deadline [`READ_CHECK_DEADLINE`].
    Check,
}

/// What a step of a read call leads to.
enum Step {
    Done(ReadOutcome),
    Again,
}

/// Runs the Store call of a live read (see the module docs), and calls `outage` when its first try
/// in an outage fails. A read with a wait asks the Store again, no sooner than [`MIN_ASK_AGAIN`]
/// after the last call, until a Record arrives or the wait is over, since a Store may answer
/// before the wait that it was asked for.
async fn read_call(
    runtime: &StreamRuntime,
    mut request: ReadRecordsRequest,
    mode: Bound,
    settings: StreamSettings,
    slots: &Semaphore,
    mut outage: impl FnMut(),
) -> ReadOutcome {
    let mut mode = match mode {
        Bound::Page { read_time, .. } if read_time.is_zero() => Bound::Check,
        mode => mode,
    };
    let start = Instant::now();
    let (wait, limit) = match mode {
        Bound::Page { wait, read_time } => {
            (wait.min(read_time.mul_f64(READ_WAIT_SHARE)), read_time)
        }
        Bound::Check => (Duration::ZERO, READ_CHECK_DEADLINE),
    };
    let cut = matches!(mode, Bound::Page { wait: asked, .. } if wait < asked);
    let wait_until = start + wait;
    // Until the first try in an outage, the read time or the deadline of the check bounds the
    // call.
    let mut end = Some(start + limit);
    let mut outage_start: Option<Instant> = None;
    let mut retries = ExponentialBuilder::new()
        .with_min_delay(settings.retry_initial_interval)
        .with_factor(2.0)
        .with_max_delay(settings.retry_max_interval)
        .without_max_times()
        .build();
    let mut ask_at = None;
    loop {
        let step = async {
            if let Some(at) = ask_at.take() {
                tokio::time::sleep_until(at).await;
            }
            // A read holds its slot while the Store holds its request, so also during its wait.
            // The slot comes first, so the Store isn't asked to wait longer than the read has
            // left.
            let slot = slots.acquire().await;
            let slot = slot.expect("Nothing closes the request slots of a Store");
            let sent = Instant::now();
            let left = wait_until.saturating_duration_since(sent);
            let proto_wait = prost_types::Duration::try_from(left);
            request.wait = (!left.is_zero())
                .then(|| proto_wait.expect("The read time fits in a proto `Duration`"));
            // The Store can take the whole wait to answer, so the deadline of the try includes it.
            let deadline = settings.try_deadline.saturating_add(left);
            let read = runtime.read_records(&request);
            let answer = tokio::time::timeout(deadline, read).await;
            drop(slot);
            let error = match answer {
                Ok(Ok(page)) => {
                    let wait_over = Instant::now() >= wait_until;
                    if page.records.is_empty() && wait_over {
                        if matches!(mode, Bound::Check) && outage_start.is_none() {
                            return Step::Done(ReadOutcome::FoundNothing);
                        }
                        let answer = if cut {
                            ReadAnswer::cut()
                        } else {
                            answer_of(Ok(page))
                        };
                        return Step::Done(ReadOutcome::Answered(answer));
                    }
                    if !page.records.is_empty() {
                        return Step::Done(ReadOutcome::Answered(answer_of(Ok(page))));
                    }
                    let next = sent + MIN_ASK_AGAIN;
                    if next < wait_until {
                        ask_at = Some(next);
                        return Step::Again;
                    }
                    tokio::time::sleep_until(wait_until).await;
                    let answer = if cut {
                        ReadAnswer::cut()
                    } else {
                        answer_of(Ok(page))
                    };
                    return Step::Done(ReadOutcome::Answered(answer));
                }
                Ok(Err(error)) if !is_outage(&error) => {
                    return Step::Done(ReadOutcome::Answered(answer_of(Err(error))));
                }
                Ok(Err(error)) => error,
                Err(_) => no_answer(deadline),
            };
            let first = outage_start.is_none();
            let since = *outage_start.get_or_insert_with(Instant::now);
            if since.elapsed() >= settings.outage_deadline {
                return Step::Done(ReadOutcome::Answered(answer_of(Err(error))));
            }
            if first {
                outage();
            }
            // Jitter keeps many reads from retrying in lockstep.
            let retry = jittered(retries.next().unwrap_or_default(), RETRY_RANDOMIZATION);
            ask_at = Some(Instant::now() + retry);
            Step::Again
        };
        let step = match end {
            Some(end) => tokio::time::timeout_at(end, step).await.ok(),
            None => Some(step.await),
        };
        if outage_start.is_some() {
            end = None;
        }
        match (step, mode) {
            (Some(Step::Done(outcome)), _) => return outcome,
            (Some(Step::Again), _) => {}
            (None, Bound::Page { wait, .. }) if !wait.is_zero() => {
                return ReadOutcome::Answered(ReadAnswer::cut());
            }
            // Only the Store can say that the Stream has no Record, so a read with no wait goes on
            // as a check.
            (None, Bound::Page { .. }) => {
                mode = Bound::Check;
                end = Some(Instant::now() + READ_CHECK_DEADLINE);
                ask_at = None;
            }
            (None, Bound::Check) => return ReadOutcome::FoundNothing,
        }
    }
}

/// Reads one page ahead with no wait, holding a request slot only if one is free. It gives the
/// Records it finds, or nothing on an empty page, a failure, a timeout, or no free slot.
async fn read_ahead_call(
    runtime: &StreamRuntime,
    request: ReadRecordsRequest,
    settings: StreamSettings,
    slots: &Semaphore,
) -> ReadAheadOutcome {
    let Ok(slot) = slots.try_acquire() else {
        return ReadAheadOutcome::Nothing;
    };
    let read = runtime.read_records(&request);
    let answer = tokio::time::timeout(settings.try_deadline, read).await;
    drop(slot);
    match answer {
        Ok(Ok(page)) if !page.records.is_empty() => ReadAheadOutcome::Page(page.records),
        _ => ReadAheadOutcome::Nothing,
    }
}

/// Converts the answer of a Store call to the answer of a read.
fn answer_of(answer: Result<ReadRecordsResponse, ReadError>) -> ReadAnswer {
    let records = answer.and_then(|page| {
        // The runtime returns one Record even if it is over the `max_bytes` of the read, and a
        // Record over the limit of a Workflow Task would fit in no Workflow Task.
        let bytes = u64::try_from(record_bytes(&page.records));
        if bytes.is_ok_and(|bytes| bytes <= MAX_TASK_RECORD_BYTES) {
            return Ok(page.records);
        }
        Err(ReadError::new(
            AnyReason::Unsupported,
            format!("A Stream Record exceeds the {MAX_TASK_RECORD_BYTES}-byte Workflow Task limit"),
        ))
    });
    ReadAnswer::new(records.map_err(|error| recorded(&error)))
}

fn no_answer(time: Duration) -> ReadError {
    StreamError::store_unavailable(format!("The Store gave no answer in {time:?}"))
}

#[cfg(test)]
mod tests {
    use super::{
        super::{
            RunStreams, RunningRead,
            marker::ReadResult,
            test_store::{Entry, Fault, Model, ModelStore, client},
        },
        *,
    };
    use crate::{test_help::stream_store::MemoryStore, worker::client::mocks::mock_worker_client};
    use parking_lot::Mutex;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::{collections::HashSet, time::Duration};
    use temporalio_common::protos::temporal::api::common::v1::Payload;
    use temporalio_streams::{
        AnyError, ReadReason, StreamStore,
        proto::{
            AppendRecord, CreateStreamRequest, Producer, StreamRecord, WorkflowProducer,
            WorkflowTaskAttempt, producer::Kind,
        },
        record::StoreLimits,
    };

    async fn store(ids: &[&str]) -> Arc<MemoryStore> {
        let store = Arc::new(MemoryStore::default());
        for id in ids {
            let create = CreateStreamRequest {
                stream_id: id.to_string(),
                ..Default::default()
            };
            store.create_stream(&create, id).await.unwrap();
        }
        store
    }

    /// A mock Worker client with no expectations, for tests that never watch a Stream.
    fn worker_client() -> Arc<dyn WorkerClient> {
        Arc::new(mock_worker_client())
    }

    /// An append of one empty Record to Stream `id`, from a Workflow Producer.
    fn request(id: &str) -> AppendRecordsRequest {
        let producer = WorkflowProducer {
            namespace: "n".to_string(),
            workflow_id: id.to_string(),
            run_id: id.to_string(),
            workflow_task_id: 0,
            attempt: Some(WorkflowTaskAttempt {
                started_event_id: 3,
                attempt: 1,
                started_time: Some(Default::default()),
            }),
        };
        AppendRecordsRequest {
            stream_id: id.to_string(),
            producer: Some(Producer {
                kind: Some(Kind::Workflow(producer)),
            }),
            records: vec![AppendRecord {
                body: Some(Payload::default()),
            }],
        }
    }

    // A try that waits to retry gives its request slot back, so another queue of the same Store
    // goes on. The paused clock moves only when every task is idle, so that answer comes at 0 s.
    #[tokio::test(start_paused = true)]
    async fn a_try_that_waits_to_retry_gives_its_slot_back() {
        let store = store(&["a", "b"]).await;
        store.fail(AnyError::store_unavailable("down"), 1);
        let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
        let settings = StreamSettings::builder()
            .retry_initial_interval(Duration::from_secs(60))
            .retry_max_interval(Duration::from_secs(60))
            .max_concurrent_requests(1)
            .build();
        let runtimes = StreamRuntimes::new([(String::new(), runtime)])
            .unwrap()
            .with_settings(settings)
            .unwrap();
        let (local_tx, mut local_rx) = mpsc::unbounded_channel();
        let manager = StreamManager::new(runtimes, worker_client(), local_tx);
        let open = |id: &str, flush_id| {
            let stream = StreamRef {
                id: id.to_string(),
                store: String::new(),
            };
            let appender = manager.open(id, &stream);
            appender.append(request(id), id.to_string()).unwrap();
            appender.flush(flush_id, None);
            appender
        };
        let start = Instant::now();
        let (_a, _b) = (open("a", 1), open("b", 2));
        let mut answered = vec![];
        for _ in 0..2 {
            let LocalInputs::LocalResolution(LocalResolutionMsg {
                res: LocalResolution::Stream(StreamResolution::Flush { flush_id, .. }),
                ..
            }) = local_rx.recv().await.unwrap().input
            else {
                panic!("The manager sends only flush answers");
            };
            answered.push((flush_id, start.elapsed()));
        }
        assert_eq!(answered[0].1, Duration::ZERO, "{answered:?}");
    }

    // The first failed try after `outage_deadline` refuses its append, and every later append of
    // the queue receives the same refusal with no request. A new queue of the Stream writes again.
    #[tokio::test(start_paused = true)]
    async fn an_outage_refusal_refuses_the_rest_of_its_queue() {
        let store = store(&["s"]).await;
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        // Each wait takes 8 to 12 s, so the tries of the first append come at 0 s, 8 to 12 s and
        // 16 to 24 s, and only the third is past the deadline.
        let deadline = Duration::from_secs(14);
        let settings = StreamSettings::builder()
            .retry_initial_interval(Duration::from_secs(10))
            .retry_max_interval(Duration::from_secs(10))
            .outage_deadline(deadline)
            .build();
        let slots = Semaphore::new(1);
        let down = || AnyError::store_unavailable("down");
        let refused = || Some(down().into());
        // Returns the refusal in the answer of the flush after append `seq`, how long the answer
        // took, and the number of requests that the Store has received.
        let appended = async |appender: &StreamAppender, seq: u32| {
            let start = Instant::now();
            appender.append(request("s"), seq.to_string()).unwrap();
            let flushed = appender.flush().await.unwrap();
            (flushed.refusal, start.elapsed(), store.requests().len())
        };
        let (appender, queue) = runtime.open_appender();
        let first_queue = async {
            store.fail(down(), 3);
            let (refusal, after, tries) = appended(&appender, 1).await;
            assert!(after >= deadline, "{after:?}");
            assert_eq!((refusal, tries), (refused(), 3));
            // The Store is up again.
            assert_eq!(appended(&appender, 2).await, (refused(), Duration::ZERO, 3));
        };
        tokio::select! {
            () = write_appends(queue, &runtime, settings, &slots) => unreachable!(),
            () = first_queue => {}
        }
        let (appender, queue) = runtime.open_appender();
        let zero = StreamSettings {
            outage_deadline: Duration::ZERO,
            ..settings
        };
        let second_queue = async {
            assert_eq!(appended(&appender, 3).await, (None, Duration::ZERO, 4));
            store.fail(down(), 1);
            assert_eq!(appended(&appender, 4).await, (refused(), Duration::ZERO, 5));
        };
        tokio::select! {
            () = write_appends(queue, &runtime, zero, &slots) => unreachable!(),
            () = second_queue => {}
        }
    }

    /// A read of Stream "s" from its start, as Core sends it.
    fn read_request() -> ReadRecordsRequest {
        ReadRecordsRequest {
            stream_id: "s".to_string(),
            max_records: 10,
            max_bytes: 1 << 20,
            ..Default::default()
        }
    }

    /// How a read in a test ends.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Ended {
        Cut,
        Empty,
        Page,
        Failure,
        Nothing,
    }

    fn ended(outcome: ReadOutcome) -> Ended {
        match outcome {
            ReadOutcome::Answered(answer) => match answer.result {
                ReadResult::Cut => Ended::Cut,
                ReadResult::Empty => Ended::Empty,
                ReadResult::Page { .. } => Ended::Page,
                ReadResult::Failure(_) => Ended::Failure,
            },
            ReadOutcome::FoundNothing => Ended::Nothing,
            ReadOutcome::Outage => panic!("A read call ends with an answer"),
        }
    }

    // The read time of the Workflow Task ends the call of a read. A read that waits for a Record
    // receives a cut page. A read with no wait goes on as a check, because only the Store can say
    // that the Stream has no Record, and a check with no answer finds nothing. A Record that
    // arrives ends the wait.
    #[rstest::rstest]
    #[case::waiting_on_a_silent_store(true, 30_000, None, Ended::Cut, 2000, 1)]
    #[case::waiting_on_an_empty_stream(false, 30_000, None, Ended::Cut, 1800, 1)]
    #[case::a_wait_within_the_read_time(false, 1000, None, Ended::Empty, 1000, 1)]
    #[case::a_record_ends_the_wait(false, 30_000, Some(500), Ended::Page, 500, 1)]
    #[case::no_wait_on_a_silent_store(true, 0, None, Ended::Nothing, 3000, 2)]
    #[tokio::test(start_paused = true)]
    async fn the_read_time_ends_the_call_of_a_read(
        #[case] silent: bool,
        #[case] wait_ms: u64,
        #[case] record_at_ms: Option<u64>,
        #[case] expected: Ended,
        #[case] elapsed_ms: u64,
        #[case] calls: usize,
    ) {
        let store = store(&["s"]).await;
        if silent {
            store.hold_stream("s");
        }
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let settings = StreamSettings {
            try_deadline: Duration::from_secs(600),
            ..Default::default()
        };
        let slots = Semaphore::new(1);
        let started = Instant::now();
        let mode = Bound::Page {
            wait: Duration::from_millis(wait_ms),
            read_time: Duration::from_secs(2),
        };
        let read = read_call(&runtime, read_request(), mode, settings, &slots, || {
            panic!("A healthy Store has no outage")
        });
        let append = async {
            let Some(at) = record_at_ms else {
                return std::future::pending().await;
            };
            tokio::time::sleep(Duration::from_millis(at)).await;
            store.append_records(&request("s"), "a").await.unwrap();
            std::future::pending().await
        };
        let outcome = tokio::select! {
            outcome = read => outcome,
            () = append => unreachable!(),
        };
        assert_eq!(started.elapsed(), Duration::from_millis(elapsed_ms));
        assert_eq!(ended(outcome), expected);
        assert_eq!(store.reads().len(), calls);
        assert_eq!(slots.available_permits(), 1);
    }

    // A healthy Store that holds a read for its whole wait is no outage, as with a 30 s Workflow
    // Task timeout, whose read time of 15 s is longer than the try deadline of 5 s.
    #[tokio::test(start_paused = true)]
    async fn a_store_that_holds_a_read_for_its_wait_is_no_outage() {
        let store = store(&["s"]).await;
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let slots = Semaphore::new(1);
        let started = Instant::now();
        let mode = Bound::Page {
            wait: Duration::from_secs(60),
            read_time: Duration::from_secs(15),
        };
        let settings = StreamSettings::default();
        let outcome = read_call(&runtime, read_request(), mode, settings, &slots, || {
            panic!("A healthy Store has no outage")
        });
        assert_eq!(ended(outcome.await), Ended::Cut);
        assert_eq!(started.elapsed(), Duration::from_millis(13_500));
        assert_eq!(store.reads().len(), 1);
    }

    // A check holds the completion open, so its wait for a request slot is part of its deadline.
    // With no free slot, the check finds nothing within its deadline and parks the read.
    #[tokio::test(start_paused = true)]
    async fn a_check_with_no_free_slot_parks_within_its_deadline() {
        let store = store(&["s"]).await;
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let slots = Semaphore::new(1);
        let held = slots.acquire().await.unwrap();
        let started = Instant::now();
        let settings = StreamSettings::default();
        let outcome = read_call(
            &runtime,
            read_request(),
            Bound::Check,
            settings,
            &slots,
            || panic!("A check that waits for a slot is no outage"),
        )
        .await;
        assert_eq!(ended(outcome), Ended::Nothing);
        assert_eq!(started.elapsed(), READ_CHECK_DEADLINE);
        assert_eq!(store.reads().len(), 0);
        drop(held);
    }

    // From the first try in an outage, the read time doesn't end a read. It retries until the
    // Store answers, or until `outage_deadline` passes and it fails with its last try.
    #[rstest::rstest]
    #[case::the_store_answers(3, Ended::Page)]
    #[case::the_deadline_passes(100, Ended::Failure)]
    #[tokio::test(start_paused = true)]
    async fn a_read_in_an_outage_goes_on_until_the_store_answers_or_the_deadline(
        #[case] failures: usize,
        #[case] expected: Ended,
    ) {
        let store = store(&["s"]).await;
        store.append_records(&request("s"), "a").await.unwrap();
        store.fail_reads(AnyError::store_unavailable("Down"), failures);
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let slots = Semaphore::new(1);
        let settings = StreamSettings {
            retry_initial_interval: Duration::from_secs(1),
            retry_max_interval: Duration::from_secs(1),
            outage_deadline: Duration::from_secs(10),
            ..Default::default()
        };
        let mut outages = 0;
        let mode = Bound::Page {
            wait: Duration::ZERO,
            read_time: Duration::from_millis(500),
        };
        let outcome = read_call(&runtime, read_request(), mode, settings, &slots, || {
            outages += 1;
        });
        assert_eq!(ended(outcome.await), expected);
        assert_eq!(outages, 1);
        assert_eq!(slots.available_permits(), 1);
    }

    // A Store that panics on a read is no outage. The read's tokio task ends with no answer, and
    // its handle reports it so the run fails the Workflow Task at its heartbeat.
    #[tokio::test(start_paused = true)]
    async fn a_read_whose_store_panics_ends_with_no_answer() {
        let store = store(&["s"]).await;
        store.panic_reads(1);
        let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
        let runtimes = StreamRuntimes::new([(String::new(), runtime)]).unwrap();
        let (local_tx, mut local_rx) = mpsc::unbounded_channel();
        let manager = StreamManager::new(runtimes, worker_client(), local_tx);
        let call = ReadCall {
            seq: 1,
            read_id: 1,
            stream: StreamRef {
                id: "s".to_string(),
                store: String::new(),
            },
            request: read_request(),
            mode: ReadMode::Page(Duration::from_secs(30)),
        };
        let read = manager.read("r", call, || Duration::from_secs(10));
        store
            .wait_until(|store| store.reads().len() == 1 && store.pending_calls() == 0)
            .await;
        assert!(read.handle.is_finished());
        // The task panicked before it could set `answered`, so no answer reached the run.
        assert!(!read.answered.load(Ordering::Acquire));
        assert!(local_rx.try_recv().is_err());
    }

    // A read whose task sent its answer and then finished is waiting to be applied, not silent, so
    // the heartbeat check does not fail the Workflow Task for it. A read that ended with no answer
    // still does. The window is reproduced with no sleep: the run holds the sent answer unapplied.
    #[tokio::test(start_paused = true)]
    async fn a_read_waiting_to_be_applied_is_not_reported_as_ended() {
        let store = store(&["s"]).await;
        store.append_records(&request("s"), "a").await.unwrap();
        let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
        let runtimes = StreamRuntimes::new([(String::new(), runtime)]).unwrap();
        let (local_tx, _local_rx) = mpsc::unbounded_channel();
        let manager = StreamManager::new(runtimes, worker_client(), local_tx);
        let call = ReadCall {
            seq: 1,
            read_id: 1,
            stream: StreamRef {
                id: "s".to_string(),
                store: String::new(),
            },
            request: read_request(),
            mode: ReadMode::Page(Duration::from_secs(30)),
        };
        // The Store serves a page, so the task sets `answered` and sends, then finishes. The run
        // keeps the answer in `_local_rx` without applying it.
        let answering = manager.read("r", call, || Duration::from_secs(10));
        store
            .wait_until(|store| store.reads().len() == 1 && store.pending_calls() == 0)
            .await;
        while !answering.handle.is_finished() {
            tokio::task::yield_now().await;
        }
        // A read that finished with no answer, as after a Store panic.
        let silent = RunningRead {
            handle: AbortOnDropHandle::new(tokio::spawn(async {})),
            answered: Arc::new(AtomicBool::new(false)),
        };
        while !silent.handle.is_finished() {
            tokio::task::yield_now().await;
        }
        let run = RunStreams {
            manager: Arc::new(manager),
            run_id: "r".to_string(),
            appenders: HashMap::new(),
            reads: HashMap::from([(1, answering), (2, silent)]),
            watch: None,
        };
        assert!(run.ended_read(&HashSet::from([1])).is_none());
        assert!(run.ended_read(&HashSet::from([2])).is_some());
        assert!(run.ended_read(&HashSet::from([1, 2])).is_some());
    }

    // Dropping the handle of a read stops its Store call. The call gives its request slot back,
    // and the run receives no answer.
    #[tokio::test(start_paused = true)]
    async fn a_stopped_read_leaves_the_store_and_gives_its_slot_back() {
        let store = store(&["s"]).await;
        store.hold_stream("s");
        let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
        let settings = StreamSettings::builder().max_concurrent_requests(1).build();
        let runtimes = StreamRuntimes::new([(String::new(), runtime)])
            .unwrap()
            .with_settings(settings)
            .unwrap();
        let (local_tx, mut local_rx) = mpsc::unbounded_channel();
        let manager = StreamManager::new(runtimes, worker_client(), local_tx);
        let call = ReadCall {
            seq: 1,
            read_id: 1,
            stream: StreamRef {
                id: "s".to_string(),
                store: String::new(),
            },
            request: read_request(),
            mode: ReadMode::Page(Duration::from_secs(30)),
        };
        let read = manager.read("r", call, || Duration::from_secs(10));
        store.wait_until(|store| store.reads().len() == 1).await;
        assert_eq!(manager.slots[""].available_permits(), 0);
        drop(read);
        store.wait_until(|store| store.pending_calls() == 0).await;
        assert_eq!(manager.slots[""].available_permits(), 1);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(local_rx.try_recv().is_err());
    }

    // A read that starts after the read time of its Workflow Task runs as a check, one Store call
    // with no wait. A check that finds no Record gives Workflow code no result.
    #[rstest::rstest]
    #[case::an_empty_stream(0)]
    #[case::a_stream_with_a_record(1)]
    #[tokio::test(start_paused = true)]
    async fn a_read_after_the_read_time_runs_as_a_check(#[case] appends: usize) {
        let store = store(&["s"]).await;
        for append in 0..appends {
            store
                .append_records(&request("s"), &append.to_string())
                .await
                .unwrap();
        }
        let runtime = Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()));
        let runtimes = StreamRuntimes::new([(String::new(), runtime)]).unwrap();
        let (local_tx, mut local_rx) = mpsc::unbounded_channel();
        let manager = StreamManager::new(runtimes, worker_client(), local_tx);
        let call = ReadCall {
            seq: 1,
            read_id: 1,
            stream: StreamRef {
                id: "s".to_string(),
                store: String::new(),
            },
            request: read_request(),
            mode: ReadMode::Page(Duration::from_secs(30)),
        };
        let _read = manager.read("r", call, || Duration::ZERO);
        let LocalInputs::LocalResolution(LocalResolutionMsg {
            res: LocalResolution::Stream(StreamResolution::Read { outcome, .. }),
            ..
        }) = local_rx.recv().await.unwrap().input
        else {
            panic!("The manager sends only read outcomes");
        };
        match (appends, outcome) {
            (0, ReadOutcome::FoundNothing) => {}
            (1, ReadOutcome::Answered(answer)) => {
                assert!(
                    matches!(answer.result, ReadResult::Page { .. }),
                    "{answer:?}"
                );
            }
            (_, outcome) => panic!("{outcome:?}"),
        }
        let waits: Vec<_> = store.reads().iter().map(|read| read.wait).collect();
        assert_eq!(waits, [None]);
    }

    /// The read that a test runs. The Store checks each request against it.
    #[derive(Default)]
    struct Reading {
        after_offset: Vec<u8>,
        max_records: i32,
        /// When the wait of the read is over, unless it never is.
        wait_until: Option<Instant>,
        /// The tries of the read that the Store answered.
        answers: usize,
        /// The tries of the read that failed or received no answer.
        faults: usize,
        violations: Vec<String>,
    }

    /// Returns up to 40 Records that arrive over time.
    fn entries(rng: &mut StdRng) -> Vec<Entry> {
        let mut at = Duration::ZERO;
        (0..rng.random_range(0..40u16))
            .map(|index| {
                at += Duration::from_millis(rng.random_range(0..30));
                let offset = (index * 2 + 1).to_be_bytes().to_vec();
                let record = StreamRecord {
                    offset,
                    body: Some(Payload {
                        data: vec![0; rng.random_range(0..100)],
                        ..Default::default()
                    }),
                    producer: Some(client()),
                };
                Entry { at, record }
            })
            .collect()
    }

    // A Store may return before its requested wait. Core asks again from the same offset, so
    // Workflow code doesn't schedule another read while the wait is still open. A read ends with
    // the first page with Records, with an empty page once its wait is over, or with a refusal of
    // the Store. A try in an outage makes the read retry.
    #[tokio::test(start_paused = true)]
    async fn a_read_gives_one_answer_of_the_store_at_once_or_none_once_its_wait_is_over() {
        let (mut ends, mut faults, mut early, mut loops, mut again) = ([0; 2], 0, 0, 0, 0);
        let mut outage_reads = 0;
        for seed in 0..100 {
            let mut rng = StdRng::seed_from_u64(seed);
            let entries = entries(&mut rng);
            let after_offset = match rng.random_range(0..=entries.len()) {
                0 => vec![],
                at => entries[at - 1].record.offset.clone(),
            };
            let wait = match rng.random_range(0..4) {
                0 => Duration::ZERO,
                // Longer than the time in which all Records arrive.
                1 => Duration::from_secs(2),
                _ => Duration::from_millis(rng.random_range(1..300)),
            };
            let settings = StreamSettings {
                try_deadline: Duration::from_millis(20),
                ..Default::default()
            };
            let fails = rng.random_bool(0.3);
            let reading = Arc::new(Mutex::new(Reading::default()));
            let checked = reading.clone();
            let fault = move |rng: &mut StdRng, request: &ReadRecordsRequest| {
                let mut reading = checked.lock();
                // The Store waits at most the time that the read has left.
                let left = reading.wait_until.map_or(Duration::MAX, |until| {
                    until.saturating_duration_since(Instant::now())
                });
                let wait = request
                    .wait
                    .map_or(Duration::ZERO, |wait| wait.try_into().unwrap());
                let rules = [
                    request.max_records == reading.max_records,
                    request.after_offset == reading.after_offset,
                    wait <= left,
                ];
                if let Some(rule) = rules.iter().position(|kept| !kept) {
                    let violation = format!("seed {seed}: rule {rule} of a request");
                    reading.violations.push(violation);
                }
                let fault = match rng.random_range(0..100) {
                    0..=7 if fails => Some(Fault::Fails(StreamError::store_unavailable("Down"))),
                    8..=9 if fails => Some(Fault::Silent),
                    10 if fails => {
                        let gone = ReadError::operation(ReadReason::NotFound, "Gone");
                        Some(Fault::Fails(gone))
                    }
                    _ => None,
                };
                reading.answers += usize::from(fault.is_none());
                reading.faults += usize::from(fault.is_some());
                fault
            };
            let ignores_wait = rng.random_bool(0.3);
            let store = Arc::new(ModelStore::new(Model {
                ignores_wait,
                ..Model::new(seed, entries, fault)
            }));
            let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
            let slots = Semaphore::new(1);
            let (mut cursor, mut received) = (after_offset.clone(), vec![]);
            for read in 1.. {
                let max_records = rng.random_range(1..=10);
                let max_bytes = rng.random_range(1..2000);
                let started = Instant::now();
                {
                    let mut reading = reading.lock();
                    reading.after_offset.clone_from(&cursor);
                    reading.max_records = max_records;
                    reading.wait_until = started.checked_add(wait);
                    reading.answers = 0;
                }
                let request = ReadRecordsRequest {
                    stream_id: "s".to_string(),
                    after_offset: cursor.clone(),
                    max_records,
                    max_bytes,
                    wait: None,
                };
                let read_time = Duration::from_secs(3600);
                let mode = Bound::Page { wait, read_time };
                let mut outages = 0;
                let call = read_call(&runtime, request, mode, settings, &slots, || outages += 1);
                let ReadOutcome::Answered(answer) = call.await else {
                    panic!("seed {seed}: A read with a wait in the read time has an answer");
                };
                assert!(outages <= 1, "seed {seed}");
                outage_reads += outages;
                let answers = reading.lock().answers;
                let (ReadResult::Page { .. } | ReadResult::Empty) = answer.result else {
                    // A read ends with a failure only if its Store refuses a try.
                    assert!(fails, "seed {seed}: {:?}", answer.result);
                    ends[0] += 1;
                    break;
                };
                // The page is the last answer of the Store. Only a read with a wait asks the Store
                // again, and it waits at least `MIN_ASK_AGAIN` between two calls.
                assert!(answers == 1 || !wait.is_zero(), "seed {seed}");
                let spaced = MIN_ASK_AGAIN * u32::try_from(answers - 1).unwrap();
                assert!(started.elapsed() >= spaced, "seed {seed}");
                again += usize::from(answers > 1);
                let records = answer.records;
                let bytes = record_bytes(&records);
                assert!(
                    records.len() <= usize::try_from(max_records).unwrap(),
                    "seed {seed}"
                );
                let max_bytes = usize::try_from(max_bytes).unwrap();
                assert!(bytes <= max_bytes || records.len() == 1, "seed {seed}");
                if let Some(last) = records.last() {
                    cursor.clone_from(&last.offset);
                }
                let came = !records.is_empty();
                received.extend(records);
                let all = store.records_after(&after_offset);
                assert!(all.starts_with(&received), "seed {seed}");
                // A page with no Record arrives only when the wait is over, also if the Store
                // answered earlier.
                if !came {
                    assert!(started.elapsed() >= wait, "seed {seed}");
                    if !ignores_wait {
                        let came = store.records_came_after(&after_offset);
                        assert_eq!(received, came, "seed {seed}");
                    }
                    ends[1] += 1;
                    break;
                }
                loops += usize::from(read > 1);
            }
            let violations = [
                reading.lock().violations.clone(),
                store.model.lock().violations.clone(),
            ];
            assert_eq!(violations.concat(), Vec::<String>::new(), "seed {seed}");
            early += store.model.lock().answered_early;
            faults += reading.lock().faults;
        }
        // The scripts cover each way that a read ends. They also cover a fault, a Store that
        // answers before the wait is over, a Stream that needs several reads, and a read that
        // asks the Store again.
        let reached = [faults, outage_reads, early, loops, again];
        assert!(
            ends.iter().chain(&reached).all(|count| *count > 0),
            "{ends:?} {reached:?}"
        );
    }

    /// A Stream on the empty-named Store.
    fn on_store(id: &str) -> StreamRef {
        StreamRef {
            id: id.to_string(),
            store: String::new(),
        }
    }

    /// A watch of the given `(stream id, after offset)` parked reads, on the empty-named Store.
    fn watch_request(reads: &[(&str, &[u8])]) -> WatchRequest {
        WatchRequest {
            workflow_id: "w".to_string(),
            run_id: "r".to_string(),
            request_id: "r/wake/3".to_string(),
            reads: reads
                .iter()
                .map(|(id, offset)| (on_store(id), offset.to_vec()))
                .collect(),
        }
    }

    /// A manager over `store`, with `client` for the wake Signal and `watches` watch slots. The
    /// watch tests don't read the local inputs, so the receiver is dropped.
    fn watch_manager(
        store: Arc<MemoryStore>,
        client: impl WorkerClient + 'static,
        watches: usize,
    ) -> StreamManager {
        let runtime = Arc::new(StreamRuntime::new(store, StoreLimits::default()));
        let settings = StreamSettings::builder()
            .retry_initial_interval(Duration::from_millis(100))
            .retry_max_interval(Duration::from_millis(100))
            .max_concurrent_watches(watches)
            .build();
        let runtimes = StreamRuntimes::new([(String::new(), runtime)])
            .unwrap()
            .with_settings(settings)
            .unwrap();
        let (local_tx, _) = mpsc::unbounded_channel();
        StreamManager::new(runtimes, Arc::new(client), local_tx)
    }

    /// The channel that a test mock sends each wake Signal on, as `(run id, name, request id)`.
    type Signals = mpsc::UnboundedReceiver<(String, String, String)>;

    /// Awaits the next wake Signal, or fails after a bounded wait so a stuck test doesn't hang.
    async fn woke(signals: &mut Signals) -> (String, String, String) {
        tokio::time::timeout(Duration::from_secs(60), signals.recv())
            .await
            .expect("A wake Signal arrives")
            .expect("The Signal channel stays open")
    }

    /// Appends one Record to Stream `id` with request id `id-seq`, and waits for it to land.
    async fn append_record(manager: &StreamManager, store: &MemoryStore, id: &str, seq: u64) {
        let before = store.records(id).len();
        let appender = manager.open(id, &on_store(id));
        appender.append(request(id), format!("{id}-{seq}")).unwrap();
        appender.flush(seq, None);
        store.wait_until(|s| s.records(id).len() > before).await;
    }

    // A Record on a parked read wakes the run with one Signal, named for the wake, and the request
    // id of the parking.
    #[tokio::test(start_paused = true)]
    async fn a_record_wakes_the_run_with_the_parking_request_id() {
        let store = store(&["a"]).await;
        let (tx, mut signals) = mpsc::unbounded_channel();
        let mut client = mock_worker_client();
        client
            .expect_signal_workflow_execution()
            .times(1)
            .returning(move |_wf, run, name, request_id| {
                let _ = tx.send((run, name, request_id));
                Ok(Default::default())
            });
        let manager = watch_manager(store.clone(), client, 100);
        let _watch = manager.watch(watch_request(&[("a", &[])]));
        append_record(&manager, &store, "a", 1).await;
        let (run, name, request_id) = woke(&mut signals).await;
        assert_eq!(run, "r");
        assert_eq!(name, STREAM_WAKE_SIGNAL_NAME);
        assert_eq!(request_id, "r/wake/3");
    }

    // More than one Record wakes the run the same one time, not once per Record.
    #[tokio::test(start_paused = true)]
    async fn the_run_wakes_once_however_many_records_arrive() {
        let store = store(&["a"]).await;
        let (tx, mut signals) = mpsc::unbounded_channel();
        let mut client = mock_worker_client();
        client
            .expect_signal_workflow_execution()
            .times(1)
            .returning(move |_wf, run, name, request_id| {
                let _ = tx.send((run, name, request_id));
                Ok(Default::default())
            });
        let manager = watch_manager(store.clone(), client, 100);
        let _watch = manager.watch(watch_request(&[("a", &[])]));
        append_record(&manager, &store, "a", 1).await;
        append_record(&manager, &store, "a", 2).await;
        assert_eq!(woke(&mut signals).await.0, "r");
    }

    // A watch dropped before a Record sends no Signal.
    #[tokio::test(start_paused = true)]
    async fn a_watch_dropped_before_a_record_sends_no_signal() {
        let store = store(&["a"]).await;
        let mut client = mock_worker_client();
        client.expect_signal_workflow_execution().times(0);
        let manager = watch_manager(store.clone(), client, 100);
        let watch = manager.watch(watch_request(&[("a", &[])]));
        // Let the watcher start its waiting read, then stop it before any Record.
        tokio::task::yield_now().await;
        drop(watch);
        tokio::task::yield_now().await;
        append_record(&manager, &store, "a", 1).await;
        tokio::task::yield_now().await;
    }

    // A read in an outage backs off and reads again, so a Record after it still wakes the run.
    #[tokio::test(start_paused = true)]
    async fn an_outage_then_a_record_wakes_the_run() {
        let store = store(&["a"]).await;
        store.fail_reads(AnyError::store_unavailable("down"), 1);
        let (tx, mut signals) = mpsc::unbounded_channel();
        let mut client = mock_worker_client();
        client
            .expect_signal_workflow_execution()
            .times(1)
            .returning(move |_wf, run, name, request_id| {
                let _ = tx.send((run, name, request_id));
                Ok(Default::default())
            });
        let manager = watch_manager(store.clone(), client, 100);
        let _watch = manager.watch(watch_request(&[("a", &[])]));
        append_record(&manager, &store, "a", 1).await;
        let (run, name, request_id) = woke(&mut signals).await;
        assert_eq!(run, "r");
        assert_eq!(name, STREAM_WAKE_SIGNAL_NAME);
        assert_eq!(request_id, "r/wake/3");
    }

    // With more parked reads than watch slots, a Record on any of them still wakes the run, and an
    // append runs on its own request pool meanwhile.
    #[tokio::test(start_paused = true)]
    async fn a_record_over_the_watch_slots_still_wakes_the_run() {
        let store = store(&["a", "b"]).await;
        let (tx, mut signals) = mpsc::unbounded_channel();
        let mut client = mock_worker_client();
        client
            .expect_signal_workflow_execution()
            .times(1)
            .returning(move |_wf, run, name, request_id| {
                let _ = tx.send((run, name, request_id));
                Ok(Default::default())
            });
        let manager = watch_manager(store.clone(), client, 1);
        let _watch = manager.watch(watch_request(&[("a", &[]), ("b", &[])]));
        append_record(&manager, &store, "b", 1).await;
        assert_eq!(woke(&mut signals).await.0, "r");
        assert_eq!(store.records("b").len(), 1);
    }

    // A retryable Signal error is sent again with the same request id, which the server dedupes.
    #[tokio::test(start_paused = true)]
    async fn a_retryable_signal_is_sent_again_with_the_same_request_id() {
        let store = store(&["a"]).await;
        let (tx, mut signals) = mpsc::unbounded_channel();
        let calls = Arc::new(Mutex::new(0usize));
        let mut client = mock_worker_client();
        client
            .expect_signal_workflow_execution()
            .times(2)
            .returning(move |_wf, run, name, request_id| {
                let mut calls = calls.lock();
                let first = *calls == 0;
                *calls += 1;
                let _ = tx.send((run, name, request_id));
                if first {
                    Err(tonic::Status::unavailable("down"))
                } else {
                    Ok(Default::default())
                }
            });
        let manager = watch_manager(store.clone(), client, 100);
        let _watch = manager.watch(watch_request(&[("a", &[])]));
        append_record(&manager, &store, "a", 1).await;
        assert_eq!(woke(&mut signals).await.2, "r/wake/3");
        assert_eq!(woke(&mut signals).await.2, "r/wake/3");
    }

    // A closed run returns `NotFound`, which stops the wake Signal after one call.
    #[tokio::test(start_paused = true)]
    async fn a_closed_run_stops_the_wake_signal() {
        let store = store(&["a"]).await;
        let (tx, mut signals) = mpsc::unbounded_channel();
        let mut client = mock_worker_client();
        client
            .expect_signal_workflow_execution()
            .times(1)
            .returning(move |_wf, run, name, request_id| {
                let _ = tx.send((run, name, request_id));
                Err(tonic::Status::not_found("gone"))
            });
        let manager = watch_manager(store.clone(), client, 100);
        let _watch = manager.watch(watch_request(&[("a", &[])]));
        append_record(&manager, &store, "a", 1).await;
        assert_eq!(woke(&mut signals).await.0, "r");
    }
}
