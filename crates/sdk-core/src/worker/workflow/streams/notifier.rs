//! Wakes the parked runs of a Task Queue.
//!
//! A run parks when Workflow code waits for a Record of a quiet Stream. Core then completes the
//! Workflow Task and leaves a watch in the Store. Nothing in Temporal knows about the next Record,
//! so a notifier asks the Store for the due watches and wakes their runs.
//!
//! There's one notifier for each Task Queue and Store. The rest of Core uses it only through the
//! [`Notifier`] trait. [`ActivityNotifier`] runs it in a Temporal Activity, so the server chooses
//! one Worker for it, and another one when that Worker is gone.
//!
//! # Example
//!
//! 1. A run reads Stream `orders` up to offset 5 and parks. Its watch has the offset 5, the id of
//!    the run and the id of the notifier.
//! 2. A client appends the Record with offset 6.
//! 3. The `poll_watches` call of the notifier returns the watch.
//! 4. The notifier sends an Update with the name [`WAKE_UPDATE`] to the run. The Update starts a
//!    Workflow Task, and Core reads Stream `orders` in it.
//! 5. Core rejects the Update when it completes the Workflow Task. A rejected Update leaves no
//!    event in History, so a wake that finds no Record adds none.
//! 6. The next `poll_watches` call has the watch in `done`, and the Store removes it.

use crate::worker::{
    PollerBehavior, TaskPollers, Worker, WorkerConfig, WorkerVersioningStrategy,
    client::WorkerClient,
};
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use prost_types::Duration as ProtoDuration;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
    time::Duration,
};
use temporalio_client::grpc::WorkflowService;
use temporalio_common::{
    protos::{
        coresdk::{
            ActivityHeartbeat, ActivityTaskCompletion, activity_result::ActivityExecutionResult,
            activity_task::activity_task,
        },
        temporal::api::{
            common::v1::{ActivityType, RetryPolicy, WorkflowExecution},
            enums::v1::{ActivityIdConflictPolicy, UpdateWorkflowExecutionLifecycleStage as Stage},
            failure::v1::Failure,
            taskqueue::v1::TaskQueue,
            update::v1::{Input, Meta, Request, WaitPolicy},
            workflowservice::v1::{
                DescribeActivityExecutionRequest, StartActivityExecutionRequest,
                UpdateWorkflowExecutionRequest,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_streams::{
    AnyError, AnyReason, StreamError, StreamRuntime, WatchError,
    proto::{DueWatch, PollWatchesRequest},
};
use tokio::{
    sync::{Notify, OnceCell},
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tonic::{Code, IntoRequest, Status};
use tracing::{debug, warn};
use uuid::Uuid;

/// The name of the Update that wakes a run. Core rejects it, and lang never sees it.
pub(crate) const WAKE_UPDATE: &str = "__temporal_stream_wake";

/// The type of the notifier's Activity.
const ACTIVITY_TYPE: &str = "temporal-sys/stream-notifier";

/// How long the server waits for a heartbeat before it starts the Activity on another Worker. A
/// killed Worker delays the wakes by this time.
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
/// The Activity runs for as long as a Worker has the Store. The server needs a limit, so this one
/// is 10 years.
const ACTIVITY_TIMEOUT: Duration = Duration::from_secs(10 * 365 * 24 * 60 * 60);
/// How often a Worker starts the Activity again, in case it ended.
const RESTART_INTERVAL: Duration = Duration::from_secs(60);

/// How long a `poll_watches` call waits for a due watch.
const POLL_WAIT: Duration = Duration::from_secs(8);
/// How long the notifier waits for the response to a `poll_watches` call.
const POLL_TIMEOUT: Duration = Duration::from_secs(18);
/// The pause between two `poll_watches` calls. The next call can then return several watches that
/// became due during the pause.
const POLL_PAUSE: Duration = Duration::from_millis(50);
/// The longest pause after failed `poll_watches` calls.
const MAX_POLL_PAUSE: Duration = Duration::from_secs(10);
/// How long the notifier goes on without a successful `poll_watches` call. After that, another
/// Worker can try.
const MAX_STORE_OUTAGE: Duration = Duration::from_secs(60);
/// How long a Store waits before it returns a watch again that isn't in `done`.
const REDELIVER_AFTER: Duration = Duration::from_secs(10);

/// Maximum number of wakes at the same time.
const MAX_WAKES: usize = 100;
/// How long the server has for the response to a wake Update. The server responds after at most 20
/// seconds, even if no Worker handled the Update.
const WAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// Wakes the parked runs of one Task Queue that wait on one Store.
pub(crate) trait Notifier: Send + Sync {
    /// Runs in each Worker with the Store, until the Worker shuts down.
    fn serve(self: Arc<Self>) -> BoxFuture<'static, ()>;

    /// Starts the notifier if it doesn't run yet, and returns its id. Each watch needs the id, so
    /// no run of the Worker reads a Stream before this succeeded once.
    ///
    /// The error is `Unsupported` if the Store has no watches, or if only a change of the server or
    /// of its rights can help. It's `StoreUnavailable` if a later call can succeed.
    fn start(&self) -> BoxFuture<'_, Result<String, AnyError>>;
}

/// Returns the id of the watches of a run.
pub(super) fn watch_id(run_id: &str, workflow_id: &str) -> String {
    // The run id comes first, because a Workflow id can have a slash.
    format!("{run_id}/{workflow_id}")
}

/// A notifier in a standalone Activity with a fixed id.
///
/// Each Worker with the Store polls the Activity's Task Queue with an internal Worker, so lang has
/// no part in it. If the Worker that runs the Activity shuts down, crashes, or can't reach the
/// Store any more, the server gives the next attempt to another Worker.
pub(crate) struct ActivityNotifier {
    /// The client of the internal Worker.
    client: Arc<dyn WorkerClient>,
    namespace: String,
    task_queue: String,
    store: String,
    runtime: Arc<StreamRuntime>,
    shutdown: CancellationToken,
    id: OnceCell<String>,
    /// Tells [`Notifier::serve`] that this Worker started the Activity.
    started: Notify,
}

impl ActivityNotifier {
    pub(super) fn new(
        client: Arc<dyn WorkerClient>,
        namespace: String,
        task_queue: String,
        (store, runtime): (String, Arc<StreamRuntime>),
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            client,
            namespace,
            task_queue,
            store,
            runtime,
            shutdown,
            id: OnceCell::new(),
            started: Notify::new(),
        }
    }

    /// Returns the id of the notifier. It's a hash, so it has a fixed length and no character that
    /// a Store has to escape.
    async fn id(&self) -> Result<&str, Status> {
        let hash = async || {
            let workers = self.client.workers();
            let namespace = workers.namespace_description_source(&self.namespace);
            let namespace = namespace
                .resolve(|| self.client.describe_namespace())
                .await?;
            // Two servers can share a Store, and both can have a Namespace `default`. So the id has
            // the id of the Namespace.
            let info = namespace.namespace_info.as_ref();
            let namespace = info.map_or(&self.namespace, |info| &info.id);
            let mut hash = Sha256::new();
            for part in [&namespace[..], &self.task_queue, &self.store] {
                // Without the lengths, the parts `ab` and `c` give the same hash as `a` and `bc`.
                hash.update((part.len() as u64).to_be_bytes());
                hash.update(part);
            }
            let hash = hash.finalize();
            Ok(hash.iter().map(|byte| format!("{byte:02x}")).collect())
        };
        self.id.get_or_try_init(hash).await.map(|id| &id[..])
    }

    /// Returns the id of the Activity, which is also the name of its Task Queue.
    async fn activity_id(&self) -> Result<String, Status> {
        Ok(format!("{ACTIVITY_TYPE}/{}", self.id().await?))
    }

    async fn start_activity(&self) -> Result<String, Status> {
        let activity_id = self.activity_id().await?;
        let request = StartActivityExecutionRequest {
            namespace: self.namespace.clone(),
            identity: self.client.identity(),
            request_id: Uuid::new_v4().to_string(),
            activity_id: activity_id.clone(),
            activity_type: Some(ActivityType {
                name: ACTIVITY_TYPE.to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: activity_id,
                ..Default::default()
            }),
            start_to_close_timeout: proto(ACTIVITY_TIMEOUT),
            heartbeat_timeout: proto(HEARTBEAT_TIMEOUT),
            retry_policy: Some(RetryPolicy {
                initial_interval: proto(Duration::from_secs(1)),
                backoff_coefficient: 1.0,
                ..Default::default()
            }),
            id_conflict_policy: ActivityIdConflictPolicy::UseExisting.into(),
            ..Default::default()
        };
        let mut connection = self.connection()?;
        connection
            .start_activity_execution(request.into_request())
            .await?;
        self.started.notify_one();
        Ok(self.id().await?.to_string())
    }

    fn connection(&self) -> Result<impl WorkflowService + use<>, Status> {
        let connection = self.client.connection();
        connection.ok_or_else(|| Status::unimplemented("The Worker's client has no connection"))
    }

    /// Starts the Activity once a minute, because it can end. For example, an operator can
    /// terminate it.
    ///
    /// A Worker that parked no run also does this if the server knows the Activity. Otherwise the
    /// runs that parked before a deploy could stay parked. An application that only appends has no
    /// such Activity, and this doesn't start one.
    async fn keep_started(&self) {
        let known = async {
            loop {
                let described = async {
                    let request = DescribeActivityExecutionRequest {
                        namespace: self.namespace.clone(),
                        activity_id: self.activity_id().await?,
                        ..Default::default()
                    };
                    let mut connection = self.connection()?;
                    connection
                        .describe_activity_execution(request.into_request())
                        .await
                };
                match described.await {
                    Ok(_) => return,
                    Err(status) if status.code() == Code::NotFound || stays(&status) => {
                        std::future::pending::<()>().await
                    }
                    Err(_) => tokio::time::sleep(RESTART_INTERVAL).await,
                }
            }
        };
        tokio::select! {
            () = known => {}
            () = self.started.notified() => tokio::time::sleep(RESTART_INTERVAL).await,
        }
        loop {
            if let Err(error) = self.start_activity().await {
                debug!(%error, store = %self.store, "Can't start the Stream notifier again");
            }
            tokio::time::sleep(RESTART_INTERVAL).await;
        }
    }

    /// Runs the attempts of the Activity that this Worker gets, one at a time.
    async fn run_attempts(self: &Arc<Self>) {
        loop {
            let worker = tokio::select! {
                worker = self.next_worker() => worker,
                () = self.shutdown.cancelled() => None,
            };
            let Some(worker) = worker else {
                return;
            };
            let worker = Arc::new(worker);
            // The attempt ends either for a shutdown or for a Store outage. In both cases, the next
            // attempt has to run on another Worker.
            let stop = CancellationToken::new();
            let shut_down = async {
                tokio::select! {
                    () = self.shutdown.cancelled() => stop.cancel(),
                    () = stop.cancelled() => {}
                }
                worker.initiate_shutdown();
            };
            tokio::join!(shut_down, self.poll_activity(&worker, &stop));
            worker.shutdown().await;
        }
    }

    /// Returns the internal Worker that polls the Activity's Task Queue, once the Store responds. A
    /// Worker that can't reach the Store must not take the Activity from another one.
    ///
    /// Returns `None` if no run can park on this Store, because it has no watches.
    async fn next_worker(&self) -> Option<Worker> {
        loop {
            match tokio::time::timeout(POLL_TIMEOUT, check_watches(&self.runtime)).await {
                Ok(Ok(())) => {
                    if let Ok(task_queue) = self.activity_id().await {
                        return self.activity_worker(task_queue);
                    }
                }
                Ok(Err(error)) if error.reason == AnyReason::Unsupported => return None,
                _ => {}
            }
            tokio::time::sleep(MAX_POLL_PAUSE).await;
        }
    }

    fn activity_worker(&self, task_queue: String) -> Option<Worker> {
        let config = WorkerConfig::builder()
            .namespace(self.namespace.clone())
            .task_queue(task_queue)
            .task_types(WorkerTaskTypes::activity_only())
            .max_outstanding_activities(1_usize)
            .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(1_usize))
            .versioning_strategy(WorkerVersioningStrategy::None {
                build_id: "1.0".to_owned(),
            })
            .build()
            .expect("The options of the notifier's Worker are valid");
        let (client, pollers) = (self.client.clone(), TaskPollers::Real);
        Worker::new_with_pollers(config, None, client, pollers, None, None, true)
            .inspect_err(|error| warn!(%error, "Can't create the Worker of the Stream notifier"))
            .ok()
    }

    /// Runs the Activity tasks of `worker` until it has shut down. An attempt that can't go on
    /// cancels `stop`.
    async fn poll_activity(self: &Arc<Self>, worker: &Arc<Worker>, stop: &CancellationToken) {
        let mut attempts = JoinSet::new();
        // The token that stops the current attempt.
        let mut attempt = CancellationToken::new();
        while let Ok(task) = worker.poll_activity_task().await {
            match task.variant {
                // Anybody can start an Activity on this Task Queue, and no Worker has another type.
                Some(activity_task::Variant::Start(start))
                    if start.activity_type != ACTIVITY_TYPE =>
                {
                    let message =
                        format!("The Task Queue is reserved for the Activity type {ACTIVITY_TYPE}");
                    let failure = Failure::application_failure(message, true);
                    let completion = ActivityTaskCompletion {
                        task_token: task.task_token,
                        result: Some(ActivityExecutionResult::fail(failure)),
                    };
                    complete(worker, completion).await;
                }
                Some(activity_task::Variant::Start(_)) => {
                    attempt = CancellationToken::new();
                    let (notifier, worker) = (self.clone(), worker.clone());
                    let (attempt, stop) = (attempt.clone(), stop.clone());
                    attempts.spawn(async move {
                        let token = task.task_token;
                        let result = notifier.attempt(&worker, &token, &attempt, &stop).await;
                        let completion = ActivityTaskCompletion {
                            task_token: token,
                            result: Some(result),
                        };
                        complete(&worker, completion).await;
                    });
                }
                // Another attempt runs, or somebody cancelled the Activity.
                Some(activity_task::Variant::Cancel(_)) => attempt.cancel(),
                None => {}
            }
        }
        attempts.join_all().await;
    }

    /// Wakes runs until the attempt can't go on, and returns its result.
    async fn attempt(
        &self,
        worker: &Worker,
        task_token: &[u8],
        cancelled: &CancellationToken,
        stop: &CancellationToken,
    ) -> ActivityExecutionResult {
        // The Worker throttles these heartbeats, so the server receives fewer.
        let mut heartbeats = tokio::time::interval(HEARTBEAT_TIMEOUT / 10);
        let heartbeats = async {
            loop {
                heartbeats.tick().await;
                worker.record_activity_heartbeat(ActivityHeartbeat {
                    task_token: task_token.to_vec(),
                    details: vec![],
                });
            }
        };
        let ended = tokio::select! {
            () = heartbeats => unreachable!(),
            () = cancelled.cancelled() => return ActivityExecutionResult::cancel_from_details(None),
            () = stop.cancelled() => "The Worker shuts down".to_string(),
            error = self.wake_runs() => {
                warn!(%error, store = %self.store, "The Stream notifier moves to another Worker");
                stop.cancel();
                error.to_string()
            }
        };
        // The internal Worker must not poll any more when the server creates the next attempt.
        worker.initiate_shutdown();
        ActivityExecutionResult::fail(Failure::application_failure(ended, false))
    }

    /// Asks the Store for due watches and wakes their runs, until no `poll_watches` call has
    /// succeeded for `MAX_STORE_OUTAGE`. Returns the last error.
    async fn wake_runs(&self) -> WatchError {
        let notifier = match self.id().await {
            Ok(id) => id.to_string(),
            Err(status) => return StreamError::store_unavailable(status.to_string()),
        };
        let mut wakes = Wakes::default();
        let mut done: Vec<DueWatch> = vec![];
        let mut last_success = Instant::now();
        let mut pause = POLL_PAUSE;
        loop {
            done.extend(wakes.take_finished(self));
            let request = PollWatchesRequest {
                notifier: notifier.clone(),
                done: done.clone(),
                max_watches: (MAX_WAKES - wakes.runs.len()) as i32,
                wait: proto(POLL_WAIT),
                redeliver_after: proto(REDELIVER_AFTER),
            };
            let polled = tokio::time::timeout(POLL_TIMEOUT, self.runtime.poll_watches(&request));
            let polled = polled.await.unwrap_or_else(|_| {
                Err(StreamError::store_unavailable(
                    "The Store didn't respond to a poll_watches call",
                ))
            });
            match polled {
                Ok(due) => {
                    done.clear();
                    last_success = Instant::now();
                    pause = POLL_PAUSE;
                    for watch in due.watches {
                        wakes.add(self, watch);
                    }
                }
                Err(error) if last_success.elapsed() >= MAX_STORE_OUTAGE => return error,
                Err(error) => {
                    debug!(%error, store = %self.store, "The Store refused a poll_watches call");
                    pause = (pause * 2).min(MAX_POLL_PAUSE);
                }
            }
            tokio::time::sleep(pause).await;
        }
    }

    /// Returns a future that wakes the run with this watch `id`. Its result is false if the server
    /// can't start a Workflow Task for the run now.
    fn wake(&self, id: &str) -> impl Future<Output = bool> + Send + use<> {
        let connection = self.connection();
        let (namespace, identity) = (self.namespace.clone(), self.client.identity());
        let id = id.to_string();
        async move {
            let (Ok(mut connection), Some((run_id, workflow_id))) =
                (connection, id.split_once('/'))
            else {
                warn!(%id, "A Stream watch has no run that the notifier can wake");
                return true;
            };
            // A repeat with the same Update id doesn't start another Workflow Task.
            let update_id = Uuid::new_v4().to_string();
            loop {
                let mut request = UpdateWorkflowExecutionRequest {
                    namespace: namespace.clone(),
                    workflow_execution: Some(WorkflowExecution {
                        workflow_id: workflow_id.to_string(),
                        run_id: run_id.to_string(),
                    }),
                    wait_policy: Some(WaitPolicy {
                        lifecycle_stage: Stage::Accepted.into(),
                    }),
                    request: Some(Request {
                        meta: Some(Meta {
                            update_id: update_id.clone(),
                            identity: identity.clone(),
                        }),
                        input: Some(Input {
                            name: WAKE_UPDATE.to_string(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .into_request();
                request.set_timeout(WAKE_TIMEOUT);
                match connection.update_workflow_execution(request).await {
                    Ok(response) => {
                        if response.get_ref().stage() >= Stage::Accepted {
                            return true;
                        }
                    }
                    // The run ended.
                    Err(status) if status.code() == Code::NotFound => return true,
                    Err(status) if status.code() == Code::DeadlineExceeded => {}
                    Err(status) => {
                        debug!(%status, %run_id, "Can't wake a run for a Stream now");
                        return false;
                    }
                }
            }
        }
    }
}

impl Notifier for ActivityNotifier {
    fn serve(self: Arc<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            tokio::select! {
                () = self.keep_started() => {}
                () = self.run_attempts() => {}
            }
        })
    }

    fn start(&self) -> BoxFuture<'_, Result<String, AnyError>> {
        Box::pin(async {
            check_watches(&self.runtime).await?;
            self.start_activity().await.map_err(|status| {
                let message = format!("Core can't start the notifier of the Store: {status}");
                if stays(&status) {
                    StreamError::new(AnyReason::Unsupported, message)
                } else {
                    StreamError::store_unavailable(message)
                }
            })
        })
    }
}

async fn complete(worker: &Worker, completion: ActivityTaskCompletion) {
    if let Err(error) = worker.complete_activity_task(completion).await {
        warn!(%error, "Can't complete an Activity of the Stream notifier");
    }
}

/// Fails if the Store has no `poll_watches`, or doesn't respond.
async fn check_watches(runtime: &StreamRuntime) -> Result<(), WatchError> {
    // A call that wants no watch returns immediately.
    let nothing = PollWatchesRequest {
        notifier: "check".to_string(),
        ..Default::default()
    };
    runtime.poll_watches(&nothing).await.map(drop)
}

/// Returns true if a repeat of the call fails in the same way, until somebody changes the server.
fn stays(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unimplemented | Code::PermissionDenied | Code::InvalidArgument
    )
}

fn proto(duration: Duration) -> Option<ProtoDuration> {
    duration.try_into().ok()
}

/// The wakes that wait for the response of the server.
#[derive(Default)]
struct Wakes {
    /// Maps the `id` of the watches of each run to its wake.
    runs: HashMap<String, Wake>,
    /// Returns the `id`, and false if the wake failed.
    calls: JoinSet<(String, bool)>,
}

struct Wake {
    /// The watches that were due before the call.
    watches: Vec<DueWatch>,
    /// The watches that became due during the call. The run could have parked before that, so they
    /// need another wake.
    later: Vec<DueWatch>,
}

impl Wakes {
    /// Wakes the run of `watch`. A run gets one wake at a time.
    fn add(&mut self, notifier: &ActivityNotifier, watch: DueWatch) {
        match self.runs.entry(watch.id.clone()) {
            Entry::Vacant(run) => {
                let (id, woken) = (watch.id.clone(), notifier.wake(&watch.id));
                self.calls.spawn(async move { (id, woken.await) });
                run.insert(Wake {
                    watches: vec![watch],
                    later: vec![],
                });
            }
            Entry::Occupied(mut run) => {
                let wake = run.get_mut();
                // The Store returns a watch again if its wake takes long.
                if !wake.watches.contains(&watch) && !wake.later.contains(&watch) {
                    wake.later.push(watch);
                }
            }
        }
    }

    /// Returns the watches of the wakes that ended, except for those that failed. The Store returns
    /// the watches of a failed wake again.
    fn take_finished(&mut self, notifier: &ActivityNotifier) -> Vec<DueWatch> {
        let mut done = vec![];
        while let Some(finished) = self.calls.try_join_next() {
            let Ok((id, woken)) = finished else {
                continue;
            };
            let Some(wake) = self.runs.remove(&id) else {
                continue;
            };
            if woken {
                done.extend(wake.watches);
                for watch in wake.later {
                    self.add(notifier, watch);
                }
            }
        }
        done
    }
}

/// The notifiers of a Worker, one for each Store.
#[derive(Default)]
pub(super) struct Notifiers {
    notifiers: HashMap<String, (Arc<dyn Notifier>, OnceCell<String>)>,
    /// The tasks that run [`Notifier::serve`].
    tasks: Mutex<JoinSet<()>>,
}

impl Notifiers {
    /// Runs each notifier until the Worker shuts down.
    pub(super) fn serve(notifiers: impl IntoIterator<Item = (String, Arc<dyn Notifier>)>) -> Self {
        let mut tasks = JoinSet::new();
        let notifiers = notifiers.into_iter().map(|(store, notifier)| {
            tasks.spawn(notifier.clone().serve());
            (store, (notifier, OnceCell::new()))
        });
        Self {
            notifiers: notifiers.collect(),
            tasks: Mutex::new(tasks),
        }
    }

    /// Returns the id of the notifier of `store`, after it started.
    pub(super) async fn started(&self, store: &str) -> Result<String, AnyError> {
        let Some((notifier, id)) = self.notifiers.get(store) else {
            return Err(StreamError::new(
                AnyReason::Unsupported,
                "This Worker can't wake a run for a Stream",
            ));
        };
        id.get_or_try_init(|| notifier.start()).await.cloned()
    }

    /// Waits until each [`Notifier::serve`] has returned.
    pub(super) async fn join(&self) {
        let tasks = std::mem::take(&mut *self.tasks.lock());
        tasks.join_all().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{test_help::stream_store::MemoryStore, worker::client::mocks::mock_worker_client};
    use temporalio_streams::record::StoreLimits;

    // If a Worker can't reach the Store any more, it gives the notifier up after a minute. Without
    // that, it would keep the Activity with its heartbeats, and no run of the Task Queue would
    // wake.
    //
    // An integration test would have to wait for the minute.
    #[tokio::test(start_paused = true)]
    async fn the_notifier_gives_up_after_a_minute_without_the_store() {
        let store = MemoryStore::with_streams(&[]).await;
        store.have_no_watches();
        let mut client = mock_worker_client();
        client
            .expect_describe_namespace()
            .returning(|| Ok(Default::default()));
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        let notifier = ActivityNotifier::new(
            Arc::new(client),
            "default".to_string(),
            "orders".to_string(),
            ("redis".to_string(), Arc::new(runtime)),
            CancellationToken::new(),
        );
        let start = Instant::now();
        notifier.wake_runs().await;
        let (minute, ran) = (Duration::from_secs(60), start.elapsed());
        assert!(ran >= minute && ran <= minute + MAX_POLL_PAUSE, "{ran:?}");
        // The pauses grow, so a Store that comes back gets no burst of calls.
        assert!(store.polls().len() < 20, "{} calls", store.polls().len());
    }
}
