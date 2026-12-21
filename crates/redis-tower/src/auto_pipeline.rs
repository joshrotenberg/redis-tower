//! Auto-pipelining middleware for transparent batching of concurrent requests.
//!
//! When multiple tasks issue commands concurrently, instead of sending them
//! one at a time, [`AutoPipelineService`] collects them into a batch and
//! sends them as a single Redis pipeline. Each caller gets back their
//! individual response.
//!
//! # Example
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{AutoPipelineConfig, AutoPipelineService, CommandAdapter, RedisConnection};
//! use redis_tower::commands::*;
//! use tower::Service;
//!
//! let conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let pipeline = AutoPipelineService::new(conn, AutoPipelineConfig::default());
//! let shutdown = pipeline.shutdown_handle();
//! let mut svc = CommandAdapter::new(pipeline);
//! let value: Option<bytes::Bytes> = svc.call(Get::new("key")).await?;
//! # let _ = value;
//! drop(svc);
//! shutdown.shutdown().await;
//! # Ok(())
//! # }
//! ```

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use redis_tower_core::{Frame, ReceivedPushFrame, RedisConnection, RedisError};
use tokio::sync::{Mutex as AsyncMutex, Notify, futures::OwnedNotified, mpsc, oneshot, watch};
use tokio_util::sync::PollSender;
use tower_service::Service;
use tracing::warn;

use crate::maintenance::{
    MaintenanceControl, MaintenanceListenerHandle, MaintenanceState, ParsedMaintenanceNotification,
    next_listener_id, parse_maintenance_push, register_connection,
};
use crate::metrics_layer::MetricsRecorder;
use crate::reconnect::{
    ConnectionDisconnectReason, ConnectionEvent, ConnectionEventBus, ConnectionFactory,
    ReconnectConfig, connect_with_timeout,
};
use crate::shared_connection::{
    SessionCheck, session_check, session_left_open, validate_shared_batch, validate_shared_request,
};

/// Configuration for the auto-pipelining service.
#[derive(Clone)]
pub struct AutoPipelineConfig {
    /// Maximum commands to batch before sending. Default: 100.
    pub max_batch_size: usize,
    /// Time to wait for more commands after draining the immediate queue.
    ///
    /// Default: 0 (no wait -- flushes immediately, only batches requests
    /// that arrive concurrently). Set to 1-2ms for write-heavy workloads
    /// where batching reduces round-trips.
    pub batch_window: Duration,
    /// Capacity of the internal command queue (number of pending requests
    /// that can be buffered).
    ///
    /// When the queue is full, the default behavior is back-pressure: a new
    /// request awaits a free slot (its `poll_ready` returns `Pending`). Set
    /// [`shed_load_on_full`](Self::shed_load_on_full) to fail fast with
    /// `RedisError::QueueFull` instead.
    ///
    /// Default: 1024.
    pub queue_capacity: usize,
    /// Fail fast instead of applying back-pressure when the queue is full.
    ///
    /// When `false` (default), a caller awaits a free slot before its request
    /// is accepted -- real back-pressure that paces producers to the worker's
    /// drain rate. When `true`, a full queue makes the call return
    /// `RedisError::QueueFull` immediately (load shedding), which suits callers
    /// that prefer to reject rather than wait.
    ///
    /// Default: `false`.
    pub shed_load_on_full: bool,
    /// Maximum time to wait for a batch's responses before treating the
    /// connection as failed.
    ///
    /// `None` (default) means no response deadline: a hung or black-holed node
    /// can stall this worker's whole queue until OS TCP keepalive eventually
    /// fires (minutes). Set a value so a stuck node is detected promptly -- the
    /// in-flight batch fails with [`RedisError::CommandTimeout`] and the worker
    /// discards the connection (factory-backed clients then reconnect with
    /// backoff, so a new connection serves subsequent requests).
    ///
    /// The deadline covers a whole pipelined batch's round-trip, so size it
    /// above your slowest legitimate command (a long `BLPOP`/`WAIT`/`DEBUG
    /// SLEEP` will trip it).
    ///
    /// Default: `None`.
    pub response_timeout: Option<Duration>,
    /// Optional metrics recorder for worker-level observability.
    ///
    /// When set, the background worker calls
    /// [`MetricsRecorder::pipeline_flushed`] after each batch flush, reporting
    /// how many frames went out together. This is the one signal only the
    /// worker can see -- a histogram of it shows whether auto-pipelining is
    /// actually batching (`> 1`) or every caller flushes alone (`== 1`).
    ///
    /// For per-command latency/error metrics and tracing spans, wrap the
    /// client in [`MetricsLayer`](crate::MetricsLayer) /
    /// [`TracingLayer`](crate::TracingLayer) via
    /// [`MultiplexedClient::from_layered`](crate::MultiplexedClient::from_layered) --
    /// those compose at the `Service<Frame>` layer where per-command timing is
    /// available.
    ///
    /// Default: `None`.
    pub metrics_recorder: Option<Arc<dyn MetricsRecorder>>,
    /// Treat a `READONLY` reply as a signal that the connection points at a
    /// replica and the worker should reconnect via its factory.
    ///
    /// Off by default. A factory-backed Sentinel client enables this: when a
    /// master is demoted to a replica (`REPLICAOF`) with TCP intact, writes
    /// come back `READONLY` rather than as a connection error, so without this
    /// the worker would keep serving the demoted node forever. With it on, the
    /// caller still receives the `READONLY` error for the current command and
    /// the worker reconnects (re-querying Sentinel) so the next batch lands on
    /// the new master. Standalone and cluster clients leave this off.
    ///
    /// Default: `false`.
    pub reconnect_on_readonly: bool,
}

impl std::fmt::Debug for AutoPipelineConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AutoPipelineConfig")
            .field("max_batch_size", &self.max_batch_size)
            .field("batch_window", &self.batch_window)
            .field("queue_capacity", &self.queue_capacity)
            .field("shed_load_on_full", &self.shed_load_on_full)
            .field("response_timeout", &self.response_timeout)
            .field(
                "metrics_recorder",
                &self.metrics_recorder.as_ref().map(|_| "<recorder>"),
            )
            .field("reconnect_on_readonly", &self.reconnect_on_readonly)
            .finish()
    }
}

impl Default for AutoPipelineConfig {
    fn default() -> Self {
        Self {
            max_batch_size: 100,
            batch_window: Duration::ZERO,
            queue_capacity: 1024,
            shed_load_on_full: false,
            response_timeout: None,
            metrics_recorder: None,
            reconnect_on_readonly: false,
        }
    }
}

/// Reconnect policy for a factory-backed [`AutoPipelineService`].
///
/// Applies only when the service is constructed via
/// [`AutoPipelineService::with_factory`] or
/// [`AutoPipelineService::with_lazy_factory`]. The plain
/// [`AutoPipelineService::new`] path owns a single pre-built connection and
/// does not reconnect.
#[derive(Debug, Clone, Default)]
pub struct AutoPipelineReconnectConfig {
    /// Backoff parameters for reconnection attempts.
    ///
    /// Its [`ReconnectConfig::connect_timeout`] also bounds the initial
    /// factory call made by eager and lazy `with_factory` constructors.
    pub reconnect: ReconnectConfig,
}

impl AutoPipelineReconnectConfig {
    /// Create a new reconnect config with the given backoff parameters.
    pub fn new(reconnect: ReconnectConfig) -> Self {
        Self { reconnect }
    }
}

/// Source of the connection owned by the background worker.
enum ConnSource {
    /// Fixed pre-built connection: no reconnect on failure.
    Fixed,
    /// Factory-backed connection: rebuild on failure using the factory.
    Factory {
        factory: Arc<dyn ConnectionFactory>,
        reconnect: ReconnectConfig,
    },
}

struct MaintenanceWorker {
    state: MaintenanceState,
    control_rx: mpsc::UnboundedReceiver<MaintenanceControl>,
    push_rx: tokio::sync::broadcast::Receiver<ReceivedPushFrame>,
}

/// Why the pipeline worker discarded its current connection.
///
/// The owned Redis error is kept until event publication so formatting it is
/// skipped entirely when lifecycle events have no subscribers.
enum PipelineFailure {
    Connection(RedisError),
    CommandTimeout,
    ReadOnly,
    /// The transport is intact but its session state is unusable for other
    /// callers, for example a refused `DISCARD` left it inside `MULTI`.
    SessionState(RedisError),
}

impl PipelineFailure {
    fn event_reason(&self) -> ConnectionDisconnectReason {
        match self {
            Self::Connection(error) | Self::SessionState(error) => {
                ConnectionDisconnectReason::ConnectionError {
                    error: Arc::from(error.to_string()),
                }
            }
            Self::CommandTimeout => ConnectionDisconnectReason::CommandTimeout,
            Self::ReadOnly => ConnectionDisconnectReason::ReadOnly,
        }
    }
}

/// A request sent through the channel to the background worker.
///
/// Most callers send a `Single` frame. Callers that need multiple frames to
/// land on the wire contiguously (without other tasks' commands interleaving)
/// -- for example ASKING followed by a migrated command during a cluster
/// resharding -- send a `Multi` request instead. The worker guarantees that
/// all frames inside one `Multi` are flushed back-to-back in the same
/// `execute_pipeline` call.
enum WorkerRequest {
    Single {
        frame: Frame,
        response_tx: oneshot::Sender<Result<Frame, RedisError>>,
    },
    Multi {
        frames: Vec<Frame>,
        response_tx: oneshot::Sender<Result<Vec<Frame>, RedisError>>,
    },
}

impl WorkerRequest {
    fn frame_count(&self) -> usize {
        match self {
            WorkerRequest::Single { .. } => 1,
            WorkerRequest::Multi { frames, .. } => frames.len(),
        }
    }

    fn fail(self, err: RedisError) {
        match self {
            WorkerRequest::Single { response_tx, .. } => {
                let _ = response_tx.send(Err(err));
            }
            WorkerRequest::Multi { response_tx, .. } => {
                let _ = response_tx.send(Err(err));
            }
        }
    }

    /// Return whether the caller has dropped its response future.
    ///
    /// The worker checks this immediately before flattening a batch for the
    /// wire. Requests cancelled while waiting in `batch_window` must not be
    /// executed after their caller deadline has already expired.
    fn response_is_closed(&self) -> bool {
        match self {
            WorkerRequest::Single { response_tx, .. } => response_tx.is_closed(),
            WorkerRequest::Multi { response_tx, .. } => response_tx.is_closed(),
        }
    }
}

/// A `Service<Frame>` that transparently batches concurrent requests into
/// Redis pipelines for better throughput.
///
/// Uses a channel-based approach similar to Tower's `Buffer`:
///
/// 1. `call()` sends the request `Frame` plus a oneshot sender through a channel
/// 2. A background task collects requests for up to `batch_window` duration
///    or `max_batch_size` requests
/// 3. The background task sends all collected frames via `execute_pipeline`
/// 4. Each response is routed back via the corresponding oneshot sender
///
/// # Shared-connection safety
///
/// Every clone shares one socket and replies are paired with requests by
/// position, so commands that break that pairing or the shared session are
/// rejected with a [`RedisError::Redis`] message before anything is written:
/// `SUBSCRIBE`/`PSUBSCRIBE`/`SSUBSCRIBE` and their `UNSUBSCRIBE` forms (use
/// [`PubSubConnection`](crate::PubSubConnection)), `MONITOR` (use
/// [`MonitorStream`](crate::MonitorStream)), `SYNC`/`PSYNC`, `RESET`, `HELLO`,
/// `QUIT`, `CLIENT REPLY`, the blocking list/sorted-set pops and moves,
/// `XREAD`/`XREADGROUP` with `BLOCK`, `WAIT`/`WAITAOF`, and
/// `MULTI`/`EXEC`/`DISCARD`/`WATCH`
/// sent on their own (use [`Transaction`](crate::Transaction)). A
/// [`call_pipeline`](Self::call_pipeline) batch may contain a complete
/// `WATCH`/`MULTI`/`EXEC` sequence, but blocking commands are rejected even
/// inside `MULTI` because the server could refuse `MULTI`. Requests that leave
/// `MULTI` or `WATCH` open are rejected; actual control replies are checked
/// before the socket is reused. `AUTH` is allowed for credential rotation.
/// Run anything else that needs exclusive connection state on a dedicated
/// [`RedisConnection`].
///
/// Compose with [`CommandAdapter`](crate::CommandAdapter) for typed commands:
///
/// ```no_run
/// # use redis_tower::{AutoPipelineConfig, AutoPipelineService, CommandAdapter, RedisConnection};
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// # let conn = RedisConnection::connect("127.0.0.1:6379").await?;
/// # let config = AutoPipelineConfig::default();
/// let pipeline = AutoPipelineService::new(conn, config);
/// let shutdown = pipeline.shutdown_handle();
/// let svc = CommandAdapter::new(pipeline);
/// # let _ = svc;
/// # shutdown.shutdown().await;
/// # Ok(())
/// # }
/// ```
pub struct AutoPipelineService {
    tx: mpsc::Sender<WorkerRequest>,
    /// Reservation-based view of the same channel, used for the back-pressure
    /// path: `poll_ready` reserves a slot via [`PollSender::poll_reserve`] and
    /// `call` fills it with [`PollSender::send_item`].
    poll_tx: PollSender<WorkerRequest>,
    /// When `true`, `call` uses `try_send` and a full queue yields `QueueFull`
    /// instead of awaiting capacity. Mirrors
    /// [`AutoPipelineConfig::shed_load_on_full`].
    shed_load: bool,
    /// Counts only public service handles. Dropping the final lease wakes and
    /// cancels a worker that may be inside reconnect backoff or a factory call.
    lease: WorkerLease,
    /// Per-clone notification future used to wake a pending `poll_ready` when
    /// controlled shutdown begins, even while the worker is draining an
    /// in-flight command and cannot close the request receiver yet.
    shutdown_notified: Pin<Box<OwnedNotified>>,
    /// Shared connection-health view. The sender is owned only by the worker,
    /// so this channel closes when that worker terminates even if service
    /// clones remain alive.
    connection_health: watch::Receiver<bool>,
    worker: Arc<WorkerHandle>,
}

/// An owned controller for an [`AutoPipelineService`] background worker.
///
/// Obtain this handle with [`AutoPipelineService::shutdown_handle`] before the
/// service is cloned, layered, or stored behind a trait object. Calling
/// [`shutdown`](Self::shutdown) stops admission across every service clone,
/// drains requests already accepted by a connected worker, cancels reconnect
/// or deferred-connect work, and joins the worker. Calls through surviving
/// service clones then fail with [`RedisError::ConnectionClosed`].
///
/// The handle is cloneable and shutdown is idempotent. Concurrent callers all
/// wait for the same worker. Dropping a handle without calling `shutdown` does
/// not stop the service.
///
/// Draining waits for replies to requests already written. If every caller of
/// the in-flight batch has gone away (for example, its deadline expired), the
/// worker stops waiting for that batch and discards the connection instead.
/// A reply that never arrives for a caller that is still waiting can only be
/// bounded by [`AutoPipelineConfig::response_timeout`] or by
/// [`shutdown_timeout`](Self::shutdown_timeout) / [`abort`](Self::abort).
#[derive(Clone)]
#[must_use = "retain the handle and call shutdown() during orderly application shutdown"]
pub struct AutoPipelineShutdownHandle {
    control: Arc<WorkerControl>,
    worker: Arc<WorkerHandle>,
}

impl std::fmt::Debug for AutoPipelineShutdownHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AutoPipelineShutdownHandle")
            .field("shutdown_requested", &self.is_shutdown_requested())
            .field("worker_finished", &self.worker.is_finished())
            .finish()
    }
}

impl AutoPipelineShutdownHandle {
    /// Stop admission, finish or fail accepted work, and join the worker.
    ///
    /// A connected worker drains its accepted queue before exiting. If no
    /// usable connection exists, queued requests fail with
    /// [`RedisError::ConnectionClosed`] rather than being replayed during
    /// shutdown. Repeated and concurrent calls are safe and wait for the same
    /// terminal worker state.
    pub async fn shutdown(&self) {
        self.control.request_shutdown();
        self.worker.join().await;
    }

    /// Shut down like [`shutdown`](Self::shutdown), but stop waiting for the
    /// drain after `grace` and [`abort`](Self::abort) the worker instead.
    ///
    /// This is the bounded form for embedding hosts that must finish teardown
    /// even when a server stops answering, in particular when
    /// [`AutoPipelineConfig::response_timeout`] is `None`. Returns
    /// [`ShutdownOutcome::Drained`] when the worker finished within `grace`,
    /// otherwise [`ShutdownOutcome::Aborted`] once the aborted worker has been
    /// joined.
    pub async fn shutdown_timeout(&self, grace: Duration) -> ShutdownOutcome {
        self.control.request_shutdown();
        if tokio::time::timeout(grace, self.worker.join())
            .await
            .is_ok()
        {
            return ShutdownOutcome::Drained;
        }
        self.abort().await;
        ShutdownOutcome::Aborted
    }

    /// Stop admission and cancel the worker without draining, then join it.
    ///
    /// Every request still queued or awaiting a reply fails with
    /// [`RedisError::ConnectionClosed`], and the connection is closed. Redis
    /// may already have executed commands that were written, so treat those
    /// outcomes as unknown. Lifecycle events still end with the terminal
    /// [`ConnectionDisconnectReason::Shutdown`]. Safe to call repeatedly and
    /// concurrently with [`shutdown`](Self::shutdown).
    pub async fn abort(&self) {
        self.control.request_shutdown();
        self.worker.abort();
        self.worker.join().await;
    }

    /// Return whether controlled shutdown has begun.
    pub fn is_shutdown_requested(&self) -> bool {
        self.control.is_shutdown_requested()
    }

    /// Return whether the background worker has finished.
    pub fn is_finished(&self) -> bool {
        self.worker.is_finished()
    }
}

/// How a bounded shutdown ended.
///
/// Returned by [`AutoPipelineShutdownHandle::shutdown_timeout`] and by the
/// cluster client's shutdown handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum ShutdownOutcome {
    /// Accepted work drained and the worker exited within the grace period.
    Drained,
    /// The grace period expired; outstanding work was failed with
    /// [`RedisError::ConnectionClosed`] and the worker was cancelled.
    Aborted,
}

struct WorkerControl {
    state: Mutex<WorkerControlState>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_notify: Arc<Notify>,
    event_bus: Option<ConnectionEventBus>,
    /// `true` while the worker has no request in hand: before it first runs
    /// and whenever it is parked waiting for the next one. Lets the
    /// unfinished-worker drop warning stay quiet for an idle teardown, where
    /// nothing can be lost. A request sent just before the final drop may not
    /// have been picked up yet; the worker still drains it after shutdown.
    idle: std::sync::atomic::AtomicBool,
}

struct WorkerControlState {
    handles: usize,
    worker_running: bool,
    shutdown_requested: bool,
    shutdown_published: bool,
}

impl WorkerControl {
    fn new(shutdown_tx: watch::Sender<bool>, event_bus: Option<ConnectionEventBus>) -> Self {
        Self {
            state: Mutex::new(WorkerControlState {
                handles: 1,
                worker_running: true,
                shutdown_requested: false,
                shutdown_published: false,
            }),
            shutdown_tx,
            shutdown_notify: Arc::new(Notify::new()),
            event_bus,
            // Nothing can be queued before the service is returned.
            idle: std::sync::atomic::AtomicBool::new(true),
        }
    }

    fn set_idle(&self, idle: bool) {
        self.idle.store(idle, std::sync::atomic::Ordering::Release);
    }

    fn is_idle(&self) -> bool {
        self.idle.load(std::sync::atomic::Ordering::Acquire)
    }

    fn add_handle(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.handles = state
            .handles
            .checked_add(1)
            .expect("AutoPipelineService handle count overflowed");
    }

    fn release_handle(&self) {
        let should_signal = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.handles = state
                .handles
                .checked_sub(1)
                .expect("AutoPipelineService handle count underflowed");
            let should_signal = state.handles == 0 && !state.shutdown_requested;
            if state.handles == 0 {
                state.shutdown_requested = true;
                if !state.worker_running {
                    self.publish_shutdown_locked(&mut state);
                }
            }
            should_signal
        };
        if should_signal {
            self.shutdown_tx.send_replace(true);
            self.shutdown_notify.notify_waiters();
        }
    }

    fn request_shutdown(&self) {
        let should_signal = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let should_signal = !state.shutdown_requested;
            state.shutdown_requested = true;
            if !state.worker_running {
                self.publish_shutdown_locked(&mut state);
            }
            should_signal
        };
        if should_signal {
            self.shutdown_tx.send_replace(true);
            self.shutdown_notify.notify_waiters();
        }
    }

    fn shutdown_notified(&self) -> OwnedNotified {
        Arc::clone(&self.shutdown_notify).notified_owned()
    }

    fn is_shutdown_requested(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .shutdown_requested
    }

    fn handle_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .handles
    }

    fn worker_finished(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.worker_running = false;
        if state.shutdown_requested {
            self.publish_shutdown_locked(&mut state);
        }
    }

    fn publish_shutdown_locked(&self, state: &mut WorkerControlState) {
        if state.shutdown_published {
            return;
        }
        state.shutdown_published = true;
        if let Some(events) = &self.event_bus {
            events.publish(ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::Shutdown,
            });
        }
    }

    /// Run `f` while holding the same lock used by final-handle release.
    /// This linearizes lifecycle events before shutdown or suppresses them
    /// after shutdown, so `Shutdown` remains the terminal event.
    fn with_active_handle<R>(&self, f: impl FnOnce() -> R) -> Option<R> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.handles == 0 || state.shutdown_requested {
            None
        } else {
            Some(f())
        }
    }

    /// Linearize request admission against explicit or final-handle shutdown.
    fn with_admission<R>(&self, f: impl FnOnce() -> R) -> Option<R> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.shutdown_requested {
            None
        } else {
            Some(f())
        }
    }
}

struct WorkerRunGuard {
    control: Arc<WorkerControl>,
}

impl Drop for WorkerRunGuard {
    fn drop(&mut self) {
        self.control.worker_finished();
    }
}

struct WorkerLifecycle {
    control: Arc<WorkerControl>,
    shutdown: watch::Receiver<bool>,
    connection_health: ConnectionHealthPublisher,
    _run_guard: WorkerRunGuard,
}

/// Worker-owned publisher for the current data-connection health.
///
/// Dropping the worker always leaves observers with a final `false` snapshot
/// before closing the watch channel.
struct ConnectionHealthPublisher {
    tx: watch::Sender<bool>,
}

impl ConnectionHealthPublisher {
    fn new(tx: watch::Sender<bool>) -> Self {
        Self { tx }
    }

    fn set(&self, healthy: bool) {
        self.tx.send_if_modified(|current| {
            let changed = *current != healthy;
            *current = healthy;
            changed
        });
    }
}

impl Drop for ConnectionHealthPublisher {
    fn drop(&mut self) {
        self.set(false);
    }
}

struct WorkerLease {
    control: Arc<WorkerControl>,
}

impl Clone for WorkerLease {
    fn clone(&self) -> Self {
        self.control.add_handle();
        Self {
            control: Arc::clone(&self.control),
        }
    }
}

impl Drop for WorkerLease {
    fn drop(&mut self) {
        self.control.release_handle();
    }
}

/// Wrapper around the background task's [`JoinHandle`](tokio::task::JoinHandle)
/// that emits a warning when dropped while the worker still has work.
///
/// Stores the join handle behind an async mutex so consuming service shutdown
/// and independently owned [`AutoPipelineShutdownHandle`] clones can perform
/// one cancellation-safe, idempotent join. The separate abort handle lets a
/// bounded shutdown cancel the task while another caller holds that mutex.
struct WorkerHandle {
    handle: AsyncMutex<Option<tokio::task::JoinHandle<()>>>,
    abort: tokio::task::AbortHandle,
    control: Arc<WorkerControl>,
}

impl WorkerHandle {
    fn new(handle: tokio::task::JoinHandle<()>, control: Arc<WorkerControl>) -> Self {
        Self {
            abort: handle.abort_handle(),
            handle: AsyncMutex::new(Some(handle)),
            control,
        }
    }

    /// Cancel the worker task at its next await point. Dropping its future
    /// drops every pending responder, which callers observe as
    /// [`RedisError::ConnectionClosed`].
    fn abort(&self) {
        self.abort.abort();
    }

    /// Returns `true` if the background task has already finished.
    fn is_finished(&self) -> bool {
        self.handle
            .try_lock()
            .map(|handle| handle.as_ref().is_none_or(|handle| handle.is_finished()))
            .unwrap_or(false)
    }

    /// Cancellation-safe, idempotent join shared by every lifecycle handle.
    async fn join(&self) {
        let mut handle = self.handle.lock().await;
        if let Some(handle) = handle.as_mut() {
            let _ = handle.await;
        }
        handle.take();
    }
}

impl Drop for WorkerHandle {
    fn drop(&mut self) {
        // The last service lease has already signalled shutdown by the time
        // the last Arc<WorkerHandle> goes away, so the detached worker drains
        // on its own. Only warn when it still has work that nothing awaits; an
        // idle worker merely has not observed the shutdown signal yet.
        let unfinished = self
            .handle
            .try_lock()
            .map(|handle| handle.as_ref().is_some_and(|handle| !handle.is_finished()))
            .unwrap_or(false);
        if unfinished && !self.control.is_idle() {
            warn!(
                "AutoPipelineService dropped while requests were still queued or in flight; \
                 the worker finishes them in the background, but nothing awaits it. \
                 Call shutdown() or AutoPipelineShutdownHandle::shutdown() to wait for them"
            );
        }
    }
}

impl AutoPipelineService {
    /// Create a new auto-pipelining service wrapping the given connection.
    ///
    /// The connection is moved into a background task that exclusively owns it.
    /// All requests are sent through a channel and batched automatically.
    ///
    /// The service does **not** reconnect if the connection fails -- every
    /// subsequent request returns [`RedisError::ConnectionClosed`]. Wrap this
    /// in a reconnect layer, or use [`Self::with_factory`] to build a
    /// service that rebuilds its own connection on failure.
    pub fn new(conn: RedisConnection, config: AutoPipelineConfig) -> Self {
        Self::from_parts(Some(conn), config, ConnSource::Fixed, None, None)
    }

    /// Create a non-reconnecting auto-pipeline service with lifecycle events.
    ///
    /// The bus receives [`ConnectionEvent::Connected`] immediately and one
    /// [`ConnectionEvent::Disconnected`] transition if the fixed connection
    /// later fails. This constructor does not add reconnection behavior; use
    /// [`Self::with_factory_and_events`] for that.
    pub fn new_with_events(
        conn: RedisConnection,
        config: AutoPipelineConfig,
        events: ConnectionEventBus,
    ) -> Self {
        Self::from_parts(Some(conn), config, ConnSource::Fixed, Some(events), None)
    }

    /// Create a new auto-pipelining service that rebuilds its connection on
    /// failure using the provided [`ConnectionFactory`].
    ///
    /// On pipeline execution failure, in-flight requests receive
    /// [`RedisError::ConnectionClosed`], then the worker reconnects via the
    /// factory with exponential backoff governed by `reconnect`. Subsequent
    /// requests are served by the new connection.
    ///
    /// Requests queued when the connection is lost wait for the first
    /// reconnect attempt. If that attempt fails, they fail with
    /// [`RedisError::ConnectionClosed`], and so does every request submitted
    /// while the worker keeps retrying, rather than waiting for an outage
    /// that may never end: the default [`ReconnectConfig`] retries forever.
    /// The worker keeps reconnecting in the background, so callers (or a
    /// [`RetryClient`](crate::RetryClient) for idempotent commands) can try
    /// again. Set [`ReconnectConfig::connect_timeout`] so that first attempt
    /// is bounded against a black-holed endpoint, and
    /// [`AutoPipelineConfig::response_timeout`] so a server that stops
    /// answering is detected at all.
    ///
    /// The factory is also the right place to replay session setup
    /// (AUTH, SELECT, HELLO, READONLY) on every reconnect -- see
    /// [`UrlConnectionFactory`](crate::reconnect::UrlConnectionFactory)
    /// for a ready-made AUTH+SELECT factory.
    pub async fn with_factory(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
    ) -> Result<Self, RedisError> {
        let start = Self::prepare_with_factory(factory, config, reconnect, None).await?;
        Ok(start())
    }

    /// Create a factory-backed auto-pipeline service with lifecycle events.
    ///
    /// Subscribe before calling this constructor to observe the initial
    /// connect result. Disconnect and reconnect transitions are published by
    /// the existing pipeline worker; event delivery does not spawn a separate
    /// task and never blocks that worker.
    pub async fn with_factory_and_events(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
        events: ConnectionEventBus,
    ) -> Result<Self, RedisError> {
        let start = Self::prepare_with_factory(factory, config, reconnect, Some(events)).await?;
        Ok(start())
    }

    /// Create an explicitly maintenance-aware factory-backed service.
    ///
    /// The initial connection is verified as RESP3 and successfully registers
    /// `CLIENT MAINT_NOTIFICATIONS` before this constructor returns. Retain the
    /// returned handle to keep handling enabled.
    pub async fn with_factory_and_maintenance(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
    ) -> Result<(Self, MaintenanceListenerHandle), RedisError> {
        Self::with_factory_and_maintenance_inner(factory, config, reconnect, None).await
    }

    /// Create an explicitly maintenance-aware service with lifecycle events.
    pub async fn with_factory_and_maintenance_and_events(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
        events: ConnectionEventBus,
    ) -> Result<(Self, MaintenanceListenerHandle), RedisError> {
        Self::with_factory_and_maintenance_inner(factory, config, reconnect, Some(events)).await
    }

    async fn with_factory_and_maintenance_inner(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
        event_bus: Option<ConnectionEventBus>,
    ) -> Result<(Self, MaintenanceListenerHandle), RedisError> {
        let factory: Arc<dyn ConnectionFactory> = Arc::new(factory);
        let (conn, push_rx) =
            match connect_and_prepare(factory.as_ref(), reconnect.reconnect.connect_timeout, true)
                .await
            {
                Ok((conn, Some(push_rx))) => (conn, push_rx),
                Ok((_conn, None)) => {
                    unreachable!("maintenance setup always returns a push receiver")
                }
                Err(error) => {
                    if let Some(events) = &event_bus {
                        events.publish_with(|| ConnectionEvent::ConnectFailed {
                            error: Arc::from(error.to_string()),
                        });
                    }
                    return Err(error);
                }
            };
        let listener_id = next_listener_id();
        let (control_tx, control_rx) = mpsc::unbounded_channel();
        let source = ConnSource::Factory {
            factory,
            reconnect: reconnect.reconnect,
        };
        let maintenance = MaintenanceWorker {
            state: MaintenanceState::new(listener_id),
            control_rx,
            push_rx,
        };
        let service = Self::from_parts(Some(conn), config, source, event_bus, Some(maintenance));
        let handle = MaintenanceListenerHandle::new(control_tx, listener_id);
        Ok((service, handle))
    }

    /// Connect without spawning. The cluster client can start and register
    /// the worker under one lock, without holding it across network I/O.
    #[doc(hidden)]
    pub async fn prepare_with_factory(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
        event_bus: Option<ConnectionEventBus>,
    ) -> Result<impl FnOnce() -> Self, RedisError> {
        let factory: Arc<dyn ConnectionFactory> = Arc::new(factory);
        let conn = match connect_with_timeout(factory.as_ref(), reconnect.reconnect.connect_timeout)
            .await
        {
            Ok(conn) => conn,
            Err(error) => {
                if let Some(events) = &event_bus {
                    events.publish_with(|| ConnectionEvent::ConnectFailed {
                        error: Arc::from(error.to_string()),
                    });
                }
                return Err(error);
            }
        };
        let source = ConnSource::Factory {
            factory,
            reconnect: reconnect.reconnect,
        };
        Ok(move || Self::from_parts(Some(conn), config, source, event_bus, None))
    }

    /// Create a factory-backed service without opening a connection yet.
    ///
    /// Construction is synchronous and performs no network I/O. The first
    /// accepted request invokes the factory and waits for that connection
    /// attempt before it is sent. If the attempt fails, that request receives
    /// [`RedisError::ConnectionClosed`]; the worker remains alive and the next
    /// request makes a fresh attempt. Once connected, failures use `reconnect`
    /// in exactly the same way as [`Self::with_factory`].
    ///
    /// Connection health starts as `false` and becomes `true` immediately
    /// before the first [`ConnectionEvent::Connected`] event is published.
    /// With an event bus, a failed deferred attempt publishes
    /// [`ConnectionEvent::ConnectFailed`]. No `Connected` event is emitted
    /// merely by constructing the service.
    ///
    /// # Panics
    ///
    /// Panics when called outside an entered Tokio runtime because the
    /// lightweight request worker is spawned during construction.
    pub fn with_lazy_factory(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
    ) -> Self {
        Self::with_lazy_factory_inner(factory, config, reconnect, None)
    }

    /// Create a lazily connected factory-backed service with lifecycle events.
    ///
    /// Subscribe to `events` before this call to observe the first deferred
    /// connection result. Construction itself publishes no connection event.
    ///
    /// # Panics
    ///
    /// Panics when called outside an entered Tokio runtime.
    pub fn with_lazy_factory_and_events(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
        events: ConnectionEventBus,
    ) -> Self {
        Self::with_lazy_factory_inner(factory, config, reconnect, Some(events))
    }

    fn with_lazy_factory_inner(
        factory: impl ConnectionFactory,
        config: AutoPipelineConfig,
        reconnect: AutoPipelineReconnectConfig,
        event_bus: Option<ConnectionEventBus>,
    ) -> Self {
        let source = ConnSource::Factory {
            factory: Arc::new(factory),
            reconnect: reconnect.reconnect,
        };
        Self::from_parts(None, config, source, event_bus, None)
    }

    fn from_parts(
        conn: Option<RedisConnection>,
        config: AutoPipelineConfig,
        source: ConnSource,
        event_bus: Option<ConnectionEventBus>,
        maintenance: Option<MaintenanceWorker>,
    ) -> Self {
        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let poll_tx = PollSender::new(tx.clone());
        let shed_load = config.shed_load_on_full;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let initially_connected = conn.is_some();
        let (connection_health_tx, connection_health) = watch::channel(initially_connected);
        let control = Arc::new(WorkerControl::new(shutdown_tx, event_bus.clone()));
        let lease = WorkerLease {
            control: Arc::clone(&control),
        };
        if initially_connected && let Some(events) = &event_bus {
            events.publish(ConnectionEvent::Connected);
        }
        let lifecycle = WorkerLifecycle {
            control: Arc::clone(&control),
            shutdown: shutdown_rx,
            connection_health: ConnectionHealthPublisher::new(connection_health_tx),
            _run_guard: WorkerRunGuard {
                control: Arc::clone(&control),
            },
        };
        let runtime = tokio::runtime::Handle::try_current()
            .expect("AutoPipelineService must be constructed inside an entered Tokio runtime");
        let handle = runtime.spawn(pipeline_worker(
            rx,
            conn,
            config,
            source,
            event_bus,
            lifecycle,
            maintenance,
        ));
        Self {
            tx,
            poll_tx,
            shed_load,
            lease,
            shutdown_notified: Box::pin(control.shutdown_notified()),
            connection_health,
            worker: Arc::new(WorkerHandle::new(handle, Arc::clone(&control))),
        }
    }

    /// Send multiple frames through the service as a single atomic batch.
    ///
    /// The worker guarantees that all frames in the supplied slice are
    /// flushed back-to-back in one [`RedisConnection::execute_pipeline`]
    /// call, with no interleaving from other concurrent callers. This is
    /// what you want for sequences like `ASKING` + the migrated command
    /// during cluster resharding, where ordering on a single connection
    /// matters.
    ///
    /// Returns one response frame per input frame, in order. If any frame's
    /// response is an error, the overall call still returns the full
    /// response vector -- error inspection is left to the caller.
    pub async fn call_pipeline(&mut self, frames: Vec<Frame>) -> Result<Vec<Frame>, RedisError> {
        if frames.is_empty() {
            return Ok(Vec::new());
        }
        validate_shared_batch(&frames)?;
        let (resp_tx, resp_rx) = oneshot::channel();
        let request = WorkerRequest::Multi {
            frames,
            response_tx: resp_tx,
        };
        if self.shed_load {
            self.lease
                .control
                .with_admission(|| {
                    self.tx.try_send(request).map_err(|e| match e {
                        tokio::sync::mpsc::error::TrySendError::Full(_) => RedisError::QueueFull,
                        tokio::sync::mpsc::error::TrySendError::Closed(_) => {
                            RedisError::ConnectionClosed
                        }
                    })
                })
                .ok_or(RedisError::ConnectionClosed)??;
        } else {
            // Back-pressure: await a free slot rather than failing fast.
            // Create the notification future before checking state so a
            // shutdown racing this admission cannot be missed.
            let shutdown = self.lease.control.shutdown_notified();
            if self.lease.control.is_shutdown_requested() {
                return Err(RedisError::ConnectionClosed);
            }
            let permit = tokio::select! {
                biased;
                () = shutdown => return Err(RedisError::ConnectionClosed),
                permit = self.tx.reserve() => {
                    permit.map_err(|_| RedisError::ConnectionClosed)?
                }
            };
            self.lease
                .control
                .with_admission(|| permit.send(request))
                .ok_or(RedisError::ConnectionClosed)?;
        }
        resp_rx.await.map_err(|_| RedisError::ConnectionClosed)?
    }

    /// Send multiple frames through the queue slot reserved by
    /// [`Service::poll_ready`] as one atomic worker request.
    ///
    /// This is the multi-frame counterpart to [`Service::call`]. It exists for
    /// frame-level middleware that must prepend connection-local setup to one
    /// command without allowing another caller to interleave between them. In
    /// particular, client-side caching in opt-in mode uses it for `CLIENT
    /// CACHING YES` followed by the cacheable read.
    ///
    /// In back-pressure mode the caller must first drive `poll_ready` to
    /// `Ready(Ok(()))`; this method consumes that exact reservation. In
    /// load-shedding mode `poll_ready` does not reserve capacity and this
    /// method follows [`Service::call`] by using `try_send`.
    pub(crate) fn call_reserved_pipeline(
        &mut self,
        frames: Vec<Frame>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Frame>, RedisError>> + Send>> {
        if frames.is_empty() {
            // Release a back-pressure reservation even though there is no
            // worker request to fill it with.
            self.release_reservation();
            return Box::pin(async { Ok(Vec::new()) });
        }
        if let Err(error) = validate_shared_batch(&frames) {
            self.release_reservation();
            return Box::pin(async move { Err(error) });
        }

        let (resp_tx, resp_rx) = oneshot::channel();
        let request = WorkerRequest::Multi {
            frames,
            response_tx: resp_tx,
        };

        let send_result = if self.shed_load {
            self.lease
                .control
                .with_admission(|| {
                    self.tx.try_send(request).map_err(|e| match e {
                        tokio::sync::mpsc::error::TrySendError::Full(_) => RedisError::QueueFull,
                        tokio::sync::mpsc::error::TrySendError::Closed(_) => {
                            RedisError::ConnectionClosed
                        }
                    })
                })
                .unwrap_or(Err(RedisError::ConnectionClosed))
        } else {
            self.lease
                .control
                .with_admission(|| {
                    self.poll_tx
                        .send_item(request)
                        .map_err(|_| RedisError::ConnectionClosed)
                })
                .unwrap_or_else(|| {
                    let _ = self.poll_tx.abort_send();
                    Err(RedisError::ConnectionClosed)
                })
        };

        Box::pin(async move {
            send_result?;
            resp_rx.await.map_err(|_| RedisError::ConnectionClosed)?
        })
    }

    /// Release a queue slot previously reserved by [`Service::poll_ready`]
    /// without submitting a worker request.
    ///
    /// Frame middleware uses this when it satisfies a request locally after
    /// readiness was already established. Client-side cache hits are the
    /// canonical case: they must return the cached response while restoring
    /// the auto-pipeline queue's full capacity.
    pub(crate) fn release_reservation(&mut self) {
        let _ = self.poll_tx.abort_send();
    }

    /// Return an owned controller for this service's shared worker.
    ///
    /// Retain the handle before moving the service into Tower layers, a router,
    /// or a trait object. Unlike [`Self::shutdown`], the handle stops the worker
    /// even while public service clones still exist. Shutdown is idempotent and
    /// all handle clones wait for the same queue drain and worker join.
    pub fn shutdown_handle(&self) -> AutoPipelineShutdownHandle {
        AutoPipelineShutdownHandle {
            control: Arc::clone(&self.lease.control),
            worker: Arc::clone(&self.worker),
        }
    }

    /// Gracefully shut down the pipeline service.
    ///
    /// Drops this instance's sender half. If this is the last live service
    /// clone, it also signals the background worker to close its receiver,
    /// reject any late sends, drain requests that were already accepted, and
    /// exit cleanly. The method waits for that final worker exit.
    ///
    /// If other clones are still alive, returns immediately -- the worker
    /// continues running until the last clone shuts down or is dropped.
    /// When lifecycle events are configured, the service publishes exactly one
    /// [`ConnectionEvent::Disconnected`] with
    /// [`ConnectionDisconnectReason::Shutdown`] after the worker observes that
    /// the final public handle closed. An earlier unexpected `Disconnected`
    /// event does not suppress this distinct terminal transition. `shutdown()`
    /// waits for normal queued work to drain and for this event to be emitted.
    /// If the worker is reconnecting, the final handle cancels its backoff or
    /// in-progress factory call before the worker exits.
    ///
    /// For clean application shutdown, prefer calling `shutdown()` over
    /// simply dropping the service. When the final concrete clone cannot be
    /// recovered, retain [`Self::shutdown_handle`] before distributing clones.
    pub async fn shutdown(self) {
        let control = Arc::clone(&self.lease.control);
        let worker = Arc::clone(&self.worker);
        // Drop both sender handles first: decrements the sender count. When all
        // senders are gone the worker's `recv()` returns `None` and the worker
        // exits after flushing any remaining batch. `poll_tx` holds its own
        // clone of the sender, so it must be dropped too or the worker await
        // below would hang.
        drop(self.tx);
        drop(self.poll_tx);
        // The final public service lease signals the worker independently of
        // the request channel, so reconnect backoff and hanging factories are
        // cancellation-safe too.
        drop(self.lease);
        drop(self.worker);
        // The final public service handle joins the worker even when a
        // shutdown handle is retained elsewhere. Non-final clones preserve
        // the historical behavior and return without stopping shared work.
        if control.handle_count() == 0 {
            worker.join().await;
        }
    }

    /// Returns `true` while the background worker task is still running.
    ///
    /// A factory-backed worker exits only after exhausting its reconnect budget
    /// (or on a clean [`shutdown`](Self::shutdown)); once it has, this service
    /// can no longer serve requests. A cluster client uses this to detect a
    /// per-node worker that gave up on a dead address so it can replace the
    /// service during a topology refresh.
    pub fn is_alive(&self) -> bool {
        !self.worker.is_finished()
    }

    /// Return the worker's current data-connection health snapshot.
    ///
    /// This is public only so sibling workspace clients can fail closed when
    /// connection-local server state is lost. In particular, a cluster cache
    /// supervisor must not serve hits while any tracked node is disconnected.
    #[doc(hidden)]
    pub fn is_connection_healthy(&self) -> bool {
        *self.connection_health.borrow()
    }

    /// Subscribe to data-connection health transitions.
    ///
    /// The initial value is `true` for a service given an established
    /// connection and `false` for a lazily connected service. Failures publish
    /// `false` before request responders or disconnect events are notified;
    /// initial connection and factory-backed reconnection publish `true` only
    /// after a connection is installed. The channel closes when the worker
    /// terminates. This is public only for sibling workspace clients that own
    /// a coordinated lifecycle across multiple data connections.
    #[doc(hidden)]
    pub fn subscribe_connection_health(&self) -> watch::Receiver<bool> {
        self.connection_health.clone()
    }
}

/// Background task that collects requests and executes them as pipelines.
///
/// Batch size is measured in *frames*, not requests, so a single `Multi`
/// request carrying N frames counts as N toward `max_batch_size`. This keeps
/// the effective flush size stable regardless of how many frames individual
/// callers send.
async fn pipeline_worker(
    mut rx: mpsc::Receiver<WorkerRequest>,
    mut conn: Option<RedisConnection>,
    config: AutoPipelineConfig,
    source: ConnSource,
    event_bus: Option<ConnectionEventBus>,
    lifecycle: WorkerLifecycle,
    maintenance: Option<MaintenanceWorker>,
) {
    let WorkerLifecycle {
        control,
        mut shutdown,
        connection_health,
        _run_guard,
    } = lifecycle;
    let mut outage_reported = false;
    let mut shutting_down = false;
    let (mut maintenance_state, mut maintenance_control_rx, mut maintenance_push_rx) =
        match maintenance {
            Some(maintenance) => (
                Some(maintenance.state),
                Some(maintenance.control_rx),
                Some(maintenance.push_rx),
            ),
            None => (None, None, None),
        };
    'worker: loop {
        drain_maintenance_control(
            &mut maintenance_state,
            &mut maintenance_control_rx,
            &mut maintenance_push_rx,
        );
        if maintenance_state
            .as_ref()
            .and_then(|state| state.pending.as_ref())
            .is_some()
        {
            match wait_for_pending_handoff(
                &mut conn,
                &mut maintenance_state,
                &mut maintenance_control_rx,
                &mut maintenance_push_rx,
                event_bus.as_ref(),
                &mut shutdown,
            )
            .await
            {
                PendingHandoffOutcome::Cancelled => continue,
                PendingHandoffOutcome::Shutdown => {
                    shutting_down = true;
                    rx.close();
                    disable_maintenance(
                        &mut maintenance_state,
                        &mut maintenance_control_rx,
                        &mut maintenance_push_rx,
                    );
                    continue;
                }
                PendingHandoffOutcome::ConnectionFailed(error) => {
                    clear_pending_handoff(&mut maintenance_state);
                    connection_health.set(false);
                    let failure = PipelineFailure::Connection(error);
                    publish_worker_outage(
                        event_bus.as_ref(),
                        &mut outage_reported,
                        failure.event_reason(),
                        &control,
                    );
                    let ConnSource::Factory { factory, reconnect } = &source else {
                        fail_queued_requests(&mut rx);
                        return;
                    };
                    let maintenance_enabled = maintenance_state
                        .as_ref()
                        .is_some_and(|state| state.enabled);
                    if !reconnect_worker_connection(
                        conn.as_mut()
                            .expect("maintenance listener requires a connection"),
                        &mut rx,
                        factory.as_ref(),
                        reconnect,
                        event_bus.as_ref(),
                        &mut shutdown,
                        &control,
                        &connection_health,
                        &mut outage_reported,
                        &mut maintenance_push_rx,
                        maintenance_enabled,
                    )
                    .await
                    {
                        return;
                    }
                    continue;
                }
                PendingHandoffOutcome::Ready { sequence } => {
                    if let Some(state) = &mut maintenance_state {
                        state.pending = None;
                    }
                    connection_health.set(false);
                    publish_worker_outage(
                        event_bus.as_ref(),
                        &mut outage_reported,
                        ConnectionDisconnectReason::MaintenanceHandoff { sequence },
                        &control,
                    );
                    let ConnSource::Factory { factory, reconnect } = &source else {
                        fail_queued_requests(&mut rx);
                        return;
                    };
                    let maintenance_enabled = maintenance_state
                        .as_ref()
                        .is_some_and(|state| state.enabled);
                    if !reconnect_worker_connection(
                        conn.as_mut()
                            .expect("maintenance listener requires a connection"),
                        &mut rx,
                        factory.as_ref(),
                        reconnect,
                        event_bus.as_ref(),
                        &mut shutdown,
                        &control,
                        &connection_health,
                        &mut outage_reported,
                        &mut maintenance_push_rx,
                        maintenance_enabled,
                    )
                    .await
                    {
                        return;
                    }
                    continue;
                }
            }
        }

        // Wait for the first request or final-handle shutdown. Closing the
        // receiver rejects any sender retained outside a public service
        // handle while still allowing already-buffered requests to drain.
        let first = if shutting_down {
            // Admission is already disabled under WorkerControl's state lock,
            // so every accepted request is synchronously visible in the
            // receiver buffer. Do not await unused permits held by surviving
            // clones; they were never accepted and cannot be filled now.
            rx.try_recv().ok()
        } else {
            loop {
                control.set_idle(true);
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut shutdown) => {
                        control.set_idle(false);
                        shutting_down = true;
                        rx.close();
                        break rx.try_recv().ok();
                    }
                    control_message = recv_maintenance_control(&mut maintenance_control_rx) => {
                        control.set_idle(false);
                        apply_maintenance_control(
                            control_message,
                            &mut maintenance_state,
                            &mut maintenance_control_rx,
                            &mut maintenance_push_rx,
                        );
                    }
                    push = recv_maintenance_push(&mut maintenance_push_rx) => {
                        control.set_idle(false);
                        if handle_maintenance_push_result(
                            push,
                            &mut maintenance_state,
                            &mut maintenance_push_rx,
                            event_bus.as_ref(),
                        ).is_err() {
                            connection_health.set(false);
                            let failure = PipelineFailure::Connection(
                                maintenance_feed_error(),
                            );
                            publish_worker_outage(
                                event_bus.as_ref(),
                                &mut outage_reported,
                                failure.event_reason(),
                                &control,
                            );
                            let ConnSource::Factory { factory, reconnect } = &source else {
                                fail_queued_requests(&mut rx);
                                return;
                            };
                            let maintenance_enabled = maintenance_state
                                .as_ref()
                                .is_some_and(|state| state.enabled);
                            if !reconnect_worker_connection(
                                conn.as_mut().expect("maintenance feed requires a connection"),
                                &mut rx,
                                factory.as_ref(),
                                reconnect,
                                event_bus.as_ref(),
                                &mut shutdown,
                                &control,
                                &connection_health,
                                &mut outage_reported,
                                &mut maintenance_push_rx,
                                maintenance_enabled,
                            ).await {
                                return;
                            }
                        }
                        if maintenance_state
                            .as_ref()
                            .and_then(|state| state.pending.as_ref())
                            .is_some()
                        {
                            continue 'worker;
                        }
                    }
                    request = rx.recv() => {
                        control.set_idle(false);
                        break request;
                    }
                    idle_result = read_idle_push_if_connected(&mut conn) => match idle_result {
                        Ok(()) => {
                            // A push was routed to its subscriber. Re-enter the
                            // biased select so queued requests retain priority
                            // over further unsolicited traffic.
                        }
                        Err(error) => {
                            control.set_idle(false);
                            clear_pending_handoff(&mut maintenance_state);
                            connection_health.set(false);
                            let failure = PipelineFailure::Connection(error);
                            publish_worker_outage(
                                event_bus.as_ref(),
                                &mut outage_reported,
                                failure.event_reason(),
                                &control,
                            );
                            match &source {
                                ConnSource::Fixed => {
                                    // An idle failure proves this fixed
                                    // transport cannot serve future work.
                                    // Close the queue and reject anything that
                                    // raced with the socket notification.
                                    rx.close();
                                    while let Ok(request) = rx.try_recv() {
                                        request.fail(RedisError::ConnectionClosed);
                                    }
                                    return;
                                }
                                ConnSource::Factory { factory, reconnect } => {
                                    let maintenance_enabled = maintenance_state
                                        .as_ref()
                                        .is_some_and(|state| state.enabled);
                                    if !reconnect_worker_connection(
                                        conn.as_mut().expect("idle failure requires a connection"),
                                        &mut rx,
                                        factory.as_ref(),
                                        reconnect,
                                        event_bus.as_ref(),
                                        &mut shutdown,
                                        &control,
                                        &connection_health,
                                        &mut outage_reported,
                                        &mut maintenance_push_rx,
                                        maintenance_enabled,
                                    )
                                    .await
                                    {
                                        return;
                                    }
                                }
                            }
                        }
                    },
                }
            }
        };
        let first = match first {
            Some(req) => req,
            None => break, // channel closed, all senders dropped
        };

        let mut frame_count = first.frame_count();
        let mut batch: Vec<WorkerRequest> = vec![first];

        // Drain any immediately-available requests without waiting.
        // This handles the high-concurrency case where multiple requests
        // arrive between flushes.
        while frame_count < config.max_batch_size {
            match rx.try_recv() {
                Ok(req) => {
                    frame_count += req.frame_count();
                    batch.push(req);
                }
                Err(_) => break,
            }
        }

        // If we haven't filled the batch and the window is non-zero,
        // wait briefly for more requests to arrive.
        let mut channel_closed = false;
        if frame_count < config.max_batch_size && !config.batch_window.is_zero() {
            let deadline = tokio::time::Instant::now() + config.batch_window;
            loop {
                if frame_count >= config.max_batch_size {
                    break;
                }

                if shutting_down {
                    match rx.try_recv() {
                        Ok(req) => {
                            frame_count += req.frame_count();
                            batch.push(req);
                            continue;
                        }
                        Err(_) => break,
                    }
                }

                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut shutdown) => {
                        shutting_down = true;
                        rx.close();
                    }
                    request = rx.recv() => match request {
                        Some(req) => {
                            frame_count += req.frame_count();
                            batch.push(req);
                        }
                        None => {
                            channel_closed = true;
                            break;
                        }
                    },
                    () = tokio::time::sleep_until(deadline) => break,
                }
            }
        }

        if conn.is_none() {
            let ConnSource::Factory { factory, reconnect } = &source else {
                unreachable!("a fixed worker always starts with a connection");
            };
            let connect = connect_with_timeout(factory.as_ref(), reconnect.connect_timeout);
            tokio::pin!(connect);
            let connect_result = tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown) => {
                    shutting_down = true;
                    rx.close();
                    fail_requests(batch);
                    continue;
                }
                result = &mut connect => result,
            };
            match connect_result {
                Ok(new_conn) => {
                    let connected = control.with_active_handle(|| {
                        connection_health.set(true);
                        if let Some(events) = &event_bus {
                            events.publish(ConnectionEvent::Connected);
                        }
                    });
                    if connected.is_none() {
                        fail_requests(batch);
                        return;
                    }
                    conn = Some(new_conn);
                }
                Err(error) => {
                    control.with_active_handle(|| {
                        if let Some(events) = &event_bus {
                            events.publish_with(|| ConnectionEvent::ConnectFailed {
                                error: Arc::from(error.to_string()),
                            });
                        }
                    });
                    fail_requests(batch);
                    continue;
                }
            }
        }

        let flush_result = flush_batch(
            conn.as_mut().expect("connection established before flush"),
            batch,
            config.response_timeout,
            config.metrics_recorder.as_ref(),
            config.reconnect_on_readonly,
            &connection_health,
            &mut shutdown,
            &rx,
        )
        .await;

        if channel_closed {
            if let Err(failure) = flush_result {
                publish_worker_outage(
                    event_bus.as_ref(),
                    &mut outage_reported,
                    failure.event_reason(),
                    &control,
                );
            }
            return;
        }

        if let Err(failure) = flush_result {
            // A listener disable requested while this batch was in flight
            // wins over pushes decoded by the failed exchange. That prevents
            // an obsolete MOVING from extending shutdown through a
            // maintenance-aware reconnect campaign.
            drain_maintenance_control(
                &mut maintenance_state,
                &mut maintenance_control_rx,
                &mut maintenance_push_rx,
            );
            drain_available_maintenance_pushes(
                &mut maintenance_state,
                &mut maintenance_push_rx,
                event_bus.as_ref(),
            );
            clear_pending_handoff(&mut maintenance_state);
            publish_worker_outage(
                event_bus.as_ref(),
                &mut outage_reported,
                failure.event_reason(),
                &control,
            );
            // Pipeline execution failed. Either give up (Fixed source) or
            // reconnect via factory and keep serving.
            match &source {
                ConnSource::Fixed if matches!(failure, PipelineFailure::SessionState(_)) => {
                    // The socket still works but is stuck in a state other
                    // callers must not inherit, and a fixed worker cannot
                    // replace it. Close it and reject queued work.
                    fail_queued_requests(&mut rx);
                    return;
                }
                ConnSource::Fixed => {
                    // Current behavior: leave the worker running on the dead
                    // connection so any future batches also fail-fast and
                    // upstream retry layers can notice.
                }
                ConnSource::Factory { factory, reconnect } => {
                    let maintenance_enabled = maintenance_state
                        .as_ref()
                        .is_some_and(|state| state.enabled);
                    if !reconnect_worker_connection(
                        conn.as_mut().expect("failed flush requires a connection"),
                        &mut rx,
                        factory.as_ref(),
                        reconnect,
                        event_bus.as_ref(),
                        &mut shutdown,
                        &control,
                        &connection_health,
                        &mut outage_reported,
                        &mut maintenance_push_rx,
                        maintenance_enabled,
                    )
                    .await
                    {
                        return;
                    }
                }
            }
        }
    }
}

/// Wait for an unsolicited push only while a connection exists.
///
/// A lazy worker has no socket to poll before its first command, so this stays
/// pending and lets the request/shutdown branches of the surrounding select
/// drive progress.
async fn read_idle_push_if_connected(conn: &mut Option<RedisConnection>) -> Result<(), RedisError> {
    match conn {
        Some(conn) => conn.read_idle_push().await,
        None => futures::future::pending().await,
    }
}

enum PendingHandoffOutcome {
    Cancelled,
    Ready { sequence: u64 },
    ConnectionFailed(RedisError),
    Shutdown,
}

async fn recv_maintenance_control(
    receiver: &mut Option<mpsc::UnboundedReceiver<MaintenanceControl>>,
) -> Option<MaintenanceControl> {
    match receiver {
        Some(receiver) => receiver.recv().await,
        None => futures::future::pending().await,
    }
}

async fn recv_maintenance_push(
    receiver: &mut Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
) -> Result<ReceivedPushFrame, tokio::sync::broadcast::error::RecvError> {
    match receiver {
        Some(receiver) => receiver.recv().await,
        None => futures::future::pending().await,
    }
}

fn drain_maintenance_control(
    state: &mut Option<MaintenanceState>,
    receiver: &mut Option<mpsc::UnboundedReceiver<MaintenanceControl>>,
    pushes: &mut Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
) {
    loop {
        let Some(control) = receiver.as_mut() else {
            return;
        };
        match control.try_recv() {
            Ok(message) => apply_maintenance_control(Some(message), state, receiver, pushes),
            Err(mpsc::error::TryRecvError::Empty) => return,
            Err(mpsc::error::TryRecvError::Disconnected) => {
                *receiver = None;
                if let Some(state) = state {
                    state.enabled = false;
                    state.pending = None;
                }
                *pushes = None;
                return;
            }
        }
    }
}

fn clear_pending_handoff(state: &mut Option<MaintenanceState>) {
    if let Some(state) = state {
        state.pending = None;
    }
}

fn disable_maintenance(
    state: &mut Option<MaintenanceState>,
    receiver: &mut Option<mpsc::UnboundedReceiver<MaintenanceControl>>,
    pushes: &mut Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
) {
    if let Some(state) = state {
        state.enabled = false;
        state.pending = None;
    }
    *receiver = None;
    *pushes = None;
}

fn apply_maintenance_control(
    message: Option<MaintenanceControl>,
    state: &mut Option<MaintenanceState>,
    receiver: &mut Option<mpsc::UnboundedReceiver<MaintenanceControl>>,
    pushes: &mut Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
) {
    let Some(message) = message else {
        *receiver = None;
        return;
    };
    match message {
        MaintenanceControl::Disable { listener_id, ack } => {
            if state
                .as_ref()
                .is_some_and(|state| state.listener_id == listener_id)
            {
                disable_maintenance(state, receiver, pushes);
            }
            if let Some(ack) = ack {
                let _ = ack.send(());
            }
        }
    }
}

fn publish_maintenance_notification(
    event_bus: Option<&ConnectionEventBus>,
    notification: ParsedMaintenanceNotification,
) {
    if let Some(events) = event_bus {
        events.publish(ConnectionEvent::MaintenanceNotification {
            kind: notification.kind(),
            sequence: notification.sequence(),
            ttl: notification.ttl(),
        });
    }
}

fn handle_maintenance_push_result(
    push: Result<ReceivedPushFrame, tokio::sync::broadcast::error::RecvError>,
    state: &mut Option<MaintenanceState>,
    receiver: &mut Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
    event_bus: Option<&ConnectionEventBus>,
) -> Result<(), ()> {
    match push {
        Ok(push) => {
            if let Some(state) = state
                && let Some(received) = parse_maintenance_push(push)
                && let Some(notification) = state.accept(received)
            {
                publish_maintenance_notification(event_bus, notification);
            }
            Ok(())
        }
        Err(_) => {
            *receiver = None;
            Err(())
        }
    }
}

fn drain_available_maintenance_pushes(
    state: &mut Option<MaintenanceState>,
    receiver: &mut Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
    event_bus: Option<&ConnectionEventBus>,
) {
    loop {
        let Some(pushes) = receiver.as_mut() else {
            return;
        };
        match pushes.try_recv() {
            Ok(push) => {
                let _ = handle_maintenance_push_result(Ok(push), state, receiver, event_bus);
            }
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => return,
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => {
                // The connection is already being discarded. Advance to and
                // record every notification still retained by the bounded
                // feed so a replay on the replacement is deduplicated.
            }
            Err(tokio::sync::broadcast::error::TryRecvError::Closed) => {
                *receiver = None;
                return;
            }
        }
    }
}

fn maintenance_feed_error() -> RedisError {
    RedisError::UnexpectedResponse {
        expected: "a complete maintenance-notification push feed",
        actual: "maintenance push feed closed or overflowed".to_owned(),
    }
}

async fn connect_and_prepare(
    factory: &dyn ConnectionFactory,
    timeout: Option<Duration>,
    maintenance_enabled: bool,
) -> Result<
    (
        RedisConnection,
        Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
    ),
    RedisError,
> {
    let prepare = async {
        let mut connection = factory.connect().await?;
        let pushes = if maintenance_enabled {
            Some(register_connection(&mut connection).await?)
        } else {
            None
        };
        Ok((connection, pushes))
    };
    match timeout {
        Some(timeout) => tokio::time::timeout(timeout, prepare)
            .await
            .map_err(|_| RedisError::ConnectTimeout)?,
        None => prepare.await,
    }
}

async fn wait_for_pending_handoff(
    conn: &mut Option<RedisConnection>,
    state: &mut Option<MaintenanceState>,
    control_rx: &mut Option<mpsc::UnboundedReceiver<MaintenanceControl>>,
    push_rx: &mut Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
    event_bus: Option<&ConnectionEventBus>,
    shutdown: &mut watch::Receiver<bool>,
) -> PendingHandoffOutcome {
    loop {
        let Some(pending) = state.as_ref().and_then(|state| state.pending.as_ref()) else {
            return PendingHandoffOutcome::Cancelled;
        };
        let deadline = pending.deadline;
        let sequence = pending.sequence;
        if deadline <= tokio::time::Instant::now() {
            return PendingHandoffOutcome::Ready { sequence };
        }

        tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown) => return PendingHandoffOutcome::Shutdown,
            control = recv_maintenance_control(control_rx) => {
                apply_maintenance_control(control, state, control_rx, push_rx);
                if state.as_ref().and_then(|state| state.pending.as_ref()).is_none() {
                    return PendingHandoffOutcome::Cancelled;
                }
            }
            push = recv_maintenance_push(push_rx) => {
                if handle_maintenance_push_result(push, state, push_rx, event_bus).is_err() {
                    return PendingHandoffOutcome::ConnectionFailed(maintenance_feed_error());
                }
            }
            result = read_idle_push_if_connected(conn) => {
                if let Err(error) = result {
                    return PendingHandoffOutcome::ConnectionFailed(error);
                }
            }
            () = tokio::time::sleep_until(deadline) => {
                // Re-read the state on the next loop because another MOVING
                // notification may have installed an earlier deadline.
            }
        }
    }
}

fn fail_requests(requests: Vec<WorkerRequest>) {
    for request in requests {
        request.fail(RedisError::ConnectionClosed);
    }
}

/// Replace a failed factory-backed worker connection.
///
/// Returns `true` when a replacement was installed and the worker should
/// continue. All terminal outcomes fail requests queued during reconnect and
/// return `false`.
#[allow(clippy::too_many_arguments)]
async fn reconnect_worker_connection(
    conn: &mut RedisConnection,
    rx: &mut mpsc::Receiver<WorkerRequest>,
    factory: &dyn ConnectionFactory,
    reconnect: &ReconnectConfig,
    event_bus: Option<&ConnectionEventBus>,
    shutdown: &mut watch::Receiver<bool>,
    control: &WorkerControl,
    connection_health: &ConnectionHealthPublisher,
    outage_reported: &mut bool,
    maintenance_push_rx: &mut Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
    maintenance_enabled: bool,
) -> bool {
    let started = Instant::now();
    match reconnect_with_backoff(
        factory,
        reconnect,
        event_bus,
        shutdown,
        control,
        maintenance_enabled,
        rx,
    )
    .await
    {
        ReconnectOutcome::Connected(new_conn, new_push_rx, attempts) => {
            let reconnected = control.with_active_handle(|| {
                *conn = *new_conn;
                *maintenance_push_rx = new_push_rx;
                // Publish health before the lifecycle event so observers can
                // rely on the event/state ordering in either direction.
                connection_health.set(true);
                *outage_reported = false;
                if let Some(events) = event_bus {
                    events.publish(ConnectionEvent::Reconnected {
                        attempts,
                        elapsed: started.elapsed(),
                    });
                }
            });
            if reconnected.is_some() {
                true
            } else {
                fail_queued_requests(rx);
                false
            }
        }
        ReconnectOutcome::Exhausted | ReconnectOutcome::Shutdown => {
            fail_queued_requests(rx);
            false
        }
    }
}

fn fail_queued_requests(rx: &mut mpsc::Receiver<WorkerRequest>) {
    rx.close();
    while let Ok(request) = rx.try_recv() {
        request.fail(RedisError::ConnectionClosed);
    }
}

fn publish_worker_outage(
    event_bus: Option<&ConnectionEventBus>,
    outage_reported: &mut bool,
    reason: ConnectionDisconnectReason,
    control: &WorkerControl,
) {
    if *outage_reported {
        return;
    }
    let active = control.with_active_handle(|| {
        if let Some(events) = event_bus {
            events.publish(ConnectionEvent::Disconnected { reason });
        }
    });
    if active.is_some() {
        *outage_reported = true;
    }
}

/// True if `frame` is a `READONLY` error reply (write attempted against a
/// replica). Used to detect a demoted Sentinel master.
fn is_readonly_frame(frame: &Frame) -> bool {
    matches!(frame, Frame::Error(e) if e.len() >= 8 && e[..8].eq_ignore_ascii_case(b"READONLY"))
}

/// Send a batch of requests as a pipeline and route responses back.
///
/// Frames from all requests are flattened into a single `execute_pipeline`
/// call in request order, preserving within-request contiguity: every frame
/// from a given `Multi` request appears consecutively on the wire, with no
/// other caller's frames in between. Responses are partitioned back to the
/// originating request.
///
/// Takes ownership of `batch` in a single pass to move frames directly into
/// the pipeline vec, avoiding per-Frame clones. A `Responder` enum tracks
/// response routing alongside the frame vec so both the success and error
/// paths can notify all senders without a second iteration.
///
/// Returns `Ok(())` on success and a typed [`PipelineFailure`] on connection
/// loss, timeout, or `READONLY` so the worker can publish the cause and decide
/// whether to reconnect. All individual response channels are always notified
/// before this returns.
///
/// Once shutdown is requested and the queue is empty, a batch whose callers
/// have all cancelled can be abandoned. No caller can receive its replies
/// or needs the connection to drain a later request. Dropping
/// the exchange part-way discards the connection, so a late reply can never
/// be read as another request's response.
#[allow(clippy::too_many_arguments)]
async fn flush_batch(
    conn: &mut RedisConnection,
    batch: Vec<WorkerRequest>,
    response_timeout: Option<Duration>,
    recorder: Option<&Arc<dyn MetricsRecorder>>,
    reconnect_on_readonly: bool,
    connection_health: &ConnectionHealthPublisher,
    shutdown: &mut watch::Receiver<bool>,
    queue: &mpsc::Receiver<WorkerRequest>,
) -> Result<(), PipelineFailure> {
    // A request can be accepted into the worker queue and then cancelled while
    // this worker waits out `batch_window`. `timeout_at` drops the response
    // receiver at the command deadline; prune those requests at the last
    // batching boundary before frames are moved into the wire pipeline.
    let mut batch = batch;
    batch.retain(|request| !request.response_is_closed());
    if batch.is_empty() {
        return Ok(());
    }

    // Owned single-pass: move frames out of each request directly into the
    // pipeline vec, and collect response senders into a parallel `responders`
    // vec. This eliminates the per-Frame clone that the previous two-pass
    // implementation (borrow to build frames, then own to route responses)
    // required.
    let total_frames: usize = batch.iter().map(|r| r.frame_count()).sum();

    // Report the batch size -- the one observability signal only the worker can
    // see (per-command metrics belong to the composed MetricsLayer instead).
    if let Some(recorder) = recorder {
        recorder.pipeline_flushed(total_frames);
    }

    let mut frames: Vec<Frame> = Vec::with_capacity(total_frames);
    let mut responders: Vec<Responder> = Vec::with_capacity(batch.len());
    // Check actual transaction-control replies at each caller boundary:
    // syntax alone cannot prove Redis accepted MULTI or cleared WATCH.
    let mut sessions: Vec<SessionCheck> = Vec::new();

    for req in batch {
        match req {
            WorkerRequest::Single { frame, response_tx } => {
                frames.push(frame);
                responders.push(Responder::Single(response_tx));
            }
            WorkerRequest::Multi {
                frames: fs,
                response_tx,
            } => {
                let count = fs.len();
                let offset = frames.len();
                if let Some(check) = session_check(&fs) {
                    sessions.push(check.offset(offset));
                }
                frames.extend(fs);
                responders.push(Responder::Multi(count, response_tx));
            }
        }
    }

    let exchange = async {
        match response_timeout {
            Some(timeout) => tokio::time::timeout(timeout, conn.execute_pipeline(frames))
                .await
                .ok(),
            None => Some(conn.execute_pipeline(frames).await),
        }
    };
    let exec_result = tokio::select! {
        biased;
        result = exchange => match result {
            Some(result) => result,
            None => {
                // Response timeout: the connection has written commands whose
                // replies were never read, so its state is now unknown. Fail
                // the whole batch and signal the worker (via Err) to discard
                // and reconnect the connection.
                connection_health.set(false);
                for responder in responders {
                    responder.fail(RedisError::CommandTimeout);
                }
                return Err(PipelineFailure::CommandTimeout);
            }
        },
        () = abandoned_during_shutdown(shutdown, &mut responders, queue) => {
            connection_health.set(false);
            return Err(PipelineFailure::Connection(RedisError::ConnectionClosed));
        }
    };
    match exec_result {
        Ok(responses) => {
            // A READONLY reply means the connection points at a replica (e.g. a
            // Sentinel master demoted via REPLICAOF). Detect it before routing
            // so the caller still gets the error, then signal the worker to
            // reconnect via the factory onto a real master.
            let saw_readonly = reconnect_on_readonly && responses.iter().any(is_readonly_frame);
            // A refused terminator can leave MULTI or WATCH state behind.
            // Later callers in this flush may already have executed under
            // that state; fail their responses and discard the connection.
            // This cannot undo commands that Redis has already applied.
            let left_open_at = sessions
                .iter()
                .filter(|check| session_left_open(check, &responses))
                .map(|check| check.end)
                .min();

            if saw_readonly || left_open_at.is_some() {
                connection_health.set(false);
            }

            let mut iter = responses.into_iter();
            let mut position = 0;
            for responder in responders {
                let start = position;
                match responder {
                    Responder::Single(tx) => {
                        position += 1;
                        let reply = iter.next().ok_or(RedisError::ConnectionClosed);
                        if left_open_at.is_some_and(|end| start > end) {
                            let _ = tx.send(Err(RedisError::ConnectionClosed));
                        } else {
                            let _ = tx.send(reply);
                        }
                    }
                    Responder::Multi(count, tx) => {
                        position += count;
                        let collected: Vec<Frame> = iter.by_ref().take(count).collect();
                        if collected.len() == count && !left_open_at.is_some_and(|end| start > end)
                        {
                            let _ = tx.send(Ok(collected));
                        } else {
                            let _ = tx.send(Err(RedisError::ConnectionClosed));
                        }
                    }
                }
            }
            if left_open_at.is_some() {
                Err(PipelineFailure::SessionState(RedisError::Redis(
                    "transaction control left MULTI or WATCH state on the shared connection"
                        .to_owned(),
                )))
            } else if saw_readonly {
                Err(PipelineFailure::ReadOnly)
            } else {
                Ok(())
            }
        }
        Err(error) => {
            connection_health.set(false);
            for responder in responders {
                responder.fail(RedisError::ConnectionClosed);
            }
            Err(PipelineFailure::Connection(error))
        }
    }
}

/// Response route for one request inside a flushed batch.
enum Responder {
    Single(oneshot::Sender<Result<Frame, RedisError>>),
    Multi(usize, oneshot::Sender<Result<Vec<Frame>, RedisError>>),
}

impl Responder {
    fn fail(self, error: RedisError) {
        match self {
            Responder::Single(tx) => {
                let _ = tx.send(Err(error));
            }
            Responder::Multi(_, tx) => {
                let _ = tx.send(Err(error));
            }
        }
    }

    async fn closed(&mut self) {
        match self {
            Responder::Single(tx) => tx.closed().await,
            Responder::Multi(_, tx) => tx.closed().await,
        }
    }
}

/// Resolve when no queued work depends on the connection and all callers
/// of the last batch have dropped their response futures.
async fn abandoned_during_shutdown(
    shutdown: &mut watch::Receiver<bool>,
    responders: &mut [Responder],
    queue: &mpsc::Receiver<WorkerRequest>,
) {
    wait_for_shutdown(shutdown).await;
    // with_admission serializes every enqueue with shutdown. Once notified
    // no more sends can succeed, and only this worker can dequeue.
    if !queue.is_empty() {
        std::future::pending::<()>().await;
    }
    for responder in responders {
        responder.closed().await;
    }
}

enum ReconnectOutcome {
    Connected(
        Box<RedisConnection>,
        Option<tokio::sync::broadcast::Receiver<ReceivedPushFrame>>,
        usize,
    ),
    Exhausted,
    Shutdown,
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    let _ = shutdown.changed().await;
}

/// Fail every request already waiting in the queue.
fn fail_waiting_requests(rx: &mut mpsc::Receiver<WorkerRequest>) {
    while let Ok(request) = rx.try_recv() {
        request.fail(RedisError::ConnectionClosed);
    }
}

/// Reconnect with exponential backoff until connected, exhausted, or the last
/// public service handle requests worker shutdown.
///
/// Requests queued when the connection was lost wait for the first attempt,
/// so a dropped socket that reconnects at once is transparent. Once an attempt
/// fails the outage is real: those requests, and every request submitted
/// while the campaign continues, fail with [`RedisError::ConnectionClosed`]
/// instead of waiting behind a reconnect loop that may never end (the default
/// budget is unlimited). Reconnecting continues in the background, and the
/// first request after it succeeds is served normally.
#[allow(clippy::too_many_arguments)]
async fn reconnect_with_backoff(
    factory: &dyn ConnectionFactory,
    config: &ReconnectConfig,
    event_bus: Option<&ConnectionEventBus>,
    shutdown: &mut watch::Receiver<bool>,
    control: &WorkerControl,
    maintenance_enabled: bool,
    rx: &mut mpsc::Receiver<WorkerRequest>,
) -> ReconnectOutcome {
    let mut attempt: usize = 0;
    let mut outage_confirmed = false;
    loop {
        if *shutdown.borrow() {
            return ReconnectOutcome::Shutdown;
        }
        if config.attempt_exhausted(attempt) {
            warn!(
                attempts = attempt,
                "auto_pipeline: reconnect attempts exhausted"
            );
            let active = control.with_active_handle(|| {
                if let Some(events) = event_bus {
                    events.publish(ConnectionEvent::ReconnectExhausted { attempts: attempt });
                }
            });
            if active.is_none() {
                return ReconnectOutcome::Shutdown;
            }
            return ReconnectOutcome::Exhausted;
        }
        let delay = config.delay_for_attempt(attempt);
        let active = control.with_active_handle(|| {
            if let Some(events) = event_bus {
                events.publish(ConnectionEvent::ReconnectAttempt {
                    attempt: attempt + 1,
                    delay,
                });
            }
        });
        if active.is_none() {
            return ReconnectOutcome::Shutdown;
        }
        if !delay.is_zero() {
            let sleep = tokio::time::sleep(delay);
            tokio::pin!(sleep);
            loop {
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(shutdown) => return ReconnectOutcome::Shutdown,
                    () = &mut sleep => break,
                    Some(request) = rx.recv(), if outage_confirmed => {
                        request.fail(RedisError::ConnectionClosed);
                    }
                }
            }
        }
        attempt += 1;
        let connect = connect_and_prepare(factory, config.connect_timeout, maintenance_enabled);
        tokio::pin!(connect);
        let result = loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(shutdown) => return ReconnectOutcome::Shutdown,
                result = &mut connect => break result,
                Some(request) = rx.recv(), if outage_confirmed => {
                    request.fail(RedisError::ConnectionClosed);
                }
            }
        };
        match result {
            Ok((conn, push_rx)) => {
                return ReconnectOutcome::Connected(Box::new(conn), push_rx, attempt);
            }
            Err(e) => {
                warn!(attempt, error = %e, "auto_pipeline: reconnect attempt failed");
                let active = control.with_active_handle(|| {
                    if let Some(events) = event_bus {
                        events.publish_with(|| ConnectionEvent::ReconnectFailed {
                            attempt,
                            error: Arc::from(e.to_string()),
                        });
                    }
                });
                if active.is_none() {
                    return ReconnectOutcome::Shutdown;
                }
                if !outage_confirmed {
                    outage_confirmed = true;
                    fail_waiting_requests(rx);
                }
                continue;
            }
        }
    }
}

impl Service<Frame> for AutoPipelineService {
    type Response = Frame;
    type Error = RedisError;
    type Future = Pin<Box<dyn Future<Output = Result<Frame, RedisError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.lease.control.is_shutdown_requested() {
            let _ = self.poll_tx.abort_send();
            return Poll::Ready(Err(RedisError::ConnectionClosed));
        }
        // Register a per-clone wake before polling the queue. Recheck the
        // linearized state afterward so shutdown cannot race between the first
        // check and notification registration.
        let shutdown_poll = self.shutdown_notified.as_mut().poll(cx);
        if shutdown_poll.is_ready() || self.lease.control.is_shutdown_requested() {
            let _ = self.poll_tx.abort_send();
            return Poll::Ready(Err(RedisError::ConnectionClosed));
        }
        if self.shed_load {
            // Load-shedding: readiness only reflects channel liveness; `call`
            // does the (possibly failing) `try_send`.
            return if self.tx.is_closed() {
                Poll::Ready(Err(RedisError::ConnectionClosed))
            } else {
                Poll::Ready(Ok(()))
            };
        }
        // Back-pressure: reserve a queue slot, pending until one is free.
        self.poll_tx
            .poll_reserve(cx)
            .map_err(|_| RedisError::ConnectionClosed)
    }

    fn call(&mut self, frame: Frame) -> Self::Future {
        if let Err(error) = validate_shared_request(&frame) {
            // Return the back-pressure slot reserved by `poll_ready`.
            let _ = self.poll_tx.abort_send();
            return Box::pin(async move { Err(error) });
        }
        let (resp_tx, resp_rx) = oneshot::channel();
        let request = WorkerRequest::Single {
            frame,
            response_tx: resp_tx,
        };

        if self.shed_load {
            // Accept or reject load-shed work synchronously. A returned but
            // unpolled response future must not retain a hidden channel sender
            // that can keep the worker alive after the final service handle is
            // shut down.
            let send_result = self
                .lease
                .control
                .with_admission(|| {
                    self.tx.try_send(request).map_err(|e| match e {
                        tokio::sync::mpsc::error::TrySendError::Full(_) => RedisError::QueueFull,
                        tokio::sync::mpsc::error::TrySendError::Closed(_) => {
                            RedisError::ConnectionClosed
                        }
                    })
                })
                .unwrap_or(Err(RedisError::ConnectionClosed));
            return Box::pin(async move {
                send_result?;
                resp_rx.await.map_err(|_| RedisError::ConnectionClosed)?
            });
        }

        // Back-pressure: fill the slot reserved by `poll_ready`. Per the Tower
        // contract, `poll_ready` must have returned `Ready(Ok)` first.
        let send_result = self
            .lease
            .control
            .with_admission(|| {
                self.poll_tx
                    .send_item(request)
                    .map_err(|_| RedisError::ConnectionClosed)
            })
            .unwrap_or_else(|| {
                let _ = self.poll_tx.abort_send();
                Err(RedisError::ConnectionClosed)
            });
        Box::pin(async move {
            send_result?;
            resp_rx.await.map_err(|_| RedisError::ConnectionClosed)?
        })
    }
}

impl Clone for AutoPipelineService {
    fn clone(&self) -> Self {
        // Build a fresh PollSender so the clone starts with no reservation held.
        Self {
            tx: self.tx.clone(),
            poll_tx: PollSender::new(self.tx.clone()),
            shed_load: self.shed_load,
            lease: self.lease.clone(),
            shutdown_notified: Box::pin(self.lease.control.shutdown_notified()),
            connection_health: self.connection_health.clone(),
            worker: Arc::clone(&self.worker),
        }
    }
}

impl AutoPipelineService {
    /// Returns the current number of requests pending in the internal queue.
    ///
    /// This is an instantaneous snapshot; the value may change immediately
    /// after reading. Use it for observability (metrics, health checks).
    pub fn queue_depth(&self) -> usize {
        self.tx.max_capacity() - self.tx.capacity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lazy_factory_requires_an_entered_tokio_runtime() {
        let result = std::panic::catch_unwind(|| {
            AutoPipelineService::with_lazy_factory(
                || async { Err::<RedisConnection, _>(RedisError::ConnectionClosed) },
                AutoPipelineConfig::default(),
                AutoPipelineReconnectConfig::default(),
            )
        });
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn lazy_factory_defers_connection_and_retries_after_initial_failure() {
        use futures::{SinkExt, StreamExt};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut framed = Framed::new(
                redis_tower_core::RedisStream::Tcp(stream),
                redis_tower_core::RespCodec::new(),
            );
            let request = framed
                .next()
                .await
                .expect("client closed before request")
                .expect("client sent an invalid request");
            assert_eq!(
                request,
                Frame::SimpleString(bytes::Bytes::from_static(b"PING"))
            );
            framed
                .send(Frame::SimpleString(bytes::Bytes::from_static(b"PONG")))
                .await
                .unwrap();
            let _ = framed.next().await;
        });

        let calls = Arc::new(AtomicUsize::new(0));
        let factory_calls = Arc::clone(&calls);
        let factory = move || {
            let factory_calls = Arc::clone(&factory_calls);
            async move {
                if factory_calls.fetch_add(1, Ordering::AcqRel) == 0 {
                    return Err(RedisError::ConnectionClosed);
                }
                let stream = tokio::net::TcpStream::connect(addr)
                    .await
                    .map_err(|error| RedisError::connection(addr.to_string(), error))?;
                Ok(RedisConnection::from_stream(
                    redis_tower_core::RedisStream::Tcp(stream),
                ))
            }
        };

        let events = ConnectionEventBus::new(8);
        let mut event_stream = events.subscribe();
        let mut service = AutoPipelineService::with_lazy_factory_and_events(
            factory,
            AutoPipelineConfig::default(),
            AutoPipelineReconnectConfig::default(),
            events,
        );

        assert_eq!(calls.load(Ordering::Acquire), 0);
        assert!(!service.is_connection_healthy());
        assert!(
            tokio::time::timeout(Duration::from_millis(10), event_stream.recv())
                .await
                .is_err(),
            "lazy construction must not publish a connection event"
        );

        futures::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        assert!(matches!(
            service
                .call(Frame::SimpleString(bytes::Bytes::from_static(b"FIRST")))
                .await,
            Err(RedisError::ConnectionClosed)
        ));
        assert!(!service.is_connection_healthy());
        assert!(matches!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::ConnectFailed { .. }
        ));

        futures::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        assert_eq!(
            service
                .call(Frame::SimpleString(bytes::Bytes::from_static(b"PING")))
                .await
                .unwrap(),
            Frame::SimpleString(bytes::Bytes::from_static(b"PONG"))
        );
        assert!(service.is_connection_healthy());
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );
        assert_eq!(calls.load(Ordering::Acquire), 2);

        service.shutdown().await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn lazy_factory_shutdown_cancels_first_connection_attempt() {
        use tokio::sync::Notify;

        let entered = Arc::new(Notify::new());
        let factory_entered = Arc::clone(&entered);
        let factory = move || {
            let factory_entered = Arc::clone(&factory_entered);
            async move {
                factory_entered.notify_one();
                futures::future::pending::<Result<RedisConnection, RedisError>>().await
            }
        };
        let mut service = AutoPipelineService::with_lazy_factory(
            factory,
            AutoPipelineConfig {
                shed_load_on_full: true,
                ..AutoPipelineConfig::default()
            },
            AutoPipelineReconnectConfig::default(),
        );

        let response = service.call(Frame::SimpleString(bytes::Bytes::from_static(b"PING")));
        entered.notified().await;
        tokio::time::timeout(Duration::from_secs(1), service.shutdown())
            .await
            .expect("shutdown must cancel a deferred connection attempt");
        assert!(matches!(response.await, Err(RedisError::ConnectionClosed)));
    }

    #[tokio::test]
    async fn initial_factory_timeout_publishes_connect_failed() {
        let factory =
            || async { futures::future::pending::<Result<RedisConnection, RedisError>>().await };
        let events = ConnectionEventBus::new(4);
        let mut stream = events.subscribe();
        let reconnect = AutoPipelineReconnectConfig::new(
            ReconnectConfig::default().connect_timeout(Duration::from_millis(10)),
        );

        let result = AutoPipelineService::with_factory_and_events(
            factory,
            AutoPipelineConfig::default(),
            reconnect,
            events,
        )
        .await;
        assert!(matches!(result, Err(RedisError::ConnectTimeout)));
        assert_eq!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ConnectFailed {
                error: Arc::from(RedisError::ConnectTimeout.to_string()),
            }
        );
    }

    #[tokio::test]
    async fn reconnect_factory_timeout_is_counted_and_exhausted() {
        let factory =
            || async { futures::future::pending::<Result<RedisConnection, RedisError>>().await };
        let config = ReconnectConfig {
            max_retries: Some(0),
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            jitter: false,
            connect_timeout: Some(Duration::from_millis(10)),
        };
        let events = ConnectionEventBus::new(4);
        let mut stream = events.subscribe();
        let (shutdown_tx, mut shutdown) = watch::channel(false);
        let control = WorkerControl::new(shutdown_tx, None);

        assert!(matches!(
            reconnect_with_backoff(
                &factory,
                &config,
                Some(&events),
                &mut shutdown,
                &control,
                false,
                &mut mpsc::channel(1).1,
            )
            .await,
            ReconnectOutcome::Exhausted
        ));
        assert_eq!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectAttempt {
                attempt: 1,
                delay: Duration::ZERO,
            }
        );
        assert_eq!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectFailed {
                attempt: 1,
                error: Arc::from(RedisError::ConnectTimeout.to_string()),
            }
        );
        assert_eq!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectExhausted { attempts: 1 }
        );
    }

    #[tokio::test]
    async fn reconnect_exhaustion_is_published_after_final_failure() {
        let factory = || async { Err::<RedisConnection, _>(RedisError::ConnectionClosed) };
        let config = ReconnectConfig {
            max_retries: Some(2),
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            jitter: false,
            connect_timeout: None,
        };
        let events = ConnectionEventBus::new(8);
        let mut stream = events.subscribe();
        let (shutdown_tx, mut shutdown) = watch::channel(false);
        let control = WorkerControl::new(shutdown_tx, None);

        assert!(matches!(
            reconnect_with_backoff(
                &factory,
                &config,
                Some(&events),
                &mut shutdown,
                &control,
                false,
                &mut mpsc::channel(1).1,
            )
            .await,
            ReconnectOutcome::Exhausted
        ));

        assert_eq!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectAttempt {
                attempt: 1,
                delay: Duration::ZERO,
            }
        );
        assert!(matches!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectFailed { attempt: 1, .. }
        ));
        assert_eq!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectAttempt {
                attempt: 2,
                delay: Duration::ZERO,
            }
        );
        assert!(matches!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectFailed { attempt: 2, .. }
        ));
        assert_eq!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectAttempt {
                attempt: 3,
                delay: Duration::ZERO,
            }
        );
        assert!(matches!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectFailed { attempt: 3, .. }
        ));
        assert_eq!(
            stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectExhausted { attempts: 3 }
        );
    }

    #[tokio::test]
    async fn factory_worker_detects_idle_disconnect_and_reconnects_in_order() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::{Notify, oneshot};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (first_closed_tx, first_closed_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (first, _) = listener.accept().await.unwrap();
            drop(first);
            let _ = first_closed_tx.send(());

            let (second, _) = listener.accept().await.unwrap();
            let _second = second;
            futures::future::pending::<()>().await;
        });

        let calls = Arc::new(AtomicUsize::new(0));
        let allow_reconnect = Arc::new(Notify::new());
        let factory_calls = Arc::clone(&calls);
        let factory_allow_reconnect = Arc::clone(&allow_reconnect);
        let factory = move || {
            let factory_calls = Arc::clone(&factory_calls);
            let factory_allow_reconnect = Arc::clone(&factory_allow_reconnect);
            async move {
                let call = factory_calls.fetch_add(1, Ordering::AcqRel);
                if call == 1 {
                    return Err(RedisError::ConnectionClosed);
                }
                if call == 2 {
                    factory_allow_reconnect.notified().await;
                }
                let stream = tokio::net::TcpStream::connect(addr)
                    .await
                    .map_err(|error| RedisError::connection(addr.to_string(), error))?;
                Ok(RedisConnection::from_stream(
                    redis_tower_core::RedisStream::Tcp(stream),
                ))
            }
        };

        let events = ConnectionEventBus::new(16);
        let mut event_stream = events.subscribe();
        let reconnect = AutoPipelineReconnectConfig::new(ReconnectConfig {
            max_retries: Some(3),
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            jitter: false,
            connect_timeout: None,
        });
        let service = AutoPipelineService::with_factory_and_events(
            factory,
            AutoPipelineConfig::default(),
            reconnect,
            events,
        )
        .await
        .unwrap();
        let mut health = service.subscribe_connection_health();
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        first_closed_rx.await.unwrap();
        assert!(matches!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::ConnectionError { .. }
            }
        ));
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectAttempt {
                attempt: 1,
                delay: Duration::ZERO,
            }
        );
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectFailed {
                attempt: 1,
                error: Arc::from("connection closed"),
            }
        );
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectAttempt {
                attempt: 2,
                delay: Duration::ZERO,
            }
        );
        health.changed().await.unwrap();
        assert!(!*health.borrow_and_update());
        assert!(!service.is_connection_healthy());

        allow_reconnect.notify_one();
        assert!(matches!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Reconnected { attempts: 2, .. }
        ));
        health.changed().await.unwrap();
        assert!(*health.borrow_and_update());
        assert!(service.is_connection_healthy());
        assert_eq!(calls.load(Ordering::Acquire), 3);

        service.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn shutdown_handle_cancels_hanging_unlimited_reconnect_with_clones() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::{Notify, oneshot};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (first_closed_tx, first_closed_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (first, _) = listener.accept().await.unwrap();
            drop(first);
            let _ = first_closed_tx.send(());
        });

        let calls = Arc::new(AtomicUsize::new(0));
        let reconnect_entered = Arc::new(Notify::new());
        let factory_calls = Arc::clone(&calls);
        let factory_entered = Arc::clone(&reconnect_entered);
        let factory = move || {
            let factory_calls = Arc::clone(&factory_calls);
            let factory_entered = Arc::clone(&factory_entered);
            async move {
                if factory_calls.fetch_add(1, Ordering::AcqRel) > 0 {
                    factory_entered.notify_one();
                    return futures::future::pending::<Result<RedisConnection, RedisError>>().await;
                }
                let stream = tokio::net::TcpStream::connect(addr)
                    .await
                    .map_err(|error| RedisError::connection(addr.to_string(), error))?;
                Ok(RedisConnection::from_stream(
                    redis_tower_core::RedisStream::Tcp(stream),
                ))
            }
        };

        let events = ConnectionEventBus::new(8);
        let mut event_stream = events.subscribe();
        let reconnect = AutoPipelineReconnectConfig::new(ReconnectConfig {
            max_retries: None,
            base_delay: Duration::ZERO,
            max_delay: Duration::from_secs(5),
            jitter: false,
            connect_timeout: None,
        });
        let service = AutoPipelineService::with_factory_and_events(
            factory,
            AutoPipelineConfig::default(),
            reconnect,
            events,
        )
        .await
        .unwrap();
        let mut surviving_clone = service.clone();
        let shutdown = service.shutdown_handle();
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        first_closed_rx.await.unwrap();
        assert!(matches!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::ConnectionError { .. }
            }
        ));
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectAttempt {
                attempt: 1,
                delay: Duration::ZERO,
            }
        );
        reconnect_entered.notified().await;
        futures::future::poll_fn(|cx| surviving_clone.poll_ready(cx))
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(1), shutdown.shutdown())
            .await
            .expect("controlled shutdown must cancel a hanging reconnect factory");
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::Shutdown,
            }
        );
        assert!(matches!(
            surviving_clone
                .call(Frame::SimpleString(bytes::Bytes::from_static(b"PING")))
                .await,
            Err(RedisError::ConnectionClosed)
        ));
        assert!(shutdown.is_shutdown_requested());
        assert!(shutdown.is_finished());
        drop(surviving_clone);
        drop(service);
        drop(shutdown);
        assert_eq!(
            event_stream.recv().await.unwrap_err(),
            crate::reconnect::ConnectionEventRecvError::Closed
        );
        assert_eq!(calls.load(Ordering::Acquire), 2);

        server.await.unwrap();
    }

    #[tokio::test]
    async fn exhausted_worker_still_publishes_shutdown_on_final_handle() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::oneshot;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (first_closed_tx, first_closed_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (first, _) = listener.accept().await.unwrap();
            drop(first);
            let _ = first_closed_tx.send(());
        });

        let calls = Arc::new(AtomicUsize::new(0));
        let factory_calls = Arc::clone(&calls);
        let factory = move || {
            let factory_calls = Arc::clone(&factory_calls);
            async move {
                if factory_calls.fetch_add(1, Ordering::AcqRel) > 0 {
                    return Err(RedisError::ConnectionClosed);
                }
                let stream = tokio::net::TcpStream::connect(addr)
                    .await
                    .map_err(|error| RedisError::connection(addr.to_string(), error))?;
                Ok(RedisConnection::from_stream(
                    redis_tower_core::RedisStream::Tcp(stream),
                ))
            }
        };

        let events = ConnectionEventBus::new(8);
        let mut event_stream = events.subscribe();
        let reconnect = AutoPipelineReconnectConfig::new(ReconnectConfig {
            max_retries: Some(0),
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            jitter: false,
            connect_timeout: None,
        });
        let service = AutoPipelineService::with_factory_and_events(
            factory,
            AutoPipelineConfig::default(),
            reconnect,
            events,
        )
        .await
        .unwrap();
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        first_closed_rx.await.unwrap();
        assert!(matches!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::ConnectionError { .. }
            }
        ));
        assert!(matches!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectAttempt { attempt: 1, .. }
        ));
        assert!(matches!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectFailed { attempt: 1, .. }
        ));
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::ReconnectExhausted { attempts: 1 }
        );

        tokio::time::timeout(Duration::from_secs(1), service.shutdown())
            .await
            .expect("shutdown should join an already exhausted worker");
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::Shutdown,
            }
        );
        assert_eq!(
            event_stream.recv().await.unwrap_err(),
            crate::reconnect::ConnectionEventRecvError::Closed
        );
        assert_eq!(calls.load(Ordering::Acquire), 2);

        server.await.unwrap();
    }

    #[test]
    fn config_defaults() {
        let config = AutoPipelineConfig::default();
        assert_eq!(config.max_batch_size, 100);
        assert_eq!(config.batch_window, Duration::ZERO);
        assert_eq!(config.queue_capacity, 1024);
        assert!(
            !config.shed_load_on_full,
            "back-pressure is the default; load shedding is opt-in"
        );
        assert!(
            config.response_timeout.is_none(),
            "no response deadline by default"
        );
        assert!(
            config.metrics_recorder.is_none(),
            "no metrics recorder by default"
        );
    }

    #[test]
    fn config_custom() {
        let config = AutoPipelineConfig {
            max_batch_size: 50,
            batch_window: Duration::from_micros(500),
            queue_capacity: 512,
            shed_load_on_full: true,
            response_timeout: Some(Duration::from_millis(250)),
            metrics_recorder: None,
            reconnect_on_readonly: false,
        };
        assert_eq!(config.max_batch_size, 50);
        assert_eq!(config.batch_window, Duration::from_micros(500));
        assert_eq!(config.queue_capacity, 512);
        assert!(config.shed_load_on_full);
        assert_eq!(config.response_timeout, Some(Duration::from_millis(250)));
        assert!(!config.reconnect_on_readonly);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fixed_worker_detects_idle_close_and_closes_health_and_queue() {
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Unix(client));
        let events = ConnectionEventBus::new(4);
        let mut event_stream = events.subscribe();
        let mut service =
            AutoPipelineService::new_with_events(conn, AutoPipelineConfig::default(), events);
        let mut health = service.subscribe_connection_health();

        assert!(service.is_connection_healthy());
        assert!(*health.borrow());
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        drop(server);
        let disconnected = tokio::time::timeout(Duration::from_secs(1), event_stream.recv())
            .await
            .expect("idle close was not detected")
            .unwrap();
        assert!(matches!(
            disconnected,
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::ConnectionError { .. }
            }
        ));
        assert!(
            !service.is_connection_healthy(),
            "health must be false before Disconnected is observable"
        );

        health
            .changed()
            .await
            .expect("the final unhealthy snapshot must be observable");
        assert!(!*health.borrow_and_update());
        assert!(
            health.changed().await.is_err(),
            "terminal fixed-worker loss must close the health channel"
        );
        assert!(
            futures::future::poll_fn(|cx| service.poll_ready(cx))
                .await
                .is_err(),
            "terminal idle loss must close the request queue"
        );

        service.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pipeline_failure_publishes_unhealthy_before_failing_responder() {
        use futures::StreamExt;
        use tokio_util::codec::Framed;

        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let server = tokio::spawn(async move {
            let mut framed = Framed::new(
                redis_tower_core::RedisStream::Unix(server),
                redis_tower_core::RespCodec::new(),
            );
            framed
                .next()
                .await
                .expect("client closed before dispatch")
                .expect("client sent an invalid request");
            // Closing after reading the request makes this an in-flight
            // transport failure rather than an idle-close race.
        });

        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Unix(client));
        let events = ConnectionEventBus::new(4);
        let mut event_stream = events.subscribe();
        let mut service =
            AutoPipelineService::new_with_events(conn, AutoPipelineConfig::default(), events);
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        futures::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        assert!(
            service
                .call(Frame::SimpleString(bytes::Bytes::from_static(b"PING")))
                .await
                .is_err()
        );
        assert!(
            !service.is_connection_healthy(),
            "the response future observed failure before shared health changed"
        );
        assert!(matches!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::ConnectionError { .. }
            }
        ));

        service.shutdown().await;
        server.await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn response_timeout_publishes_unhealthy_before_failing_responder() {
        use futures::StreamExt;
        use tokio_util::codec::Framed;

        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let server = tokio::spawn(async move {
            let mut framed = Framed::new(
                redis_tower_core::RedisStream::Unix(server),
                redis_tower_core::RespCodec::new(),
            );
            framed
                .next()
                .await
                .expect("client closed before dispatch")
                .expect("client sent an invalid request");
            // Deliberately withhold the response until the client's deadline
            // quarantines and closes the transport.
            let _ = framed.next().await;
        });

        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Unix(client));
        let events = ConnectionEventBus::new(4);
        let mut event_stream = events.subscribe();
        let config = AutoPipelineConfig {
            response_timeout: Some(Duration::from_millis(10)),
            ..AutoPipelineConfig::default()
        };
        let mut service = AutoPipelineService::new_with_events(conn, config, events);
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        futures::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        assert!(matches!(
            service
                .call(Frame::SimpleString(bytes::Bytes::from_static(b"PING")))
                .await,
            Err(RedisError::CommandTimeout)
        ));
        assert!(
            !service.is_connection_healthy(),
            "the timeout responder was notified before shared health changed"
        );
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::CommandTimeout,
            }
        );

        service.shutdown().await;
        server.await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn idle_push_is_routed_without_delaying_the_next_request() {
        use futures::{SinkExt, StreamExt};
        use tokio_util::codec::Framed;

        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let mut conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Unix(client));
        let mut pushes = conn.subscribe_pushes();
        let expected_push = Frame::Push(vec![
            Frame::SimpleString(bytes::Bytes::from_static(b"invalidate")),
            Frame::Array(Some(vec![Frame::SimpleString(bytes::Bytes::from_static(
                b"key",
            ))])),
        ]);
        let server_push = expected_push.clone();
        let server = tokio::spawn(async move {
            let mut framed = Framed::new(
                redis_tower_core::RedisStream::Unix(server),
                redis_tower_core::RespCodec::new(),
            );
            framed.send(server_push).await.unwrap();
            framed
                .next()
                .await
                .expect("client closed before request")
                .expect("client sent an invalid request");
            framed
                .send(Frame::SimpleString(bytes::Bytes::from_static(b"PONG")))
                .await
                .unwrap();
            // Keep the socket open until the worker's graceful shutdown drops
            // its side, proving the health assertion below is not racy.
            let _ = framed.next().await;
        });

        let mut service = AutoPipelineService::new(conn, AutoPipelineConfig::default());
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), pushes.recv())
                .await
                .expect("idle worker did not route the push")
                .unwrap(),
            expected_push
        );
        futures::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        assert_eq!(
            service
                .call(Frame::SimpleString(bytes::Bytes::from_static(b"PING")))
                .await
                .unwrap(),
            Frame::SimpleString(bytes::Bytes::from_static(b"PONG"))
        );
        assert!(service.is_connection_healthy());

        service.shutdown().await;
        server.await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancelled_single_and_multi_requests_are_pruned_before_wire() {
        use tokio::io::AsyncReadExt;

        let (client, mut server) = tokio::net::UnixStream::pair().unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Unix(client));
        let batch_window = Duration::from_millis(200);
        let mut service = AutoPipelineService::new(
            conn,
            AutoPipelineConfig {
                batch_window,
                ..AutoPipelineConfig::default()
            },
        );

        futures::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        let single = service.call(Frame::SimpleString(bytes::Bytes::from_static(
            b"CANCELLED-SINGLE",
        )));
        assert!(
            tokio::time::timeout(Duration::from_millis(25), single)
                .await
                .is_err(),
            "single request unexpectedly completed without a server response"
        );

        let multi = service.call_pipeline(vec![
            Frame::SimpleString(bytes::Bytes::from_static(b"CANCELLED-MULTI-1")),
            Frame::SimpleString(bytes::Bytes::from_static(b"CANCELLED-MULTI-2")),
        ]);
        assert!(
            tokio::time::timeout(Duration::from_millis(25), multi)
                .await
                .is_err(),
            "multi request unexpectedly completed without a server response"
        );

        // Both response receivers are closed well before the batch window
        // ends. The worker must drop both requests rather than flushing their
        // frames after the caller deadlines have expired.
        let mut bytes = [0u8; 256];
        assert!(
            tokio::time::timeout(
                batch_window + Duration::from_millis(100),
                server.read(&mut bytes)
            )
            .await
            .is_err(),
            "a cancelled queued request reached the Redis socket"
        );

        service.shutdown().await;
    }

    #[tokio::test]
    async fn lost_non_idempotent_reply_is_unknown_and_not_replayed_after_reconnect() {
        use futures::{SinkExt, StreamExt};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let executions = Arc::new(AtomicUsize::new(0));
        let server_executions = Arc::clone(&executions);
        let server = tokio::spawn(async move {
            let (first, _) = listener.accept().await.unwrap();
            let mut first = Framed::new(
                redis_tower_core::RedisStream::Tcp(first),
                redis_tower_core::RespCodec::new(),
            );
            let request = first
                .next()
                .await
                .expect("client closed before dispatch")
                .expect("client sent an invalid request");
            assert_eq!(
                request,
                Frame::SimpleString(bytes::Bytes::from_static(b"INCR-NON-IDEMPOTENT"))
            );
            server_executions.fetch_add(1, Ordering::SeqCst);
            // The write executed, but its reply is lost. Closing here makes
            // execution unknowable to the client rather than proving failure.
            drop(first);

            let (second, _) = listener.accept().await.unwrap();
            let mut second = Framed::new(
                redis_tower_core::RedisStream::Tcp(second),
                redis_tower_core::RespCodec::new(),
            );
            let request = second
                .next()
                .await
                .expect("client closed before post-reconnect probe")
                .expect("client sent an invalid post-reconnect request");
            assert_eq!(
                request,
                Frame::SimpleString(bytes::Bytes::from_static(b"READ-EXECUTION-COUNT")),
                "the lost-reply INCR was replayed on the replacement connection"
            );
            second
                .send(Frame::Integer(
                    server_executions.load(Ordering::SeqCst) as i64
                ))
                .await
                .unwrap();
            let _ = second.next().await;
        });

        let factory = move || async move {
            let stream = tokio::net::TcpStream::connect(addr)
                .await
                .map_err(|error| RedisError::connection(addr.to_string(), error))?;
            Ok(RedisConnection::from_stream(
                redis_tower_core::RedisStream::Tcp(stream),
            ))
        };
        let reconnect = AutoPipelineReconnectConfig::new(ReconnectConfig {
            max_retries: Some(3),
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            jitter: false,
            connect_timeout: None,
        });
        let mut service =
            AutoPipelineService::with_factory(factory, AutoPipelineConfig::default(), reconnect)
                .await
                .unwrap();

        futures::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        let lost = tokio::time::timeout(
            Duration::from_secs(1),
            service.call(Frame::SimpleString(bytes::Bytes::from_static(
                b"INCR-NON-IDEMPOTENT",
            ))),
        )
        .await
        .expect("lost-reply command did not complete");
        assert!(lost.is_err(), "a dropped reply was reported as success");

        futures::future::poll_fn(|cx| service.poll_ready(cx))
            .await
            .unwrap();
        let count = tokio::time::timeout(
            Duration::from_secs(1),
            service.call(Frame::SimpleString(bytes::Bytes::from_static(
                b"READ-EXECUTION-COUNT",
            ))),
        )
        .await
        .expect("post-reconnect probe timed out")
        .unwrap();
        assert_eq!(count, Frame::Integer(1));
        assert_eq!(executions.load(Ordering::SeqCst), 1);

        service.shutdown().await;
        server.await.unwrap();
    }

    // Unlike the EOF fixture above, this peer keeps its first socket open
    // after applying the write. In the multi case it sends only one of two
    // replies, so both a completely missing reply and partial pipeline
    // alignment must be quarantined by the explicit response deadline.
    async fn assert_connected_reply_stall_is_bounded(partial_pipeline: bool) {
        use futures::{SinkExt, StreamExt};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::{Notify, oneshot};
        use tokio::task::JoinSet;
        use tokio_util::codec::Framed;

        fn replacement_reply(executions: usize) -> Frame {
            Frame::Array(
                vec![
                    Frame::SimpleString(bytes::Bytes::from_static(b"REPLACEMENT")),
                    Frame::Integer(executions as i64),
                ]
                .into(),
            )
        }

        // JoinSet aborts the owned peer on panic or deadline expiry instead of
        // detaching a task that retains the ephemeral listener or socket.
        let mut peers = JoinSet::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let write = Frame::SimpleString(bytes::Bytes::from_static(b"INCR-NON-IDEMPOTENT"));
            let probe = Frame::SimpleString(bytes::Bytes::from_static(b"READ-EXECUTION-COUNT"));
            let executions = Arc::new(AtomicUsize::new(0));
            let peer_executions = Arc::clone(&executions);
            let peer_write = write.clone();
            let peer_probe = probe.clone();
            let (applied_tx, applied_rx) = oneshot::channel();
            let (inspect_close_tx, inspect_close_rx) = oneshot::channel();
            let (closed_tx, closed_rx) = oneshot::channel();
            peers.spawn(async move {
                let (first, _) = listener.accept().await.unwrap();
                let mut first = Framed::new(
                    redis_tower_core::RedisStream::Tcp(first),
                    redis_tower_core::RespCodec::new(),
                );
                assert_eq!(first.next().await.unwrap().unwrap(), peer_write);
                peer_executions.fetch_add(1, Ordering::SeqCst);
                if partial_pipeline {
                    assert_eq!(first.next().await.unwrap().unwrap(), peer_probe);
                    first.send(Frame::Integer(1)).await.unwrap();
                }
                applied_tx.send(()).unwrap();
                // Keep the socket open, sending neither a reply nor EOF until
                // the caller has actually observed CommandTimeout.
                inspect_close_rx.await.unwrap();
                assert!(
                    first.next().await.is_none(),
                    "the timed-out socket was reused instead of quarantined"
                );
                drop(first);
                closed_tx.send(()).unwrap();

                let (second, _) = listener.accept().await.unwrap();
                let mut second = Framed::new(
                    redis_tower_core::RedisStream::Tcp(second),
                    redis_tower_core::RespCodec::new(),
                );
                assert_eq!(
                    second.next().await.unwrap().unwrap(),
                    peer_probe,
                    "the unknown-execution write was replayed on replacement"
                );
                second
                    .send(replacement_reply(peer_executions.load(Ordering::SeqCst)))
                    .await
                    .unwrap();
                assert!(second.next().await.is_none(), "shutdown retained a socket");
            });

            let connects = Arc::new(AtomicUsize::new(0));
            let resume_reconnect = Arc::new(Notify::new());
            let factory_connects = Arc::clone(&connects);
            let factory_resume = Arc::clone(&resume_reconnect);
            let factory = move || {
                let connects = Arc::clone(&factory_connects);
                let resume = Arc::clone(&factory_resume);
                async move {
                    if connects.fetch_add(1, Ordering::SeqCst) > 0 {
                        // Hold recovery until the caller checks unhealthy
                        // state and the peer verifies old-socket closure.
                        resume.notified().await;
                    }
                    let stream = tokio::net::TcpStream::connect(addr)
                        .await
                        .map_err(|error| RedisError::connection(addr.to_string(), error))?;
                    Ok(RedisConnection::from_stream(
                        redis_tower_core::RedisStream::Tcp(stream),
                    ))
                }
            };
            let reconnect = AutoPipelineReconnectConfig::new(ReconnectConfig {
                max_retries: Some(3),
                base_delay: Duration::ZERO,
                max_delay: Duration::ZERO,
                jitter: false,
                connect_timeout: None,
            });
            let mut service = AutoPipelineService::with_factory(
                factory,
                AutoPipelineConfig {
                    response_timeout: Some(Duration::from_millis(200)),
                    ..AutoPipelineConfig::default()
                },
                reconnect,
            )
            .await
            .unwrap();

            futures::future::poll_fn(|cx| service.poll_ready(cx))
                .await
                .unwrap();
            let (result, applied) = tokio::join!(
                async {
                    if partial_pipeline {
                        service.call_pipeline(vec![write, probe.clone()]).await
                    } else {
                        service.call(write).await.map(|reply| vec![reply])
                    }
                },
                applied_rx
            );
            applied.expect("peer never applied the non-idempotent write");
            assert!(
                matches!(result, Err(RedisError::CommandTimeout)),
                "{result:?}"
            );
            assert!(!service.is_connection_healthy());
            assert_eq!(executions.load(Ordering::SeqCst), 1);

            inspect_close_tx.send(()).unwrap();
            closed_rx.await.expect("old socket was not closed");
            resume_reconnect.notify_one();
            futures::future::poll_fn(|cx| service.poll_ready(cx))
                .await
                .unwrap();
            assert_eq!(service.call(probe).await.unwrap(), replacement_reply(1));
            assert!(service.is_connection_healthy());
            assert_eq!(executions.load(Ordering::SeqCst), 1);
            assert_eq!(connects.load(Ordering::SeqCst), 2);

            service.shutdown().await;
            peers.join_next().await.unwrap().unwrap();
            assert!(peers.is_empty());
            assert!(tokio::net::TcpStream::connect(addr).await.is_err());
        })
        .await
        .expect("connected reply-stall scenario or cleanup exceeded its bound");
    }

    #[tokio::test]
    async fn connected_reply_stall_times_out_and_recovers_without_replay() {
        assert_connected_reply_stall_is_bounded(false).await;
    }

    #[tokio::test]
    async fn connected_reply_stall_partial_pipeline_is_quarantined_without_replay() {
        assert_connected_reply_stall_is_bounded(true).await;
    }

    #[test]
    fn is_readonly_frame_detects_readonly_errors_only() {
        use bytes::Bytes;
        assert!(is_readonly_frame(&Frame::Error(Bytes::from(
            "READONLY You can't write against a read only replica."
        ))));
        // Case-insensitive on the prefix.
        assert!(is_readonly_frame(&Frame::Error(Bytes::from(
            "readonly nope"
        ))));
        // Other errors and non-error frames are not READONLY.
        assert!(!is_readonly_frame(&Frame::Error(Bytes::from(
            "WRONGTYPE Operation against a key"
        ))));
        assert!(!is_readonly_frame(&Frame::Error(Bytes::from("READ"))));
        assert!(!is_readonly_frame(&Frame::SimpleString(Bytes::from("OK"))));
    }

    fn make_test_svc(
        tx: mpsc::Sender<WorkerRequest>,
        handle: tokio::task::JoinHandle<()>,
        shed_load: bool,
    ) -> AutoPipelineService {
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let (_connection_health_tx, connection_health) = watch::channel(true);
        let control = Arc::new(WorkerControl::new(shutdown_tx, None));
        AutoPipelineService {
            poll_tx: PollSender::new(tx.clone()),
            tx,
            shed_load,
            shutdown_notified: Box::pin(control.shutdown_notified()),
            lease: WorkerLease {
                control: Arc::clone(&control),
            },
            connection_health,
            worker: Arc::new(WorkerHandle::new(handle, control)),
        }
    }

    #[tokio::test]
    async fn closed_channel_error_is_retryable() {
        // When the background worker is gone (connection death), the error
        // must be retryable so upstream retry layers can reconnect.
        let (tx, rx) = mpsc::channel::<WorkerRequest>(1);
        drop(rx);
        let mut svc = make_test_svc(tx, tokio::spawn(async {}), true);

        let frame = Frame::SimpleString(b"PING"[..].into());
        let err = svc.call(frame).await.unwrap_err();
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn closed_channel_returns_error() {
        // Create a service with a channel that we immediately close.
        let (tx, rx) = mpsc::channel::<WorkerRequest>(1);
        drop(rx); // close the receiver
        let mut svc = make_test_svc(tx, tokio::spawn(async {}), true);

        // poll_ready should report closed.
        let ready = futures::future::poll_fn(|cx| svc.poll_ready(cx)).await;
        assert!(ready.is_err());

        // call should also fail.
        let frame = Frame::SimpleString(b"PING"[..].into());
        let result = svc.call(frame).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn shutdown_drains_an_unpolled_shed_load_call() {
        use futures::{SinkExt, StreamExt};
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request = Frame::Array(Some(vec![Frame::BulkString(Some(
            bytes::Bytes::from_static(b"PING"),
        ))]));
        let expected_request = request.clone();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut framed = Framed::new(
                redis_tower_core::RedisStream::Tcp(stream),
                redis_tower_core::RespCodec::new(),
            );
            assert_eq!(framed.next().await.unwrap().unwrap(), expected_request);
            framed
                .send(Frame::SimpleString(bytes::Bytes::from_static(b"PONG")))
                .await
                .unwrap();
        });

        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream));
        let events = ConnectionEventBus::new(4);
        let mut event_stream = events.subscribe();
        let config = AutoPipelineConfig {
            // A long window makes it deterministic that final shutdown, not
            // the timer, causes the already-accepted request to flush.
            batch_window: Duration::from_secs(30),
            shed_load_on_full: true,
            ..AutoPipelineConfig::default()
        };
        let mut service = AutoPipelineService::new_with_events(conn, config, events);
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        // Intentionally retain this future without polling it. `call` must
        // have accepted the request synchronously without hiding a sender in
        // the response future, and shutdown must drain that queued request.
        let response = service.call(request);
        tokio::time::timeout(Duration::from_secs(1), service.shutdown())
            .await
            .expect("an unpolled shed-load call must not keep shutdown alive");
        assert_eq!(
            response.await.unwrap(),
            Frame::SimpleString(bytes::Bytes::from_static(b"PONG"))
        );
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::Shutdown,
            }
        );
        assert_eq!(
            event_stream.recv().await.unwrap_err(),
            crate::reconnect::ConnectionEventRecvError::Closed
        );

        server.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_handle_drains_trait_erased_clones_and_is_idempotent() {
        use futures::{SinkExt, StreamExt};
        use tokio::sync::oneshot;
        use tokio_util::codec::Framed;
        use tower::util::BoxCloneService;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request = Frame::SimpleString(bytes::Bytes::from_static(b"PING"));
        let expected_request = request.clone();
        let (request_seen_tx, request_seen_rx) = oneshot::channel();
        let (send_reply_tx, send_reply_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut framed = Framed::new(
                redis_tower_core::RedisStream::Tcp(stream),
                redis_tower_core::RespCodec::new(),
            );
            assert_eq!(framed.next().await.unwrap().unwrap(), expected_request);
            let _ = request_seen_tx.send(());
            send_reply_rx.await.unwrap();
            framed
                .send(Frame::SimpleString(bytes::Bytes::from_static(b"PONG")))
                .await
                .unwrap();
            assert!(framed.next().await.is_none());
        });

        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream));
        let events = ConnectionEventBus::new(4);
        let mut event_stream = events.subscribe();
        let service = AutoPipelineService::new_with_events(
            conn,
            AutoPipelineConfig {
                batch_window: Duration::from_secs(30),
                ..AutoPipelineConfig::default()
            },
            events,
        );
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        let shutdown = service.shutdown_handle();
        let mut erased: BoxCloneService<Frame, Frame, RedisError> = BoxCloneService::new(service);
        let mut surviving_clone = erased.clone();
        let mut idle_reserved_clone = erased.clone();
        futures::future::poll_fn(|cx| erased.poll_ready(cx))
            .await
            .unwrap();
        let response = erased.call(request);
        futures::future::poll_fn(|cx| idle_reserved_clone.poll_ready(cx))
            .await
            .unwrap();

        let first_shutdown = shutdown.clone();
        let second_shutdown = shutdown.clone();
        let shutdown_task = tokio::spawn(async move {
            tokio::join!(first_shutdown.shutdown(), second_shutdown.shutdown());
        });
        tokio::time::timeout(Duration::from_secs(1), request_seen_rx)
            .await
            .expect("controlled shutdown did not drain the accepted request")
            .unwrap();
        send_reply_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), shutdown_task)
            .await
            .expect("concurrent shutdown handles did not join the worker")
            .unwrap();

        assert_eq!(
            response.await.unwrap(),
            Frame::SimpleString(bytes::Bytes::from_static(b"PONG"))
        );
        assert!(shutdown.is_shutdown_requested());
        assert!(shutdown.is_finished());
        assert!(
            futures::future::poll_fn(|cx| surviving_clone.poll_ready(cx))
                .await
                .is_err()
        );
        assert!(matches!(
            surviving_clone.call(Frame::Integer(1)).await,
            Err(RedisError::ConnectionClosed)
        ));
        assert!(matches!(
            idle_reserved_clone.call(Frame::Integer(2)).await,
            Err(RedisError::ConnectionClosed)
        ));
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::Shutdown,
            }
        );

        drop(erased);
        drop(surviving_clone);
        drop(idle_reserved_clone);
        drop(shutdown);
        assert_eq!(
            event_stream.recv().await.unwrap_err(),
            crate::reconnect::ConnectionEventRecvError::Closed
        );
        server.await.unwrap();
    }

    /// A peer that reads requests and never answers, holding the socket open
    /// until `release` fires. Returns the address and the server task.
    async fn silent_peer(
        release: tokio::sync::oneshot::Receiver<()>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use futures::StreamExt;
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut framed = Framed::new(
                redis_tower_core::RedisStream::Tcp(stream),
                redis_tower_core::RespCodec::new(),
            );
            let drain = async { while let Some(Ok(_)) = framed.next().await {} };
            tokio::select! {
                () = drain => {}
                _ = release => {}
            }
        });
        (addr, task)
    }

    async fn silent_service(
        release: tokio::sync::oneshot::Receiver<()>,
        events: Option<ConnectionEventBus>,
    ) -> (AutoPipelineService, tokio::task::JoinHandle<()>) {
        let (addr, server) = silent_peer(release).await;
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream));
        let config = AutoPipelineConfig {
            response_timeout: None,
            ..AutoPipelineConfig::default()
        };
        let service = match events {
            Some(events) => AutoPipelineService::new_with_events(conn, config, events),
            None => AutoPipelineService::new(conn, config),
        };
        (service, server)
    }

    async fn call_frame(
        service: &mut AutoPipelineService,
        frame: Frame,
    ) -> Result<Frame, RedisError> {
        futures::future::poll_fn(|cx| service.poll_ready(cx)).await?;
        service.call(frame).await
    }

    fn ping() -> Frame {
        Frame::Array(Some(vec![Frame::BulkString(Some(
            bytes::Bytes::from_static(b"PING"),
        ))]))
    }

    #[tokio::test]
    async fn graceful_shutdown_drains_live_work_behind_an_abandoned_batch() {
        use futures::{SinkExt, StreamExt};
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let mut peer = Framed::new(peer, redis_tower_core::RespCodec::new());
        let mut service = AutoPipelineService::new(
            RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream)),
            AutoPipelineConfig {
                shed_load_on_full: true,
                response_timeout: None,
                ..AutoPipelineConfig::default()
            },
        );
        let shutdown = service.shutdown_handle();
        tokio::time::timeout(Duration::from_secs(2), async {
            let first = service.call(ping());
            assert_eq!(peer.next().await.unwrap().unwrap(), ping());
            drop(first);
            let waiting = service.call(ping());
            assert_eq!(service.queue_depth(), 1);
            let mut draining = Box::pin(shutdown.shutdown());
            assert!(futures::poll!(&mut draining).is_pending());
            tokio::task::yield_now().await;
            peer.send(Frame::SimpleString("first".into()))
                .await
                .unwrap();
            assert_eq!(peer.next().await.unwrap().unwrap(), ping());
            peer.send(Frame::SimpleString("second".into()))
                .await
                .unwrap();
            assert_eq!(waiting.await.unwrap(), Frame::SimpleString("second".into()));
            draining.await;
        })
        .await
        .expect("shutdown did not drain live work");
    }

    /// redis-database-mcp-rs#125: with no response timeout, a caller that
    /// abandons a request after it was written must not leave a graceful
    /// shutdown waiting forever for a reply nobody can receive.
    #[tokio::test]
    async fn graceful_shutdown_abandons_a_batch_whose_callers_left() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (mut service, server) = silent_service(release_rx, None).await;
        let shutdown = service.shutdown_handle();

        let abandoned =
            tokio::time::timeout(Duration::from_millis(100), call_frame(&mut service, ping()))
                .await;
        assert!(abandoned.is_err(), "the silent peer must not answer");
        let mut survivor = service.clone();
        drop(service);

        tokio::time::timeout(Duration::from_secs(2), shutdown.shutdown())
            .await
            .expect("shutdown waited for a reply that no caller can receive");
        assert!(shutdown.is_finished());
        assert!(matches!(
            call_frame(&mut survivor, ping()).await,
            Err(RedisError::ConnectionClosed)
        ));
        let _ = release_tx.send(());
        server.await.unwrap();
    }

    /// A caller that is still waiting keeps graceful shutdown draining; the
    /// bounded form aborts after the grace period, fails that caller and the
    /// queued one behind it, and still ends with the terminal Shutdown event.
    #[tokio::test]
    async fn shutdown_timeout_aborts_work_that_a_caller_still_awaits() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let events = ConnectionEventBus::new(8);
        let mut event_stream = events.subscribe();
        let (service, server) = silent_service(release_rx, Some(events)).await;
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );
        let shutdown = service.shutdown_handle();

        let mut first = service.clone();
        let in_flight = tokio::spawn(async move { call_frame(&mut first, ping()).await });
        // Let the first request reach the wire before queueing the second.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut second = service.clone();
        let queued = tokio::spawn(async move { call_frame(&mut second, ping()).await });
        tokio::time::sleep(Duration::from_millis(20)).await;

        assert!(
            tokio::time::timeout(Duration::from_millis(200), shutdown.shutdown())
                .await
                .is_err(),
            "graceful shutdown keeps waiting for a caller that is still waiting"
        );
        let started = std::time::Instant::now();
        assert_eq!(
            shutdown.shutdown_timeout(Duration::from_millis(100)).await,
            ShutdownOutcome::Aborted
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(shutdown.is_finished());
        assert!(matches!(
            in_flight.await.unwrap(),
            Err(RedisError::ConnectionClosed)
        ));
        assert!(matches!(
            queued.await.unwrap(),
            Err(RedisError::ConnectionClosed)
        ));
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::Shutdown,
            }
        );
        // Idempotent after the abort.
        shutdown.abort().await;
        assert_eq!(
            shutdown.shutdown_timeout(Duration::ZERO).await,
            ShutdownOutcome::Drained
        );
        drop(service);
        let _ = release_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_timeout_reports_a_prompt_drain() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (service, server) = silent_service(release_rx, None).await;
        let shutdown = service.shutdown_handle();
        let _clone = service.clone();
        assert_eq!(
            shutdown.shutdown_timeout(Duration::from_secs(5)).await,
            ShutdownOutcome::Drained
        );
        drop(service);
        let _ = release_tx.send(());
        server.await.unwrap();
    }

    /// Records the message of every WARN event emitted on this thread.
    #[derive(Clone, Default)]
    struct WarnCapture {
        messages: Arc<std::sync::Mutex<Vec<String>>>,
    }

    struct MessageCollector(String);

    impl tracing::field::Visit for MessageCollector {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = format!("{value:?}");
            }
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCapture {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() == tracing::Level::WARN {
                let mut collector = MessageCollector(String::new());
                event.record(&mut collector);
                self.messages.lock().unwrap().push(collector.0);
            }
        }
    }

    impl WarnCapture {
        fn drop_warnings(&self) -> usize {
            self.messages
                .lock()
                .unwrap()
                .iter()
                .filter(|message| message.contains("nothing awaits it"))
                .count()
        }
    }

    /// redis-database-mcp-rs#125: an idle, healthy client torn down by
    /// dropping its last clone must not warn about requests in flight.
    #[tokio::test]
    async fn idle_teardown_does_not_warn() {
        use tracing_subscriber::prelude::*;

        let capture = WarnCapture::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (service, server) = silent_service(release_rx, None).await;
        let router_held: Arc<dyn Send + Sync> = Arc::new(service.clone());
        // Let the worker park on its empty queue.
        tokio::time::sleep(Duration::from_millis(20)).await;
        service.shutdown().await;
        drop(router_held);
        assert_eq!(capture.drop_warnings(), 0, "{:?}", capture.messages);
        let _ = release_tx.send(());
        server.await.unwrap();
    }

    /// Review finding: a service dropped before its worker task is ever
    /// polled (no yield on a current-thread runtime) has nothing queued and
    /// must not warn either.
    #[tokio::test]
    async fn dropping_before_the_worker_first_runs_does_not_warn() {
        use tracing_subscriber::prelude::*;

        let capture = WarnCapture::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (addr, server) = silent_peer(release_rx).await;
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream));
        let service = AutoPipelineService::new(conn, AutoPipelineConfig::default());
        drop(service);
        assert_eq!(capture.drop_warnings(), 0, "{:?}", capture.messages);
        let lazy = AutoPipelineService::with_lazy_factory(
            || async { Err::<RedisConnection, _>(RedisError::ConnectionClosed) },
            AutoPipelineConfig::default(),
            AutoPipelineReconnectConfig::default(),
        );
        drop(lazy);
        assert_eq!(capture.drop_warnings(), 0, "{:?}", capture.messages);
        let _ = release_tx.send(());
        server.await.unwrap();
    }

    /// Dropping the last handle while a request is still in flight is the
    /// case the warning exists for.
    #[tokio::test]
    async fn teardown_with_work_in_flight_warns() {
        use tracing_subscriber::prelude::*;

        let capture = WarnCapture::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (service, server) = silent_service(release_rx, None).await;
        let mut caller = service.clone();
        let in_flight = tokio::spawn(async move { call_frame(&mut caller, ping()).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(service);
        // The spawned caller holds the last service clone; abort it so that
        // clone is dropped while its batch is still on the wire.
        in_flight.abort();
        let _ = in_flight.await;
        assert_eq!(capture.drop_warnings(), 1, "{:?}", capture.messages);
        let _ = release_tx.send(());
        server.await.unwrap();
    }

    /// A RESP peer answering `+PONG` to everything, whose live connections are
    /// all dropped when `kill` fires.
    async fn pong_peer(
        kill: Arc<tokio::sync::Notify>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        use futures::{SinkExt, StreamExt};
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let kill = Arc::clone(&kill);
                tokio::spawn(async move {
                    let mut framed = Framed::new(
                        redis_tower_core::RedisStream::Tcp(stream),
                        redis_tower_core::RespCodec::new(),
                    );
                    let serve = async {
                        while let Some(Ok(_)) = framed.next().await {
                            if framed
                                .send(Frame::SimpleString(bytes::Bytes::from_static(b"PONG")))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    };
                    tokio::select! {
                        () = serve => {}
                        () = kill.notified() => {}
                    }
                });
            }
        });
        (addr, task)
    }

    /// A fixed worker cannot replace a connection that a refused DISCARD left
    /// inside MULTI, so it closes instead of letting later callers' commands
    /// be queued into that transaction.
    #[tokio::test]
    async fn fixed_worker_closes_a_connection_left_inside_multi() {
        use futures::{SinkExt, StreamExt};
        use redis_tower_protocol::helpers::{array, bulk};
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut framed = Framed::new(
                redis_tower_core::RedisStream::Tcp(stream),
                redis_tower_core::RespCodec::new(),
            );
            // Behave like Redis after a refused DISCARD: still in MULTI.
            while let Some(Ok(request)) = framed.next().await {
                let name = match &request {
                    Frame::Array(Some(items)) => match items.first() {
                        Some(Frame::BulkString(Some(name))) => name.to_ascii_uppercase(),
                        _ => Vec::new(),
                    },
                    _ => Vec::new(),
                };
                let reply = match name.as_slice() {
                    b"MULTI" => Frame::SimpleString(bytes::Bytes::from_static(b"OK")),
                    b"DISCARD" => Frame::Error(bytes::Bytes::from_static(b"NOPERM denied")),
                    _ => Frame::SimpleString(bytes::Bytes::from_static(b"QUEUED")),
                };
                if framed.send(reply).await.is_err() {
                    return;
                }
            }
        });
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream));
        let mut service = AutoPipelineService::new(conn, AutoPipelineConfig::default());

        let replies = service
            .call_pipeline(vec![
                array(vec![bulk("MULTI")]),
                array(vec![bulk("SET"), bulk("k"), bulk("v")]),
                array(vec![bulk("DISCARD")]),
            ])
            .await
            .unwrap();
        assert!(matches!(&replies[2], Frame::Error(_)));
        assert!(matches!(
            call_frame(&mut service, ping()).await,
            Err(RedisError::ConnectionClosed)
        ));
        assert!(!service.is_connection_healthy());
        service.shutdown().await;
        server.await.unwrap();
    }

    /// With the default unlimited reconnect budget, a factory-backed worker
    /// whose server stays down must fail queued and new requests promptly
    /// instead of parking them behind the reconnect loop, then serve requests
    /// again once the server is back (redis-rs #2298 / #2269).
    #[tokio::test]
    async fn requests_fail_fast_during_a_confirmed_outage_and_recover_after() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let kill = Arc::new(tokio::sync::Notify::new());
        let (addr, server) = pong_peer(Arc::clone(&kill)).await;
        let up = Arc::new(AtomicBool::new(true));
        let factory_up = Arc::clone(&up);
        let factory = move || {
            let up = factory_up.load(Ordering::SeqCst);
            async move {
                if !up {
                    return Err(RedisError::connection(
                        addr.to_string(),
                        std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
                    ));
                }
                let stream = tokio::net::TcpStream::connect(addr)
                    .await
                    .map_err(|error| RedisError::connection(addr.to_string(), error))?;
                Ok(RedisConnection::from_stream(
                    redis_tower_core::RedisStream::Tcp(stream),
                ))
            }
        };
        let reconnect = AutoPipelineReconnectConfig::new(ReconnectConfig {
            max_retries: None,
            base_delay: Duration::from_millis(20),
            max_delay: Duration::from_millis(100),
            ..ReconnectConfig::default()
        });
        let mut service =
            AutoPipelineService::with_factory(factory, AutoPipelineConfig::default(), reconnect)
                .await
                .unwrap();
        let mut health = service.subscribe_connection_health();
        call_frame(&mut service, ping()).await.unwrap();

        up.store(false, Ordering::SeqCst);
        kill.notify_waiters();
        health.wait_for(|healthy| !healthy).await.unwrap();

        // Queued behind the lost connection: fails once the first attempt does.
        let queued = tokio::time::timeout(Duration::from_secs(2), call_frame(&mut service, ping()))
            .await
            .expect("a request queued during a confirmed outage was parked");
        assert!(
            matches!(queued, Err(RedisError::ConnectionClosed)),
            "{queued:?}"
        );
        // Submitted while the campaign keeps retrying: fails at once.
        for _ in 0..3 {
            let started = std::time::Instant::now();
            let result = call_frame(&mut service, ping()).await;
            assert!(
                matches!(result, Err(RedisError::ConnectionClosed)),
                "{result:?}"
            );
            assert!(started.elapsed() < Duration::from_millis(500));
        }
        assert!(
            service.is_alive(),
            "the worker keeps reconnecting in the background"
        );

        up.store(true, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(2), health.wait_for(|healthy| *healthy))
            .await
            .expect("the background campaign reconnects once the server is back")
            .unwrap();
        assert_eq!(
            call_frame(&mut service, ping()).await.unwrap(),
            Frame::SimpleString(bytes::Bytes::from_static(b"PONG"))
        );
        service.shutdown().await;
        server.abort();
    }

    /// A connection loss that reconnects on the first attempt stays
    /// transparent: queued requests are served by the replacement.
    #[tokio::test]
    async fn requests_queued_through_a_transparent_reconnect_succeed() {
        let kill = Arc::new(tokio::sync::Notify::new());
        let (addr, server) = pong_peer(Arc::clone(&kill)).await;
        let factory = move || async move {
            let stream = tokio::net::TcpStream::connect(addr)
                .await
                .map_err(|error| RedisError::connection(addr.to_string(), error))?;
            Ok::<_, RedisError>(RedisConnection::from_stream(
                redis_tower_core::RedisStream::Tcp(stream),
            ))
        };
        let reconnect = AutoPipelineReconnectConfig::new(ReconnectConfig {
            base_delay: Duration::from_millis(100),
            jitter: false,
            ..ReconnectConfig::default()
        });
        let mut service =
            AutoPipelineService::with_factory(factory, AutoPipelineConfig::default(), reconnect)
                .await
                .unwrap();
        let mut health = service.subscribe_connection_health();
        call_frame(&mut service, ping()).await.unwrap();

        kill.notify_waiters();
        health.wait_for(|healthy| !healthy).await.unwrap();
        // The worker is sleeping before its first attempt; this request waits
        // for it and is served by the replacement connection.
        assert_eq!(
            call_frame(&mut service, ping()).await.unwrap(),
            Frame::SimpleString(bytes::Bytes::from_static(b"PONG"))
        );
        service.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn shutdown_handle_wakes_blocked_backpressure_before_drain_completes() {
        use futures::{SinkExt, StreamExt};
        use tokio::sync::oneshot;
        use tokio_util::codec::Framed;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let first_request = Frame::SimpleString(bytes::Bytes::from_static(b"FIRST"));
        let second_request = Frame::SimpleString(bytes::Bytes::from_static(b"SECOND"));
        let (first_seen_tx, first_seen_rx) = oneshot::channel();
        let (release_first_tx, release_first_rx) = oneshot::channel();
        let server = tokio::spawn({
            let first_request = first_request.clone();
            let second_request = second_request.clone();
            async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut framed = Framed::new(
                    redis_tower_core::RedisStream::Tcp(stream),
                    redis_tower_core::RespCodec::new(),
                );
                assert_eq!(framed.next().await.unwrap().unwrap(), first_request);
                let _ = first_seen_tx.send(());
                release_first_rx.await.unwrap();
                framed.send(Frame::Integer(1)).await.unwrap();
                assert_eq!(framed.next().await.unwrap().unwrap(), second_request);
                framed.send(Frame::Integer(2)).await.unwrap();
                assert!(framed.next().await.is_none());
            }
        });

        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream));
        let mut first = AutoPipelineService::new(
            conn,
            AutoPipelineConfig {
                queue_capacity: 1,
                max_batch_size: 1,
                batch_window: Duration::ZERO,
                ..AutoPipelineConfig::default()
            },
        );
        let shutdown = first.shutdown_handle();

        futures::future::poll_fn(|cx| first.poll_ready(cx))
            .await
            .unwrap();
        let first_response = first.call(first_request);
        first_seen_rx.await.unwrap();

        let mut second = first.clone();
        futures::future::poll_fn(|cx| second.poll_ready(cx))
            .await
            .unwrap();
        let second_response = second.call(second_request);

        let mut pending_ready_service = first.clone();
        let (ready_pending_tx, ready_pending_rx) = oneshot::channel();
        let pending_ready_task = tokio::spawn(async move {
            let mut ready_pending_tx = Some(ready_pending_tx);
            futures::future::poll_fn(|cx| {
                let poll = pending_ready_service.poll_ready(cx);
                if poll.is_pending()
                    && let Some(ready_pending_tx) = ready_pending_tx.take()
                {
                    let _ = ready_pending_tx.send(());
                }
                poll
            })
            .await
        });

        let mut pending_pipeline_service = first.clone();
        let (pipeline_pending_tx, pipeline_pending_rx) = oneshot::channel();
        let pending_pipeline_task = tokio::spawn(async move {
            let pending_pipeline = pending_pipeline_service.call_pipeline(vec![Frame::Integer(3)]);
            tokio::pin!(pending_pipeline);
            let mut pipeline_pending_tx = Some(pipeline_pending_tx);
            futures::future::poll_fn(|cx| {
                let poll = pending_pipeline.as_mut().poll(cx);
                if poll.is_pending()
                    && let Some(pipeline_pending_tx) = pipeline_pending_tx.take()
                {
                    let _ = pipeline_pending_tx.send(());
                }
                poll
            })
            .await
        });

        ready_pending_rx
            .await
            .expect("poll_ready completed before the queue was released");
        pipeline_pending_rx
            .await
            .expect("call_pipeline completed before the queue was released");

        let shutdown_task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { shutdown.shutdown().await }
        });
        while !shutdown.is_shutdown_requested() {
            tokio::task::yield_now().await;
        }

        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), pending_ready_task)
                .await
                .expect("pending poll_ready was not woken by shutdown")
                .unwrap(),
            Err(RedisError::ConnectionClosed)
        ));
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), pending_pipeline_task)
                .await
                .expect("pending call_pipeline was not woken by shutdown")
                .unwrap(),
            Err(RedisError::ConnectionClosed)
        ));

        let mut new_pipeline_service = first.clone();
        assert!(matches!(
            tokio::time::timeout(
                Duration::from_secs(1),
                new_pipeline_service.call_pipeline(vec![Frame::Integer(4)]),
            )
            .await
            .expect("a new call_pipeline blocked after shutdown"),
            Err(RedisError::ConnectionClosed)
        ));
        assert!(
            !shutdown_task.is_finished(),
            "shutdown returned before accepted work drained"
        );

        release_first_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), shutdown_task)
            .await
            .expect("shutdown did not finish after accepted work drained")
            .unwrap();
        assert_eq!(first_response.await.unwrap(), Frame::Integer(1));
        assert_eq!(second_response.await.unwrap(), Frame::Integer(2));

        drop(first);
        drop(second);
        drop(new_pipeline_service);
        drop(shutdown);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn final_shutdown_closes_an_idle_worker_with_a_retained_sender() {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut byte = [0_u8; 1];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        });

        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream));
        let service = AutoPipelineService::new(conn, AutoPipelineConfig::default());

        // Model a sender retained by an already-returned future or adapter.
        // Final public-handle shutdown must wake the idle worker independently
        // of sender count and close the receiver against any late work.
        let retained_sender = service.tx.clone();
        tokio::time::timeout(Duration::from_secs(1), service.shutdown())
            .await
            .expect("final shutdown must wake an idle worker");
        assert!(retained_sender.is_closed());
        drop(retained_sender);

        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .expect("worker shutdown must close its Redis connection")
            .unwrap();
    }

    #[tokio::test]
    async fn shutdown_last_clone_awaits_worker() {
        // Create a service whose worker exits immediately (no connection, no
        // requests -- the channel closes as soon as tx is dropped).
        let (tx, rx) = mpsc::channel::<WorkerRequest>(1);
        let handle = tokio::spawn(async move {
            // Simulate a worker that drains and exits when the channel closes.
            let mut rx = rx;
            while rx.recv().await.is_some() {}
        });
        let svc = make_test_svc(tx, handle, false);

        // shutdown() on the sole instance should drop tx, succeed in
        // Arc::try_unwrap, and await the worker to completion.
        svc.shutdown().await;
        // If we reach here the worker has exited cleanly.
    }

    #[tokio::test]
    async fn shutdown_publishes_one_intentional_disconnect() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _stream = stream;
            futures::future::pending::<()>().await;
        });
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let conn = RedisConnection::from_stream(redis_tower_core::RedisStream::Tcp(stream));
        let events = ConnectionEventBus::new(4);
        let mut event_stream = events.subscribe();
        let service =
            AutoPipelineService::new_with_events(conn, AutoPipelineConfig::default(), events);
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Connected
        );

        service.shutdown().await;
        assert_eq!(
            event_stream.recv().await.unwrap(),
            ConnectionEvent::Disconnected {
                reason: ConnectionDisconnectReason::Shutdown,
            }
        );

        server.abort();
    }

    #[tokio::test]
    async fn shutdown_non_last_clone_returns_immediately() {
        // When another clone is alive, Arc::try_unwrap fails and shutdown()
        // returns immediately without awaiting the worker.
        let (tx, _rx) = mpsc::channel::<WorkerRequest>(1);
        // Spawn a worker that never exits on its own.
        let handle = tokio::spawn(futures::future::pending::<()>());
        let svc = make_test_svc(tx, handle, false);

        // Keep a second clone alive so Arc::try_unwrap will fail.
        let _clone = svc.clone();

        // shutdown() on this clone should return immediately (not hang).
        svc.shutdown().await;

        // _clone still holds the Arc; worker is still running.
        // Drop the clone to let the worker task get cleaned up.
    }

    #[tokio::test]
    async fn is_alive_tracks_worker_exit() {
        // A running worker reports alive.
        let (tx, _rx) = mpsc::channel::<WorkerRequest>(1);
        let alive = make_test_svc(tx, tokio::spawn(futures::future::pending::<()>()), false);
        assert!(alive.is_alive());

        // A worker that has returned reports not-alive once the task finishes.
        let (tx2, _rx2) = mpsc::channel::<WorkerRequest>(1);
        let dead = make_test_svc(tx2, tokio::spawn(async {}), false);
        // Let the empty worker task complete before checking.
        for _ in 0..10 {
            if !dead.is_alive() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!dead.is_alive());
    }

    #[tokio::test]
    async fn queue_full_returns_queue_full_error() {
        // Fill the channel (capacity 1), then verify the next call returns QueueFull.
        let (tx, _rx) = mpsc::channel::<WorkerRequest>(1);
        // Fill the one slot without receiving.
        let (dummy_tx, _dummy_rx) = oneshot::channel();
        tx.try_send(WorkerRequest::Single {
            frame: Frame::SimpleString(b"PING"[..].into()),
            response_tx: dummy_tx,
        })
        .unwrap();

        let mut svc = make_test_svc(tx, tokio::spawn(async {}), true);

        let frame = Frame::SimpleString(b"PING"[..].into());
        let err = svc.call(frame).await.unwrap_err();
        assert!(
            matches!(err, RedisError::QueueFull),
            "expected QueueFull, got {err:?}"
        );
    }

    #[tokio::test]
    async fn backpressure_poll_ready_pends_when_full() {
        // Default (back-pressure) mode: a full queue makes poll_ready pend
        // rather than returning QueueFull.
        let (tx, _rx) = mpsc::channel::<WorkerRequest>(1);
        // Occupy the single slot without draining it.
        let (dummy_tx, _dummy_rx) = oneshot::channel();
        tx.try_send(WorkerRequest::Single {
            frame: Frame::SimpleString(b"PING"[..].into()),
            response_tx: dummy_tx,
        })
        .unwrap();

        let mut svc = make_test_svc(tx, tokio::spawn(async {}), false);
        let pending = std::future::poll_fn(|cx| Poll::Ready(svc.poll_ready(cx).is_pending())).await;
        assert!(
            pending,
            "poll_ready must pend (back-pressure) when the queue is full"
        );
    }

    #[tokio::test]
    async fn reserved_pipeline_consumes_poll_ready_slot_as_one_request() {
        let (tx, mut rx) = mpsc::channel::<WorkerRequest>(1);
        let mut svc = make_test_svc(tx, tokio::spawn(async {}), false);

        futures::future::poll_fn(|cx| svc.poll_ready(cx))
            .await
            .unwrap();

        let frames = vec![
            Frame::SimpleString(b"CLIENT CACHING YES"[..].into()),
            Frame::SimpleString(b"GET key"[..].into()),
        ];
        let response = svc.call_reserved_pipeline(frames.clone());

        let request = rx.recv().await.expect("reserved request should be queued");
        match request {
            WorkerRequest::Multi {
                frames: actual,
                response_tx,
            } => {
                assert_eq!(actual, frames);
                response_tx
                    .send(Ok(vec![
                        Frame::SimpleString(b"OK"[..].into()),
                        Frame::BulkString(Some(b"value"[..].into())),
                    ]))
                    .unwrap();
            }
            WorkerRequest::Single { .. } => panic!("reserved pipeline was split into a single"),
        }

        assert_eq!(response.await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn local_response_can_release_poll_ready_reservation() {
        let (tx, _rx) = mpsc::channel::<WorkerRequest>(1);
        let mut svc = make_test_svc(tx.clone(), tokio::spawn(async {}), false);

        assert_eq!(tx.capacity(), 1);
        futures::future::poll_fn(|cx| svc.poll_ready(cx))
            .await
            .unwrap();
        assert_eq!(tx.capacity(), 0, "poll_ready should reserve capacity");

        svc.release_reservation();
        assert_eq!(
            tx.capacity(),
            1,
            "a locally satisfied request must restore queue capacity"
        );
    }

    #[tokio::test]
    async fn backpressure_poll_ready_errors_when_closed() {
        // A closed channel surfaces as a (retryable) connection error from
        // poll_ready in back-pressure mode -- not a pend.
        let (tx, rx) = mpsc::channel::<WorkerRequest>(1);
        drop(rx);
        let mut svc = make_test_svc(tx, tokio::spawn(async {}), false);
        let ready = std::future::poll_fn(|cx| svc.poll_ready(cx)).await;
        let err = ready.unwrap_err();
        assert!(
            err.is_retryable(),
            "closed-channel error should be retryable"
        );
    }

    #[tokio::test]
    async fn queue_full_not_retryable() {
        assert!(!RedisError::QueueFull.is_retryable());
    }

    #[tokio::test]
    async fn queue_full_not_connection_error() {
        assert!(!RedisError::QueueFull.is_connection_error());
    }

    #[test]
    fn config_queue_capacity_default() {
        let config = AutoPipelineConfig::default();
        assert_eq!(config.queue_capacity, 1024);
    }

    #[tokio::test]
    async fn queue_depth_zero_when_empty() {
        // A fresh channel with nothing sent should report depth 0.
        let (tx, _rx) = mpsc::channel::<WorkerRequest>(64);
        let svc = make_test_svc(tx, tokio::spawn(async {}), false);
        assert_eq!(svc.queue_depth(), 0);
    }

    #[tokio::test]
    async fn queue_depth_increases_with_pending_requests() {
        // With no receiver draining, each enqueued request raises the depth.
        let (tx, _rx) = mpsc::channel::<WorkerRequest>(10);
        let svc = make_test_svc(tx.clone(), tokio::spawn(async {}), false);

        assert_eq!(svc.queue_depth(), 0);

        // Manually enqueue a request to simulate a queued, unconsumed item.
        let (dummy_tx, _dummy_rx) = oneshot::channel();
        tx.try_send(WorkerRequest::Single {
            frame: Frame::SimpleString(b"PING"[..].into()),
            response_tx: dummy_tx,
        })
        .unwrap();

        assert_eq!(svc.queue_depth(), 1);
    }
}
