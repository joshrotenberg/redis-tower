//! A Tower-native Redis client for Rust with typed commands, composable
//! middleware, and complete Redis Stack coverage.
//!
//! Every connection is a `tower::Service`. Commands are typed request/response
//! pairs with compile-time safety. Resilience, caching, and observability are
//! composed via standard Tower layers.
//!
//! # Quick Start
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{MultiplexedClient, commands::*};
//!
//! // MultiplexedClient is the recommended default: one auto-pipelined
//! // connection, cheap to clone and share across tasks.
//! let client = MultiplexedClient::connect("127.0.0.1:6379").await?;
//! client.execute(Set::new("key", "value")).await?;
//! let val: Option<bytes::Bytes> = client.execute(Get::new("key")).await?;
//! # let _ = val;
//! # Ok(())
//! # }
//! ```
//!
//! # Choosing a client
//!
//! | Client | When to use |
//! |--------|-------------|
//! | [`MultiplexedClient`] | **The default.** One connection, concurrent commands auto-pipelined; cheap to `clone` and share across tasks. |
//! | [`CachedMultiplexedClient`] | Cloneable standalone client-side caching: local hits, auto-pipelined misses, and owned RESP3 invalidation tracking. |
//! | [`RedisConnection`] | A single exclusive connection (`&mut self`), or as a building block for the others. |
//! | [`RedisClient`] | `Arc<Mutex<RedisConnection>>` -- a simple shared handle, but it serializes commands through one lock (lower throughput than `MultiplexedClient`). |
//! | [`ResilientRedisClient`] | A shared handle with automatic reconnection and exponential backoff, for long-running services. |
//! | [`ConnectionPool`] | N connections with configurable [`DispatchStrategy`] -- use for blocking commands (`BLPOP`) or CPU-bound reply parsing, where one multiplexed connection would head-of-line block. |
//! | `MultiplexedClusterClient` (`redis-tower-cluster`) | Redis Cluster, high concurrency. |
//! | `MultiplexedSentinelClient` (`redis-tower-sentinel`) | Sentinel-managed failover, high concurrency. |
//! | `SyncClient` (`redis-tower-sync`) | Blocking (non-`async`) contexts. |
//!
//! Reach for `RedisClient` only when you specifically want serialized,
//! exclusive access; for most workloads `MultiplexedClient` is both simpler and
//! faster. A naive benchmark of `RedisClient` will under-report throughput
//! because every command waits on the mutex.
//!
//! # Commands
//!
//! The [`commands`] module contains 488+ typed command structs spanning core
//! Redis and feature-gated Redis Stack modules. Each command implements the
//! [`Command`] trait, which defines serialization to a RESP [`Frame`] via
//! `to_frame()` and response parsing via `parse_response()`.
//!
//! Commands with optional parameters use builder methods:
//!
//! ```no_run
//! # fn example() {
//! use redis_tower::commands::*;
//!
//! let cmd = Set::new("key", "value").ex(60).nx();
//! let cmd = ZAdd::new("leaderboard").member(100.0, "alice").member(200.0, "bob");
//! # let _ = cmd;
//! # }
//! ```
//!
//! Browse the concrete categories through [`commands::strings`],
//! [`commands::hashes`], [`commands::streams`], [`commands::transaction`],
//! [`commands::raw`], and the feature-gated module pages under [`commands`].
//! The [command cookbook] connects those builders to response shapes, client
//! choice, blocking/session ownership, and topology constraints.
//!
//! [command cookbook]: https://github.com/joshrotenberg/redis-tower/blob/main/docs/COMMAND-COOKBOOK.md
//!
//! Redis keys and application data are byte strings, not necessarily UTF-8.
//! Typed builders accept `&str`, `String`, byte slices, `Vec<u8>`, and
//! [`bytes::Bytes`] through [`commands::CommandArg`] wherever Redis treats an
//! argument as opaque. Structured grammar such as JSONPath, Search queries,
//! stream IDs, addresses, and numeric options remains strongly typed.
//!
//! Use [`RedisValueExt::parse_into`] for ergonomic type conversion from
//! command responses:
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{RedisClient, RedisValueExt, commands::*};
//!
//! let client = RedisClient::connect("127.0.0.1:6379").await?;
//! client.execute(Set::new("counter", "42")).await?;
//! let raw = client.execute(Get::new("counter")).await?;
//! let count: i64 = raw.parse_into()?;
//! # let _ = count;
//! # Ok(())
//! # }
//! ```
//!
//! # Middleware
//!
//! Middleware composes at the *frame* altitude. [`FrameService`] is the
//! `tower::Service<Frame>` at the bottom of the stack, so any Tower layer that
//! speaks `Frame` stacks on top of it. redis-tower also ships built-in layers:
//!
//! - [`TracingLayer`] -- emits tracing spans for each command.
//! - [`MetricsLayer`] -- records command latency and counts via a pluggable
//!   [`MetricsRecorder`].
//! - [`CacheLayer`] / [`CacheService`] -- client-side frame caching with
//!   owned invalidation lifecycle options.
//! - [`ReconnectService`] -- automatic reconnection with configurable backoff.
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use tower::ServiceBuilder;
//! use tower::timeout::TimeoutLayer;
//! use tower::buffer::BufferLayer;
//! use redis_tower::{Frame, FrameService, TracingLayer};
//!
//! let conn = FrameService::connect("127.0.0.1:6379").await?;
//! let svc = ServiceBuilder::new()
//!     .layer(BufferLayer::<Frame>::new(64))
//!     .layer(TimeoutLayer::new(std::time::Duration::from_secs(5)))
//!     .layer(TracingLayer::new())
//!     .service(conn);
//! # let _ = svc;
//! # Ok(())
//! # }
//! ```
//!
//! Layers like `BufferLayer` and `TimeoutLayer` box their error type, so a
//! stack that includes them no longer meets [`CommandAdapter`]'s
//! `Error = RedisError` bound. Keep such layers outside the adapter, or stick
//! to layers that preserve [`RedisError`] when you want typed commands on top
//! (see the next section).
//!
//! # Resilience
//!
//! Redis-aware circuit breaking is backed by `tower-resilience`, and automatic
//! reconnection with exponential backoff is built in via
//! [`ResilientRedisClient`]. The high-level clients expose a consuming
//! `with_circuit_breaker` option:
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use std::time::Duration;
//!
//! use redis_tower::{
//!     MultiplexedClient, RedisCircuitBreakerConfig,
//! };
//!
//! let client = MultiplexedClient::connect("127.0.0.1:6379")
//!     .await?
//!     .with_circuit_breaker(RedisCircuitBreakerConfig {
//!     failure_threshold: 5,
//!     recovery_probe_interval: Duration::from_secs(30),
//! });
//!
//! let handle = client.circuit_breaker_handle();
//! assert_eq!(handle.health_status(), "healthy");
//! # Ok(())
//! # }
//! ```
//!
//! The breaker counts connection, connect-timeout, and command-timeout errors,
//! while ignoring Redis command errors such as `WRONGTYPE`. For
//! process-local fault-tolerance primitives this crate does not ship -- rate
//! limiting and bulkhead isolation -- the
//! [tower-resilience](https://crates.io/crates/tower-resilience) crate family
//! provides layers that compose into the same builder. The companion
//! `redis-tower-primitives` crate provides fenced locks, leader election,
//! expirable semaphores, countdown latches, delayed queues, block-allocated
//! IDs, and a Redis-time GCRA limiter.
//!
//! [`RedisError::is_retryable`] classifies which errors are worth retrying
//! (transient connection errors) versus command errors like WRONGTYPE that are
//! not. Pair it with [`ResilientRedisClient`] for idempotent-aware
//! reconnection.
//!
//! # Auto-Pipelining
//!
//! [`AutoPipelineService`] collects concurrent requests from multiple tasks
//! and sends them as a single Redis pipeline, returning individual responses
//! to each caller. Configure batch size and window via
//! [`AutoPipelineConfig`].
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{AutoPipelineService, AutoPipelineConfig, CommandAdapter, RedisConnection};
//! use redis_tower::commands::*;
//! use tower::Service;
//!
//! let conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let pipeline = AutoPipelineService::new(conn, AutoPipelineConfig::default());
//! let shutdown = pipeline.shutdown_handle();
//! let mut svc = CommandAdapter::new(pipeline);
//! let val: Option<bytes::Bytes> = svc.call(Get::new("key")).await?;
//! # let _ = val;
//! drop(svc);
//! shutdown.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! # Pipeline and Transactions
//!
//! [`Pipeline`] batches multiple commands into a single roundtrip.
//! [`Transaction`] wraps commands in MULTI/EXEC with optional WATCH support
//! for optimistic locking. The [`transaction()`] helper drives the standard
//! WATCH/read/EXEC retry loop for you, re-running a closure until EXEC commits
//! or a retry cap is hit.
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{transaction, Pipeline, Transaction, RedisConnection};
//! use redis_tower::commands::{Get, Incr, Set};
//!
//! let mut conn = RedisConnection::connect("127.0.0.1:6379").await?;
//!
//! let pipelined = Pipeline::new()
//!     .push(Set::new("a", "1"))
//!     .push(Get::new("a"))
//!     .execute(&mut conn)
//!     .await?;
//!
//! let watched = Transaction::new()
//!     .watch(["key"])
//!     .push(Incr::new("key"))
//!     .execute(&mut conn)
//!     .await?;
//!
//! // Optimistic-locking retry loop: read inside the WATCH window, then EXEC,
//! // retrying automatically if another client touches `counter`.
//! let incremented = transaction(&mut conn, ["counter"], async |c| {
//!     let current: i64 = match c.execute(Get::new("counter")).await? {
//!         Some(bytes) => String::from_utf8_lossy(&bytes).parse().unwrap_or(0),
//!         None => 0,
//!     };
//!     Ok(Transaction::new().push(Set::new("counter", (current + 1).to_string())))
//! })
//! .await?;
//! # let _ = (pipelined, watched, incremented);
//! # Ok(())
//! # }
//! ```
//!
//! # Pub/Sub
//!
//! [`PubSubConnection`] provides a dedicated subscribe/publish interface.
//! Messages are delivered as a [`futures::Stream`] of [`PubSubMessage`]
//! values with channel and payload fields.
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! # use futures::StreamExt;
//! use redis_tower::{PubSubConnection, RedisConnection};
//!
//! let conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let mut pubsub = PubSubConnection::from_connection(conn)?;
//! pubsub.subscribe(&["events"]).await?;
//!
//! while let Some(msg) = pubsub.next().await {
//!     let msg = msg?;
//!     println!("{}: {:?}", msg.channel, msg.payload);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Command Monitoring
//!
//! [`MonitorStream`] consumes a dedicated [`RedisConnection`] and yields the
//! server's `MONITOR` feed as binary-safe [`MonitorEvent`] values. It polls the
//! connection directly without a background worker.
//!
//! `MONITOR` is a short-lived debugging tool, not production telemetry: Redis
//! must format and stream every eligible command to every monitor, and one
//! monitor can reduce server throughput substantially.
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{MonitorStream, RedisConnection};
//! use tokio_stream::StreamExt;
//!
//! let conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let mut events = MonitorStream::new(conn).await?;
//! while let Some(event) = events.next().await {
//!     let event = event?;
//!     println!("{:?} {:?}", event.command, event.arguments);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Streams
//!
//! [`StreamConsumer`] wraps XREADGROUP into a Rust [`futures::Stream`] with
//! consumer group management. With automatic acknowledgement enabled, polling
//! for the next item acknowledges the previous delivery; dropping the stream
//! first leaves it pending. Because that boundary cannot prove application
//! processing succeeded, this example uses manual acknowledgement on a separate
//! connection. Configure batch size, block timeout, and acknowledgement
//! behavior via [`ConsumerConfig`].
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{
//!     commands::XAck,
//!     consumer::{ConsumerConfig, StreamConsumer},
//!     RedisConnection,
//! };
//! use tokio_stream::StreamExt;
//!
//! let read_conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let mut ack_conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let consumer = StreamConsumer::new("my-group", "worker-1", ["my-stream"])
//!     .config(ConsumerConfig { batch_size: 20, auto_ack: false, ..Default::default() });
//!
//! let mut stream = std::pin::pin!(consumer.into_stream(read_conn));
//! while let Some(msg) = stream.next().await {
//!     let msg = msg?;
//!     println!("{}: {} fields", msg.id, msg.fields.len());
//!     ack_conn
//!         .execute(XAck::new(&msg.stream, "my-group", &msg.id))
//!         .await?;
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Scripting
//!
//! [`Script`] pre-computes the SHA1 digest at construction time and provides
//! an [`execute`](Script::execute) method that tries EVALSHA first, falling
//! back to EVAL on NOSCRIPT. This avoids sending the full script text on
//! every call.
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! # let mut conn = redis_tower::RedisConnection::connect("127.0.0.1:6379").await?;
//! use redis_tower::Script;
//!
//! let script = Script::new("return redis.call('GET', KEYS[1])");
//! let result = script.execute(&mut conn, &["mykey"], &[]).await?;
//! # let _ = result;
//! # Ok(())
//! # }
//! ```
//!
//! # JSON and Search APIs (serde feature)
//!
//! When the `serde` feature is enabled, two high-level APIs are available:
//!
//! - `Json` -- typed wrapper around RedisJSON commands with automatic
//!   serde serialization and deserialization.
//! - `Search` -- query builder for RediSearch with automatic result
//!   deserialization into user-defined types.
//!
//! ```no_run
//! # #[allow(deprecated)]
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! # let mut conn = redis_tower::RedisConnection::connect("127.0.0.1:6379").await?;
//! use redis_tower::Json;
//! use serde::{Serialize, Deserialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct User { name: String, age: u32 }
//!
//! let mut json = Json::new(&mut conn);
//! json.set("user:1", "$", &User { name: "Alice".into(), age: 30 }).await?;
//! let user: User = json.get("user:1", "$").await?;
//! # let _ = user;
//! # Ok(())
//! # }
//! ```
//!
//! # Feature Flags
//!
//! - `commands-stack` (default) -- all Redis Stack module commands
//! - `commands-json` -- RedisJSON commands
//! - `commands-search` -- RediSearch commands
//! - `commands-bloom` -- Bloom filter commands
//! - `commands-sketch` -- Count-Min Sketch commands
//! - `commands-tdigest` -- t-digest commands
//! - `commands-timeseries` -- TimeSeries commands
//! - `commands-vector-sets` -- Vector Set commands
//! - `metrics` -- [`metrics`](https://docs.rs/metrics)-facade recorder plus
//!   connection-pool and auto-pipeline stats exporters
//! - `serde` -- `Json` and `Search` high-level APIs
//! - `tls-native-tls` -- TLS via native-tls backend
//! - `tls-rustls` -- TLS via rustls backend
//!
//! # Crate Structure
//!
//! This is the facade crate. It re-exports types from the workspace:
//!
//! | Crate | Role |
//! |---|---|
//! | `redis-tower` | This facade: standalone clients, Tower middleware, pools, caching, scripting, streams, and transactions |
//! | `redis-tower-protocol` | RESP2/RESP3 frame types, codec, limits, and frame helpers |
//! | `redis-tower-core` | [`Command`], [`RedisConnection`], [`FrameService`], transport, URL parsing, and value conversion |
//! | `redis-tower-commands` | 450+ typed commands, re-exported here through [`commands`] |
//! | `redis-tower-client` | One URL-driven client enum for standalone, Cluster, and Sentinel |
//! | `redis-tower-cluster` | Cluster topology, slot routing, MOVED/ASK handling, replica reads, scans, and pipelines |
//! | `redis-tower-sentinel` | Sentinel discovery, replica reads, and failover-aware clients |
//! | `redis-tower-modules` | High-level JSON, Search, TimeSeries, probabilistic, and vector APIs |
//! | `redis-tower-primitives` | Fenced locks, leader election, semaphores, latches, delayed queues, IDs, and rate limits |
//! | `redis-tower-auth-aws` / `redis-tower-auth-azure` | Cloud credential providers for rotating authentication |
//! | `redis-tower-sync` | Blocking wrapper with an internal Tokio runtime |
//! | `redis-tower-test` | Mocks, reusable command tests, and a managed Cluster fixture |
//!
//! The [guide](https://github.com/joshrotenberg/redis-tower/tree/main/docs)
//! goes deeper on production tuning, caching, cloud authentication,
//! distributed-primitives failure semantics, migrations, and compatibility.

#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod auto_pipeline;
pub mod cache_layer;
mod cache_state;
pub mod caching;
pub mod circuit_breaker;
mod client;
pub mod command_adapter;
pub mod command_timeout;
pub mod consumer;
pub mod credentials;
mod executor;
pub mod maintenance;
pub mod metrics_layer;
pub mod monitor;
pub mod multiplexed;
pub mod pipeline;
pub mod pool;
pub mod pubsub;
pub mod read_routing;
pub mod reconnect;
pub mod reconnect_layer;
mod resilient;
pub mod retry;
pub mod scan_stream;
pub mod script;
mod shared_connection;
pub mod tracing_layer;
pub mod transaction;

/// Internal cache-coordination hooks shared with sibling workspace crates.
///
/// These are not part of the stable user-facing API. They are public because
/// Rust crate boundaries otherwise prevent the cluster client from reusing the
/// standalone cache's key extraction, invalidation, and race-safety logic.
#[doc(hidden)]
pub mod cache_support {
    pub use crate::cache_state::{
        CacheEpoch, command_may_mutate, extract_cache_entry, managed_cache_state_command,
        parse_invalidation,
    };
    pub use crate::caching::validate_cached_user_command;
}

/// Shared-connection command checks reused by sibling workspace clients.
///
/// Not part of the stable user-facing API; public only so the cluster and
/// Sentinel multiplexed clients reject the same commands as
/// [`MultiplexedClient`].
#[doc(hidden)]
pub mod shared_connection_support {
    pub use crate::shared_connection::{reject_blocking_command, validate_shared_batch};
}

#[cfg(feature = "serde")]
#[cfg_attr(docsrs, doc(cfg(feature = "serde")))]
pub mod json_api;
#[cfg(feature = "serde")]
#[cfg_attr(docsrs, doc(cfg(feature = "serde")))]
pub mod search_api;

pub use auto_pipeline::{
    AutoPipelineConfig, AutoPipelineService, AutoPipelineShutdownHandle, ShutdownOutcome,
};
pub use cache_layer::{CacheConfig, CacheLayer, CacheService, ReleaseReadiness};
pub use cache_state::{CacheState, CacheStatistics};
pub use caching::{CacheTrackingMode, CachedClient, CachedClientConfig};
#[allow(deprecated)]
pub use circuit_breaker::{CircuitBreakerConfig, CircuitBreakerLayer, CircuitBreakerService};
pub use circuit_breaker::{
    RedisCircuitBreakerClient, RedisCircuitBreakerConfig, RedisCircuitBreakerHandle,
    RedisCircuitBreakerLayer, RedisCircuitBreakerService, RedisCircuitMetrics, RedisCircuitState,
    redis_error_is_circuit_failure,
};
pub use client::RedisClient;
pub use command_adapter::CommandAdapter;
pub use command_timeout::{
    CommandTimeoutLayer, CommandTimeoutService, RequestDeadlineTimeoutLayer,
    RequestDeadlineTimeoutService,
};
pub use consumer::{ConsumerConfig, StreamConsumer, StreamMessage};
pub use credentials::{
    AuthenticatedConnection, CredentialConnectionFactory, CredentialProvider,
    CredentialReauthenticationHandle, CredentialUpdateStream, Credentials, RotatingAuthClient,
    SharedCredentialProvider, StaticCredentials, StreamingCredentialProvider,
    authenticate_with_refresh, is_auth_rejection, is_authentication_error,
    spawn_credential_reauthentication,
};
pub use executor::{ExecutorService, RedisExecutor};
pub use maintenance::{MaintenanceListenerHandle, MaintenanceNotificationKind};
pub use metrics_layer::{
    CacheEvent, ClusterRedirectKind, ClusterTopologyRefreshOutcome, MetricsLayer, MetricsRecorder,
    MetricsService,
};
#[cfg(feature = "metrics")]
#[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
pub use metrics_layer::{
    MetricsExporterHandle, MetricsFacadeRecorder, spawn_pool_stats_exporter,
    spawn_queue_depth_exporter,
};
pub use monitor::{MonitorEvent, MonitorStream};
pub use multiplexed::{CachedMultiplexedClient, MultiplexedClient};
pub use pipeline::{Pipeline, PipelineExecutor, PipelineResults};
pub use pool::{
    ConnectionPool, DispatchStrategy, HealthProbe, HealthProbeKind, HealthProbeResult,
    HealthProberConfig, HealthProberHandle, IdleReaperHandle, PingHealthProbe, PoolConfig,
    PoolHealthState, PoolStats, PooledConnection, RedisRole, ReplicationLagHealthProbe,
    RoleHealthProbe,
};
pub use pubsub::{
    BinaryPubSubConnection, BinaryPubSubMessage, KeyspaceEvent, KeyspaceEventStream, MessageKind,
    NotificationKind, PubSubConnection, PubSubMessage,
};
pub use read_routing::{
    AdaptiveReplicaRouting, AdaptiveReplicaRoutingBuilder, AdaptiveReplicaRoutingConfigError,
    FirstReplicaRouting, NodeAddr, RandomRouting, ReadPreference, ReadRoutingStrategy,
    ReplicaRoutingOutcome, RoundRobinRouting, is_readonly_command,
};
pub use reconnect::{
    ConnectionDisconnectReason, ConnectionEvent, ConnectionEventBus, ConnectionEventRecvError,
    ConnectionEventStream, DEFAULT_CONNECTION_EVENT_CAPACITY, ResilientConnection,
};
pub use reconnect_layer::ReconnectService;
pub use resilient::{OfflineQueueConfig, ResilientRedisClient};
pub use retry::{RetryClient, RetryLayer, RetryPolicy, RetryService};
pub use scan_stream::ScanStream;
pub use script::Script;
pub use tracing_layer::{TracingLayer, TracingService};
pub use transaction::{
    DEFAULT_TRANSACTION_RETRIES, Transaction, TransactionExecutor, TransactionResult, transaction,
    transaction_with_retries,
};

#[cfg(feature = "serde")]
#[cfg_attr(docsrs, doc(cfg(feature = "serde")))]
#[allow(deprecated)]
pub use json_api::Json;
#[cfg(feature = "serde")]
#[cfg_attr(docsrs, doc(cfg(feature = "serde")))]
#[allow(deprecated)]
pub use search_api::{Search, SearchDoc, SearchResults, SortDir};

// Re-export core types.
pub use redis_tower_core::{
    Command, ConnectionConfig, ConnectionSetup, DEFAULT_MAX_DEPTH, DEFAULT_MAX_FRAME_SIZE, Frame,
    FrameService, FromRedisBytes, KeepaliveConfig, PendingRedisConnection, ProtocolVersion,
    RedisConnection, RedisConvert, RedisError, RedisStream, RedisValueExt, RequestDeadline,
    RespCodec, RespLimits, WithDeadline,
};

// Re-export TLS config when a TLS backend is enabled.
#[cfg(any(feature = "tls-native-tls", feature = "tls-rustls"))]
pub use redis_tower_core::tls::TlsConfig;

/// All typed Redis command structs, re-exported from `redis-tower-commands`.
///
/// Import everything with `use redis_tower::commands::*` for convenient access
/// to the full command set including both core Redis and Redis Stack commands.
/// Browse category modules such as [`strings`](crate::commands::strings),
/// [`streams`](crate::commands::streams), and the feature-gated families for
/// overviews and representative examples; root imports remain supported.
pub mod commands {
    pub use redis_tower_commands::*;
}
