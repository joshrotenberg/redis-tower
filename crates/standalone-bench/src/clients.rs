//! Unified client adapters for the standalone Redis comparison.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use fred::prelude::{Builder as FredBuilder, ClientLike, Config as FredConfig, KeysInterface};
use hdrhistogram::Histogram;
use redis_tower::commands::{Get as TGet, Set as TSet};
use redis_tower::{MultiplexedClient, Pipeline, RedisClient, RedisConnection};

use crate::runner::{WorkerHandle, WorkerResult, Workload, new_histogram, record_latency};

const MAX_FAILURE_DIAGNOSTICS: u64 = 8;

#[allow(clippy::enum_variant_names)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientKind {
    RedisTower,
    RedisTowerMux,
    RedisRsSync,
    RedisRsAsync,
    RedisRsManager,
    Fred,
}

impl ClientKind {
    pub const DEFAULTS: [Self; 6] = [
        Self::RedisTower,
        Self::RedisTowerMux,
        Self::RedisRsSync,
        Self::RedisRsAsync,
        Self::RedisRsManager,
        Self::Fred,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::RedisTower => "redis-tower",
            Self::RedisTowerMux => "redis-tower-mux",
            Self::RedisRsSync => "redis-rs-sync",
            Self::RedisRsAsync => "redis-rs-async",
            Self::RedisRsManager => "redis-rs-manager",
            Self::Fred => "fred",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "redis-tower" | "tower" => Some(Self::RedisTower),
            "redis-tower-mux" | "tower-mux" | "mux" => Some(Self::RedisTowerMux),
            "redis-rs-sync" | "redis-sync" => Some(Self::RedisRsSync),
            "redis-rs-async" | "redis-async" => Some(Self::RedisRsAsync),
            "redis-rs-manager" | "redis-manager" | "manager" => Some(Self::RedisRsManager),
            "fred" => Some(Self::Fred),
            _ => None,
        }
    }
}

pub enum Client {
    Tower(RedisClient, String),
    TowerMux(MultiplexedClient),
    RedisRsSync(redis::Client),
    RedisRsAsync(redis::aio::MultiplexedConnection),
    RedisRsManager(redis::aio::ConnectionManager),
    Fred(fred::clients::Client),
}

impl Client {
    pub fn kind(&self) -> ClientKind {
        match self {
            Self::Tower(..) => ClientKind::RedisTower,
            Self::TowerMux(_) => ClientKind::RedisTowerMux,
            Self::RedisRsSync(_) => ClientKind::RedisRsSync,
            Self::RedisRsAsync(_) => ClientKind::RedisRsAsync,
            Self::RedisRsManager(_) => ClientKind::RedisRsManager,
            Self::Fred(_) => ClientKind::Fred,
        }
    }

    pub async fn connect(kind: ClientKind, addr: &str) -> Result<Self, String> {
        let url = format!("redis://{addr}/");
        match kind {
            ClientKind::RedisTower => RedisClient::connect(addr)
                .await
                .map(|client| Self::Tower(client, addr.to_owned()))
                .map_err(|error| error.to_string()),
            ClientKind::RedisTowerMux => MultiplexedClient::connect(addr)
                .await
                .map(Self::TowerMux)
                .map_err(|error| error.to_string()),
            ClientKind::RedisRsSync => redis::Client::open(url)
                .map(Self::RedisRsSync)
                .map_err(|error| error.to_string()),
            ClientKind::RedisRsAsync => {
                let client = redis::Client::open(url).map_err(|error| error.to_string())?;
                // The redis-rs default is 500 ms. At 128-way concurrency over
                // one multiplexed connection, 100 KiB replies can legitimately
                // queue longer than that. Disable the client-specific timeout
                // so every adapter measures completed operations consistently.
                let config = redis::AsyncConnectionConfig::new().set_response_timeout(None);
                let connection = client
                    .get_multiplexed_async_connection_with_config(&config)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(Self::RedisRsAsync(connection))
            }
            ClientKind::RedisRsManager => {
                let client = redis::Client::open(url).map_err(|error| error.to_string())?;
                let config = redis::aio::ConnectionManagerConfig::new().set_response_timeout(None);
                let manager = redis::aio::ConnectionManager::new_with_config(client, config)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(Self::RedisRsManager(manager))
            }
            ClientKind::Fred => {
                let config =
                    FredConfig::from_url_centralized(&url).map_err(|error| error.to_string())?;
                let client = FredBuilder::from_config(config)
                    .build()
                    .map_err(|error| error.to_string())?;
                client.init().await.map_err(|error| error.to_string())?;
                Ok(Self::Fred(client))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn spawn_workers(
        &self,
        concurrency: usize,
        workload: Workload,
        payload_bytes: usize,
        pipeline_commands: usize,
        stop: Arc<AtomicBool>,
        batches: Arc<AtomicU64>,
        errors: Arc<AtomicU64>,
        warmup_deadline: Instant,
    ) -> Vec<WorkerHandle> {
        let mut handles = Vec::with_capacity(concurrency);
        let payload: Arc<str> = Arc::from("x".repeat(payload_bytes));
        match self {
            Self::Tower(client, addr) => {
                for worker_id in 0..concurrency {
                    let client = client.clone();
                    let addr = addr.clone();
                    let context = WorkerContext::new(
                        worker_id,
                        workload,
                        payload.clone(),
                        pipeline_commands,
                        stop.clone(),
                        batches.clone(),
                        errors.clone(),
                        warmup_deadline,
                    );
                    handles.push(WorkerHandle::Async(tokio::spawn(async move {
                        tower_loop(client, addr, context).await
                    })));
                }
            }
            Self::TowerMux(client) => {
                for worker_id in 0..concurrency {
                    let client = client.clone();
                    let context = WorkerContext::new(
                        worker_id,
                        workload,
                        payload.clone(),
                        pipeline_commands,
                        stop.clone(),
                        batches.clone(),
                        errors.clone(),
                        warmup_deadline,
                    );
                    handles.push(WorkerHandle::Async(tokio::spawn(async move {
                        tower_mux_loop(client, context).await
                    })));
                }
            }
            Self::RedisRsAsync(client) => {
                for worker_id in 0..concurrency {
                    let client = client.clone();
                    let context = WorkerContext::new(
                        worker_id,
                        workload,
                        payload.clone(),
                        pipeline_commands,
                        stop.clone(),
                        batches.clone(),
                        errors.clone(),
                        warmup_deadline,
                    );
                    handles.push(WorkerHandle::Async(tokio::spawn(async move {
                        redis_rs_async_loop(client, context).await
                    })));
                }
            }
            Self::RedisRsManager(client) => {
                for worker_id in 0..concurrency {
                    let client = client.clone();
                    let context = WorkerContext::new(
                        worker_id,
                        workload,
                        payload.clone(),
                        pipeline_commands,
                        stop.clone(),
                        batches.clone(),
                        errors.clone(),
                        warmup_deadline,
                    );
                    handles.push(WorkerHandle::Async(tokio::spawn(async move {
                        redis_rs_manager_loop(client, context).await
                    })));
                }
            }
            Self::RedisRsSync(client) => {
                for worker_id in 0..concurrency {
                    let client = client.clone();
                    let context = WorkerContext::new(
                        worker_id,
                        workload,
                        payload.clone(),
                        pipeline_commands,
                        stop.clone(),
                        batches.clone(),
                        errors.clone(),
                        warmup_deadline,
                    );
                    handles.push(WorkerHandle::Thread(std::thread::spawn(move || {
                        redis_rs_sync_loop(client, context)
                    })));
                }
            }
            Self::Fred(client) => {
                for worker_id in 0..concurrency {
                    let client = client.clone();
                    let context = WorkerContext::new(
                        worker_id,
                        workload,
                        payload.clone(),
                        pipeline_commands,
                        stop.clone(),
                        batches.clone(),
                        errors.clone(),
                        warmup_deadline,
                    );
                    handles.push(WorkerHandle::Async(tokio::spawn(async move {
                        fred_loop(client, context).await
                    })));
                }
            }
        }
        handles
    }
}

struct WorkerContext {
    worker_id: usize,
    workload: Workload,
    payload: Arc<str>,
    pipeline_commands: usize,
    stop: Arc<AtomicBool>,
    batches: Arc<AtomicU64>,
    errors: Arc<AtomicU64>,
    warmup_deadline: Instant,
}

impl WorkerContext {
    #[allow(clippy::too_many_arguments)]
    fn new(
        worker_id: usize,
        workload: Workload,
        payload: Arc<str>,
        pipeline_commands: usize,
        stop: Arc<AtomicBool>,
        batches: Arc<AtomicU64>,
        errors: Arc<AtomicU64>,
        warmup_deadline: Instant,
    ) -> Self {
        Self {
            worker_id,
            workload,
            payload,
            pipeline_commands,
            stop,
            batches,
            errors,
            warmup_deadline,
        }
    }
}

fn next_key(sequence: u64) -> String {
    format!("bench:{}", sequence % 1024)
}

fn pipeline_key(worker_id: usize, index: usize) -> String {
    format!("bench:pipe:{worker_id}:{index}")
}

async fn tower_pipeline(
    connection: &mut impl redis_tower::PipelineExecutor,
    context: &WorkerContext,
) -> bool {
    let mut pipeline = Pipeline::new();
    for index in 0..context.pipeline_commands {
        // Unconditional SET must return +OK. The legacy parser also accepts
        // null and bulk replies for conditional SET and SET GET.
        pipeline = pipeline.push(
            TSet::new(
                pipeline_key(context.worker_id, index),
                context.payload.as_ref(),
            )
            .with_outcome(),
        );
    }
    // A completed round trip can still contain a rejected SET or a parse error.
    pipeline
        .execute(connection)
        .await
        .is_ok_and(|results| results.len() == context.pipeline_commands && !results.has_errors())
}

async fn tower_loop(client: RedisClient, addr: String, context: WorkerContext) -> WorkerResult {
    let mut histogram = new_histogram();
    let mut sequence = context.worker_id as u64;
    let mut pipeline_connection = if matches!(context.workload, Workload::Pipeline) {
        Some(RedisConnection::connect(&addr).await.map_err(|error| {
            format!(
                "redis-tower pipeline worker {} failed to connect: {error}",
                context.worker_id
            )
        })?)
    } else {
        None
    };
    while !context.stop.load(Ordering::Relaxed) {
        let key = next_key(sequence);
        sequence = sequence.wrapping_add(1);
        let started = Instant::now();
        let succeeded = match context.workload {
            Workload::Set => client
                .execute(TSet::new(&key, context.payload.as_ref()))
                .await
                .is_ok(),
            Workload::Get => matches!(
                client.execute(TGet::new(&key)).await,
                Ok(Some(value)) if value.as_ref() == context.payload.as_bytes()
            ),
            Workload::Pipeline => match pipeline_connection.as_mut() {
                Some(connection) => tower_pipeline(connection, &context).await,
                None => false,
            },
        };
        record_outcome(&mut histogram, &context, started, succeeded);
    }
    Ok(histogram)
}

async fn tower_mux_loop(client: MultiplexedClient, context: WorkerContext) -> WorkerResult {
    let mut histogram = new_histogram();
    let mut sequence = context.worker_id as u64;
    while !context.stop.load(Ordering::Relaxed) {
        let key = next_key(sequence);
        sequence = sequence.wrapping_add(1);
        let started = Instant::now();
        let succeeded = match context.workload {
            Workload::Set => client
                .execute(TSet::new(&key, context.payload.as_ref()))
                .await
                .is_ok(),
            Workload::Get => matches!(
                client.execute(TGet::new(&key)).await,
                Ok(Some(value)) if value.as_ref() == context.payload.as_bytes()
            ),
            Workload::Pipeline => {
                let operations = (0..context.pipeline_commands).map(|index| {
                    let client = client.clone();
                    let payload = context.payload.clone();
                    let key = pipeline_key(context.worker_id, index);
                    async move {
                        client
                            .execute(TSet::new(key, payload.as_ref()))
                            .await
                            .is_ok()
                    }
                });
                futures::future::join_all(operations)
                    .await
                    .into_iter()
                    .all(|succeeded| succeeded)
            }
        };
        record_outcome(&mut histogram, &context, started, succeeded);
    }
    Ok(histogram)
}

async fn redis_rs_async_loop(
    mut client: redis::aio::MultiplexedConnection,
    context: WorkerContext,
) -> WorkerResult {
    use redis::AsyncCommands;

    let mut histogram = new_histogram();
    let mut sequence = context.worker_id as u64;
    while !context.stop.load(Ordering::Relaxed) {
        let key = next_key(sequence);
        sequence = sequence.wrapping_add(1);
        let started = Instant::now();
        let outcome = match context.workload {
            Workload::Set => client
                .set::<_, _, ()>(&key, context.payload.as_ref())
                .await
                .map_err(|error| redis_error_detail("SET", &error)),
            Workload::Get => validate_redis_get(
                client.get::<_, Option<Vec<u8>>>(&key).await,
                context.payload.as_bytes(),
            ),
            Workload::Pipeline => {
                let mut pipeline = redis::Pipeline::new();
                for index in 0..context.pipeline_commands {
                    pipeline.set(
                        pipeline_key(context.worker_id, index),
                        context.payload.as_ref(),
                    );
                }
                pipeline
                    .query_async::<()>(&mut client)
                    .await
                    .map_err(|error| redis_error_detail("PIPELINE", &error))
            }
        };
        match outcome {
            Ok(()) => record_outcome(&mut histogram, &context, started, true),
            Err(detail) => record_failure(&context, "redis-rs-async", started, &key, &detail),
        }
    }
    Ok(histogram)
}

async fn redis_rs_manager_loop(
    mut client: redis::aio::ConnectionManager,
    context: WorkerContext,
) -> WorkerResult {
    use redis::AsyncCommands;

    let mut histogram = new_histogram();
    let mut sequence = context.worker_id as u64;
    while !context.stop.load(Ordering::Relaxed) {
        let key = next_key(sequence);
        sequence = sequence.wrapping_add(1);
        let started = Instant::now();
        let outcome = match context.workload {
            Workload::Set => client
                .set::<_, _, ()>(&key, context.payload.as_ref())
                .await
                .map_err(|error| redis_error_detail("SET", &error)),
            Workload::Get => validate_redis_get(
                client.get::<_, Option<Vec<u8>>>(&key).await,
                context.payload.as_bytes(),
            ),
            Workload::Pipeline => {
                let mut pipeline = redis::Pipeline::new();
                for index in 0..context.pipeline_commands {
                    pipeline.set(
                        pipeline_key(context.worker_id, index),
                        context.payload.as_ref(),
                    );
                }
                pipeline
                    .query_async::<()>(&mut client)
                    .await
                    .map_err(|error| redis_error_detail("PIPELINE", &error))
            }
        };
        match outcome {
            Ok(()) => record_outcome(&mut histogram, &context, started, true),
            Err(detail) => record_failure(&context, "redis-rs-manager", started, &key, &detail),
        }
    }
    Ok(histogram)
}

fn redis_rs_sync_loop(client: redis::Client, context: WorkerContext) -> WorkerResult {
    use redis::Commands;

    let mut histogram = new_histogram();
    let mut connection = match client.get_connection() {
        Ok(connection) => connection,
        Err(error) => {
            return Err(format!(
                "redis-rs sync worker {} failed to connect: {error}",
                context.worker_id
            ));
        }
    };
    let mut sequence = context.worker_id as u64;
    while !context.stop.load(Ordering::Relaxed) {
        let key = next_key(sequence);
        sequence = sequence.wrapping_add(1);
        let started = Instant::now();
        let succeeded = match context.workload {
            Workload::Set => connection
                .set::<_, _, ()>(&key, context.payload.as_ref())
                .is_ok(),
            Workload::Get => matches!(
                connection.get::<_, Option<Vec<u8>>>(&key),
                Ok(Some(value)) if value.as_slice() == context.payload.as_bytes()
            ),
            Workload::Pipeline => {
                let mut pipeline = redis::Pipeline::new();
                for index in 0..context.pipeline_commands {
                    pipeline.set(
                        pipeline_key(context.worker_id, index),
                        context.payload.as_ref(),
                    );
                }
                pipeline.exec(&mut connection).is_ok()
            }
        };
        record_outcome(&mut histogram, &context, started, succeeded);
    }
    Ok(histogram)
}

async fn fred_loop(client: fred::clients::Client, context: WorkerContext) -> WorkerResult {
    let mut histogram = new_histogram();
    let mut sequence = context.worker_id as u64;
    while !context.stop.load(Ordering::Relaxed) {
        let key = next_key(sequence);
        sequence = sequence.wrapping_add(1);
        let started = Instant::now();
        let succeeded = match context.workload {
            Workload::Set => client
                .set::<(), _, _>(&key, context.payload.as_ref(), None, None, false)
                .await
                .is_ok(),
            Workload::Get => matches!(
                client.get::<Option<String>, _>(&key).await,
                Ok(Some(value)) if value.as_bytes() == context.payload.as_bytes()
            ),
            Workload::Pipeline => fred_pipeline(&client, &context).await,
        };
        record_outcome(&mut histogram, &context, started, succeeded);
    }
    Ok(histogram)
}

async fn fred_pipeline(client: &fred::clients::Client, context: &WorkerContext) -> bool {
    let pipeline = client.pipeline();
    for index in 0..context.pipeline_commands {
        let queued = pipeline
            .set::<fred::types::Value, _, _>(
                pipeline_key(context.worker_id, index),
                context.payload.as_ref(),
                None,
                None,
                false,
            )
            .await;
        if queued.is_err() {
            return false;
        }
    }
    pipeline.all::<Vec<fred::types::Value>>().await.is_ok()
}

fn record_outcome(
    histogram: &mut Histogram<u64>,
    context: &WorkerContext,
    started: Instant,
    succeeded: bool,
) {
    if Instant::now() < context.warmup_deadline {
        return;
    }
    if succeeded {
        record_latency(histogram, started.elapsed());
        context.batches.fetch_add(1, Ordering::Relaxed);
    } else {
        context.errors.fetch_add(1, Ordering::Relaxed);
    }
}

fn record_failure(
    context: &WorkerContext,
    client: &str,
    started: Instant,
    key: &str,
    detail: &str,
) {
    if Instant::now() < context.warmup_deadline {
        return;
    }
    let error_index = context.errors.fetch_add(1, Ordering::Relaxed) + 1;
    if error_index <= MAX_FAILURE_DIAGNOSTICS {
        eprintln!(
            "{client} failure {error_index}: worker={} workload={:?} key={key:?} elapsed_us={} detail={detail}",
            context.worker_id,
            context.workload,
            started.elapsed().as_micros(),
        );
    }
}

fn validate_redis_get(
    result: redis::RedisResult<Option<Vec<u8>>>,
    expected: &[u8],
) -> Result<(), String> {
    match result {
        Ok(Some(value)) if value.as_slice() == expected => Ok(()),
        Ok(Some(value)) if value.len() != expected.len() => Err(format!(
            "GET returned {} bytes; expected {}",
            value.len(),
            expected.len()
        )),
        Ok(Some(_)) => Err("GET returned wrong content at the expected length".to_owned()),
        Ok(None) => Err("GET returned no value".to_owned()),
        Err(error) => Err(redis_error_detail("GET", &error)),
    }
}

fn redis_error_detail(operation: &str, error: &redis::RedisError) -> String {
    format!("{operation} redis error {:?}: {error}", error.kind())
}

/// Populate every benchmark key and fail on the first rejected write.
pub async fn prepopulate(addr: &str, payload: &str) -> Result<(), String> {
    let client = RedisClient::connect(addr)
        .await
        .map_err(|error| format!("prepopulate connect failed: {error}"))?;
    for sequence in 0..1024u64 {
        let key = next_key(sequence);
        client
            .execute(TSet::new(&key, payload))
            .await
            .map_err(|error| format!("prepopulate SET {key} failed: {error}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tower_pipeline_counts_only_complete_successful_batches() {
        use redis_tower_core::{Frame, RedisError};

        struct Replies(Result<Vec<Frame>, RedisError>);

        impl redis_tower::PipelineExecutor for Replies {
            async fn execute_pipeline(
                &mut self,
                frames: Vec<Frame>,
            ) -> Result<Vec<Frame>, RedisError> {
                assert_eq!(frames.len(), 2);
                std::mem::replace(&mut self.0, Err(RedisError::ConnectionClosed))
            }
        }

        let context = WorkerContext::new(
            0,
            Workload::Pipeline,
            Arc::from("v"),
            2,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Instant::now(),
        );
        let mut histogram = new_histogram();
        let ok = || Frame::SimpleString("OK".into());
        let rejected = || Frame::Error("OOM command not allowed".into());
        for (reply, expected) in [
            (Ok(vec![ok(), ok()]), true),
            (Ok(vec![ok(), rejected()]), false),
            (Ok(vec![rejected(), rejected()]), false),
            (Ok(vec![Frame::Integer(1), ok()]), false),
            (Ok(vec![Frame::Null, ok()]), false),
            (Ok(vec![Frame::BulkString(Some("OK".into())), ok()]), false),
            (Ok(vec![ok()]), false),
            (Err(RedisError::ConnectionClosed), false),
        ] {
            let started = Instant::now();
            let succeeded = tower_pipeline(&mut Replies(reply), &context).await;
            assert_eq!(succeeded, expected);
            record_outcome(&mut histogram, &context, started, succeeded);
        }
        assert_eq!(context.batches.load(Ordering::Relaxed), 1);
        assert_eq!(context.errors.load(Ordering::Relaxed), 7);
        assert_eq!(histogram.len(), 1);
    }

    /// Exercise the real workers, not just a standalone validation helper.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires redis-server and redis-cli on PATH"]
    async fn live_get_payload_integrity_all_adapters() {
        use crate::runner::{BenchConfig, run};
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let lease = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = lease.local_addr().unwrap().port();
        drop(lease);
        let server = redis_server_wrapper::RedisServer::new()
            .redis_server_bin("redis-server")
            .no_stack_modules()
            .dir(directory.path())
            .port(port)
            .start()
            .await
            .unwrap();
        let expected = "x".repeat(64);
        // Only the final byte differs: a prefix/length check is insufficient.
        let corrupt = format!("{}y", "x".repeat(63));
        let mut failures = Vec::new();
        for (payload, valid) in [(&corrupt, false), (&expected, true)] {
            prepopulate(&server.addr(), payload).await.unwrap();
            for kind in ClientKind::DEFAULTS {
                let client = Client::connect(kind, &server.addr()).await.unwrap();
                let report = run(
                    client,
                    BenchConfig {
                        duration: Duration::from_millis(250),
                        warmup: Duration::ZERO,
                        concurrency: 1,
                        workload: Workload::Get,
                        payload_bytes: expected.len(),
                        pipeline_commands: 1,
                    },
                )
                .await
                .unwrap();
                let accounted = if valid {
                    report.errors == 0 && report.total_commands > 0 && report.p50_us > 0.0
                } else {
                    report.errors > 0
                        && report.total_batches == 0
                        && report.total_commands == 0
                        && report.commands_per_sec == 0.0
                        && report.p50_us == 0.0
                        && report.p90_us == 0.0
                        && report.p99_us == 0.0
                        && report.p999_us == 0.0
                        && report.max_us == 0.0
                };
                if !accounted {
                    failures.push(format!("{} valid={valid}: {report:?}", kind.as_str()));
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
        // Drop the owned process before its isolated directory.
        drop(server);
    }

    #[test]
    fn client_aliases_parse() {
        assert_eq!(ClientKind::parse("fred"), Some(ClientKind::Fred));
        assert_eq!(
            ClientKind::parse("manager"),
            Some(ClientKind::RedisRsManager)
        );
        assert_eq!(ClientKind::parse("unknown"), None);
    }

    #[test]
    fn stable_client_ids_round_trip() {
        for kind in ClientKind::DEFAULTS {
            assert_eq!(ClientKind::parse(kind.as_str()), Some(kind));
        }
    }

    #[test]
    fn redis_get_validation_distinguishes_missing_and_wrong_length_values() {
        let expected = b"xxxx";
        assert!(validate_redis_get(Ok(Some(expected.to_vec())), expected).is_ok());
        assert_eq!(
            validate_redis_get(Ok(None), expected).unwrap_err(),
            "GET returned no value"
        );
        assert_eq!(
            validate_redis_get(Ok(Some(vec![0; 3])), expected).unwrap_err(),
            "GET returned 3 bytes; expected 4"
        );
    }

    #[test]
    fn redis_get_validation_checks_every_byte_and_preserves_read_errors() {
        let expected = [0, 128, 255, 42];
        assert!(validate_redis_get(Ok(Some(expected.to_vec())), &expected).is_ok());
        for index in 0..expected.len() {
            let mut corrupt = expected;
            corrupt[index] ^= 1;
            assert_eq!(
                validate_redis_get(Ok(Some(corrupt.to_vec())), &expected).unwrap_err(),
                "GET returned wrong content at the expected length"
            );
        }
        assert!(validate_redis_get(Ok(Some(Vec::new())), b"").is_ok());
        let error = redis::RedisError::from(std::io::Error::other("fixture error"));
        let detail = validate_redis_get(Err(error), &expected).unwrap_err();
        assert!(detail.starts_with("GET redis error Io:"), "{detail}");
        assert!(detail.contains("fixture error"), "{detail}");
    }
}
