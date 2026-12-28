//! What does the gRPC face cost? The same GET and SET workload against the
//! same `redis-server`, through five paths:
//!
//! | Path | What sits between the caller and redis-tower |
//! |---|---|
//! | `direct` | nothing: `MultiplexedClient::execute` |
//! | `service` | protobuf and gRPC framing; the `Routes` tower service called in-process |
//! | `duplex` | the above plus HTTP/2 over `tokio::io::duplex` |
//! | `unix` | the above plus a Unix-domain socket |
//! | `tcp` | the above plus TCP loopback |
//!
//! ```sh
//! cargo bench --bench transports                 # starts redis-server on port 6522
//! cargo bench --bench transports -- --runs 7 --seq-ops 5000
//! REDIS_URL=redis://127.0.0.1:6379 cargo bench --bench transports
//! ```
//!
//! Everything runs in this one process, on one tokio runtime: the gRPC
//! servers, the clients and the measuring tasks share its worker threads,
//! and `redis-server` competes for the same cores. Read the ratios, and
//! their spread, before the absolute numbers.
//!
//! Without `--bench` (which `cargo bench` passes) this is a smoke pass, so
//! `cargo test --benches` checks that it still runs.

#[path = "../examples/support/transport.rs"]
mod transport;

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Instant;

use bytes::Bytes;
use redis_server_wrapper::RedisServer;
use redis_tower::commands::{Get, Info, Set};
use redis_tower::{MultiplexedClient, RedisExecutor};
use redis_tower_grpc::pb::strings_client::StringsClient;
use redis_tower_grpc::pb::{GetRequest, SetRequest};
use redis_tower_grpc::{Backend, routes};
use tonic::body::Body;
use tonic::client::GrpcService;
use tower::BoxError;

/// Distinct keys each workload cycles through.
const KEYS: usize = 64;
const PATHS: [&str; 5] = ["direct", "service", "duplex", "unix", "tcp"];

#[derive(Clone, Copy, Debug)]
struct Options {
    /// Full passes over every path and workload.
    runs: usize,
    /// Timed calls per sequential measurement.
    seq_ops: usize,
    /// Calls per concurrent measurement, split across the tasks.
    conc_ops: usize,
    /// Calls in flight in the concurrent measurement.
    concurrency: usize,
    /// Capacity of the in-memory pipe, each way.
    duplex_buffer: usize,
}

impl Options {
    fn parse() -> Result<Self, BoxError> {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let measuring = args.iter().any(|arg| arg == "--bench");
        let mut options = if measuring {
            Self {
                runs: 5,
                seq_ops: 3000,
                conc_ops: 19200,
                concurrency: 64,
                duplex_buffer: 64 * 1024,
            }
        } else {
            Self {
                runs: 1,
                seq_ops: 20,
                conc_ops: 64,
                concurrency: 8,
                duplex_buffer: 64 * 1024,
            }
        };
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            let field = match arg.as_str() {
                "--runs" => &mut options.runs,
                "--seq-ops" => &mut options.seq_ops,
                "--conc-ops" => &mut options.conc_ops,
                "--concurrency" => &mut options.concurrency,
                "--duplex-buffer" => &mut options.duplex_buffer,
                // `--bench` and whatever else cargo passes.
                _ => continue,
            };
            *field = args
                .next()
                .ok_or_else(|| format!("{arg} needs a value"))?
                .parse()?;
        }
        Ok(options)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Verb {
    Get,
    Set,
}

/// One row group of the results: a command and a value size.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Workload {
    verb: Verb,
    size: usize,
}

impl Workload {
    fn name(&self) -> String {
        let verb = match self.verb {
            Verb::Get => "GET",
            Verb::Set => "SET",
        };
        if self.size >= 1024 {
            format!("{verb} {} KiB", self.size / 1024)
        } else {
            format!("{verb} {} B", self.size)
        }
    }

    fn key(&self, n: usize) -> Bytes {
        Bytes::from(format!("bench:{}:{}", self.size, n % KEYS))
    }

    fn value(&self) -> Bytes {
        Bytes::from(vec![b'x'; self.size])
    }
}

/// Something that can run the workload's two commands.
trait Target: Clone + Send + 'static {
    /// GET `key` and return the value's length.
    fn get(&mut self, key: Bytes) -> impl Future<Output = usize> + Send;
    /// SET `key` to `value`.
    fn set(&mut self, key: Bytes, value: Bytes) -> impl Future<Output = ()> + Send;
}

impl Target for MultiplexedClient {
    async fn get(&mut self, key: Bytes) -> usize {
        let value = RedisExecutor::execute(self, Get::new(key)).await;
        value.expect("GET failed").map_or(0, |value| value.len())
    }

    async fn set(&mut self, key: Bytes, value: Bytes) {
        RedisExecutor::execute(self, Set::new(key, value))
            .await
            .expect("SET failed");
    }
}

impl<T> Target for StringsClient<T>
where
    T: GrpcService<Body> + Clone + Send + 'static,
    T::Error: Into<BoxError>,
    T::Future: Send,
    T::ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as http_body::Body>::Error: Into<BoxError> + Send,
{
    async fn get(&mut self, key: Bytes) -> usize {
        let reply = StringsClient::get(self, GetRequest { key }).await;
        let value = reply.expect("Strings.Get failed").into_inner().value;
        value.map_or(0, |value| value.len())
    }

    async fn set(&mut self, key: Bytes, value: Bytes) {
        let request = SetRequest {
            key,
            value,
            ..Default::default()
        };
        let reply = StringsClient::set(self, request).await;
        assert!(reply.expect("Strings.Set failed").into_inner().applied);
    }
}

async fn one<T: Target>(target: &mut T, workload: &Workload, value: &Bytes, n: usize) {
    match workload.verb {
        Verb::Get => {
            let len = target.get(workload.key(n)).await;
            assert_eq!(len, workload.size, "GET returned the wrong value");
        }
        Verb::Set => target.set(workload.key(n), value.clone()).await,
    }
}

/// One call in flight. Returns (p50, p99) in microseconds.
async fn sequential<T: Target>(mut target: T, workload: Workload, ops: usize) -> (f64, f64) {
    // On a worker thread, like the server tasks it talks to.
    tokio::spawn(async move {
        let value = workload.value();
        for n in 0..(ops / 10).max(8) {
            one(&mut target, &workload, &value, n).await;
        }
        let mut samples = Vec::with_capacity(ops);
        for n in 0..ops {
            let start = Instant::now();
            one(&mut target, &workload, &value, n).await;
            samples.push(start.elapsed());
        }
        samples.sort_unstable();
        let at = |q: f64| {
            let index = ((samples.len() as f64 * q).ceil() as usize).clamp(1, samples.len()) - 1;
            samples[index].as_secs_f64() * 1e6
        };
        (at(0.50), at(0.99))
    })
    .await
    .expect("the sequential measurement panicked")
}

/// `concurrency` calls in flight. Returns calls per second.
async fn concurrent<T: Target>(
    target: T,
    workload: Workload,
    ops: usize,
    concurrency: usize,
) -> f64 {
    let each = (ops / concurrency).max(1);
    let start = Instant::now();
    let tasks: Vec<_> = (0..concurrency)
        .map(|task| {
            let mut target = target.clone();
            let workload = workload.clone();
            tokio::spawn(async move {
                let value = workload.value();
                for n in 0..each {
                    one(&mut target, &workload, &value, task + n).await;
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.expect("a concurrent task panicked");
    }
    (each * concurrency) as f64 / start.elapsed().as_secs_f64()
}

/// The three numbers one path produces for one workload in one run.
#[derive(Clone, Copy)]
struct Sample {
    p50: f64,
    p99: f64,
    throughput: f64,
}

async fn measure<T: Target>(target: &T, workload: &Workload, options: Options) -> Sample {
    let (p50, p99) = sequential(target.clone(), workload.clone(), options.seq_ops).await;
    let throughput = concurrent(
        target.clone(),
        workload.clone(),
        options.conc_ops,
        options.concurrency,
    )
    .await;
    Sample {
        p50,
        p99,
        throughput,
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let options = Options::parse()?;

    let (redis_url, _redis) = match std::env::var("REDIS_URL") {
        Ok(url) => (url, None),
        Err(_) => {
            let server = RedisServer::new().port(6522).start().await?;
            (format!("redis://{}", server.addr()), Some(server))
        }
    };

    // Each path gets a redis-tower connection of its own, so none shares a
    // pipeline with another.
    let mut direct = MultiplexedClient::connect_url(&redis_url).await?;
    let service = StringsClient::new(routes(Backend::connect(&redis_url).await?));
    let duplex = transport::duplex(
        routes(Backend::connect(&redis_url).await?),
        options.duplex_buffer,
    )
    .await?;
    let socket = std::env::temp_dir().join(format!(
        "redis-tower-grpc-bench-{}.sock",
        std::process::id()
    ));
    let unix = transport::unix(routes(Backend::connect(&redis_url).await?), &socket).await?;
    let tcp = transport::tcp(routes(Backend::connect(&redis_url).await?)).await?;
    let duplex_client = StringsClient::new(duplex.channel.clone());
    let unix_client = StringsClient::new(unix.channel.clone());
    let tcp_client = StringsClient::new(tcp.channel.clone());

    let info = direct.execute(Info::new()).await?;
    let version = info
        .lines()
        .find_map(|line| line.strip_prefix("redis_version:"))
        .unwrap_or("unknown")
        .trim()
        .to_owned();

    let workloads: Vec<Workload> = [Verb::Get, Verb::Set]
        .into_iter()
        .flat_map(|verb| [64, 16 * 1024].map(|size| Workload { verb, size }))
        .collect();
    for workload in &workloads {
        for n in 0..KEYS {
            direct.set(workload.key(n), workload.value()).await;
        }
    }

    // samples[workload][path] holds one Sample per run.
    let mut samples: BTreeMap<Workload, BTreeMap<&str, Vec<Sample>>> = BTreeMap::new();
    for run in 0..options.runs {
        for workload in &workloads {
            // Rotate the order so no path always runs first or last.
            for step in 0..PATHS.len() {
                let path = PATHS[(step + run) % PATHS.len()];
                let sample = match path {
                    "direct" => measure(&direct, workload, options).await,
                    "service" => measure(&service, workload, options).await,
                    "duplex" => measure(&duplex_client, workload, options).await,
                    "unix" => measure(&unix_client, workload, options).await,
                    _ => measure(&tcp_client, workload, options).await,
                };
                samples
                    .entry(workload.clone())
                    .or_default()
                    .entry(path)
                    .or_default()
                    .push(sample);
            }
        }
        eprintln!("run {} of {} done", run + 1, options.runs);
    }

    println!(
        "cores: {}; tokio workers: {}; redis-server: {version}; runs: {}; \
         sequential calls per run: {}; concurrent: {} calls at {} in flight; \
         duplex buffer: {} bytes",
        std::thread::available_parallelism().map_or(0, usize::from),
        tokio::runtime::Handle::current().metrics().num_workers(),
        options.runs,
        options.seq_ops,
        options.conc_ops,
        options.concurrency,
        options.duplex_buffer,
    );
    println!(
        "cells are `median (min to max)` over the runs; `x` columns are the \
         per-run ratio to `direct` in the same run."
    );
    for workload in &workloads {
        let by_path = &samples[workload];
        let direct = &by_path["direct"];
        println!("\n### {}\n", workload.name());
        println!(
            "| Path | p50 µs | p50 x direct | p99 µs | p99 x direct | calls/s | calls/s x direct |"
        );
        println!("|---|---|---|---|---|---|---|");
        for path in PATHS {
            let column = |pick: fn(&Sample) -> f64, digits: usize| {
                let values: Vec<f64> = by_path[path].iter().map(pick).collect();
                let ratios: Vec<f64> = values
                    .iter()
                    .zip(direct)
                    .map(|(value, direct)| value / pick(direct))
                    .collect();
                (spread(values, digits), spread(ratios, 2))
            };
            let (p50, p50_ratio) = column(|sample| sample.p50, 0);
            let (p99, p99_ratio) = column(|sample| sample.p99, 0);
            let (throughput, throughput_ratio) = column(|sample| sample.throughput, 0);
            println!(
                "| {path} | {p50} | {p50_ratio} | {p99} | {p99_ratio} | {throughput} | {throughput_ratio} |"
            );
        }
    }
    Ok(())
}

/// `median (min to max)`.
fn spread(mut values: Vec<f64>, digits: usize) -> String {
    values.sort_by(f64::total_cmp);
    let median = if values.len() % 2 == 1 {
        values[values.len() / 2]
    } else {
        (values[values.len() / 2 - 1] + values[values.len() / 2]) / 2.0
    };
    format!(
        "{median:.digits$} ({:.digits$} to {:.digits$})",
        values[0],
        values[values.len() - 1]
    )
}
