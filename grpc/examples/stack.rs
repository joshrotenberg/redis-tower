//! The Redis interface as one more part of an ordinary tonic/tower stack.
//!
//! One tower service is built once:
//!
//! ```text
//! CountLayer                      custom: counts per gRPC method
//!   └─ TimeoutLayer               stock tower
//!        └─ ConcurrencyLimitLayer stock tower
//!             └─ Routes
//!                  ├─ redistower.v1.*   redis_tower_grpc::routes(backend)
//!                  └─ toy.v1.Echo       a hand-written service
//! ```
//!
//! and that same value is then reached four ways: over TCP, over a
//! Unix-domain socket, over HTTP/2 on an in-memory pipe, and by handing the
//! service itself to the generated clients with no HTTP/2 connection at all.
//! Every transport runs the same scenario, checks what it claims, and prints
//! what the layers saw.
//!
//! ```sh
//! cargo run --example stack     # starts redis-server on port 6521
//! REDIS_URL=redis://127.0.0.1:6379 cargo run --example stack
//! cargo test --example stack    # the same run, as a test
//! ```

#[path = "support/counter.rs"]
mod counter;
#[path = "support/toy.rs"]
mod toy;
#[path = "support/transport.rs"]
mod transport;

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use futures::future::{join_all, try_join_all};
use redis_server_wrapper::RedisServer;
use redis_tower_grpc::pb::keys_client::KeysClient;
use redis_tower_grpc::pb::pub_sub_client::PubSubClient;
use redis_tower_grpc::pb::strings_client::StringsClient;
use redis_tower_grpc::pb::subscribe_response::Event;
use redis_tower_grpc::pb::{GetRequest, PublishRequest, ScanRequest, SetRequest, SubscribeRequest};
use redis_tower_grpc::{Backend, routes};
use tonic::Code;
use tonic::body::Body;
use tonic::client::GrpcService;
use tower::limit::ConcurrencyLimitLayer;
use tower::timeout::TimeoutLayer;
use tower::{BoxError, ServiceBuilder};

use counter::{CountLayer, Counts, MethodCount};
use toy::{EchoClient, EchoServer};

/// At most this many calls are inside the limit layer at once.
const CONCURRENCY_LIMIT: usize = 2;
/// The timeout layer gives up on a call after this long.
const TIMEOUT: Duration = Duration::from_millis(250);
/// Streams opened at once, deliberately more than [`CONCURRENCY_LIMIT`].
const SUBSCRIBERS: usize = 3;
/// Keys written, then found again with `Keys.Scan`.
const KEYS: usize = 25;
/// Capacity of the in-memory pipe, each way.
const DUPLEX_BUFFER: usize = 64 * 1024;

const GET: &str = "/redistower.v1.Strings/Get";
const SET: &str = "/redistower.v1.Strings/Set";
const SCAN: &str = "/redistower.v1.Keys/Scan";
const SUBSCRIBE: &str = "/redistower.v1.PubSub/Subscribe";
const PUBLISH: &str = "/redistower.v1.PubSub/Publish";
const SAY: &str = "/toy.v1.Echo/Say";

/// What one transport's run of the scenario produced.
struct Report {
    transport: &'static str,
    /// How the client saw a call the timeout layer gave up on.
    timeout_seen_as: Code,
    timeout_message: String,
    peak_in_flight: u64,
    counts: BTreeMap<String, MethodCount>,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    for report in run().await? {
        print(&report);
    }
    Ok(())
}

/// Build the stack once and run the scenario over every transport.
async fn run() -> Result<Vec<Report>, BoxError> {
    // A real server: the caller's, or one started here and stopped on drop.
    let (redis_url, _redis) = match std::env::var("REDIS_URL") {
        Ok(url) => (url, None),
        Err(_) => {
            let server = RedisServer::new().port(6521).start().await?;
            (format!("redis://{}", server.addr()), Some(server))
        }
    };
    let backend = Backend::connect(&redis_url).await?;

    // Two sources of services, one router.
    let echo = EchoServer::default();
    let services = routes(backend).add_service(echo.clone());

    // One layer stack over both. Nothing here names Redis or the toy.
    let counts = Counts::default();
    let stack = ServiceBuilder::new()
        .layer(CountLayer::new(counts.clone()))
        .layer(TimeoutLayer::new(TIMEOUT))
        .layer(ConcurrencyLimitLayer::new(CONCURRENCY_LIMIT))
        .service(services);

    let mut reports = Vec::new();

    let tcp = transport::tcp(stack.clone()).await?;
    reports.push(scenario("tcp", tcp.channel.clone(), &echo, &counts).await?);
    drop(tcp);

    let socket = std::env::temp_dir().join(format!("redis-tower-grpc-{}.sock", std::process::id()));
    let unix = transport::unix(stack.clone(), &socket).await?;
    reports.push(scenario("unix", unix.channel.clone(), &echo, &counts).await?);
    drop(unix);

    let duplex = transport::duplex(stack.clone(), DUPLEX_BUFFER).await?;
    reports.push(scenario("duplex", duplex.channel.clone(), &echo, &counts).await?);
    drop(duplex);

    // No server, no connection, no HTTP/2: the generated clients call the
    // tower service directly.
    reports.push(scenario("direct", stack, &echo, &counts).await?);

    Ok(reports)
}

/// The same calls over any transport, with the claims checked.
async fn scenario<T>(
    transport: &'static str,
    service: T,
    echo: &EchoServer,
    counts: &Counts,
) -> Result<Report, BoxError>
where
    T: GrpcService<Body> + Clone,
    T::Error: Into<BoxError>,
    T::ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as http_body::Body>::Error: Into<BoxError> + Send,
{
    counts.take();
    echo.take_peak_in_flight();

    let mut strings = StringsClient::new(service.clone());
    let mut keys = KeysClient::new(service.clone());
    let mut pubsub = PubSubClient::new(service.clone());
    let mut toy = EchoClient::new(service.clone());
    let key = |n: usize| Bytes::from(format!("stack:{transport}:{n}"));

    // 1. Redis unary calls. The keys expire, in case the server is not ours.
    for n in 0..KEYS {
        let set = SetRequest {
            key: key(n),
            value: Bytes::from(format!("value {n}")),
            ttl: Some(prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
            ..Default::default()
        };
        check(strings.set(set).await?.into_inner().applied, "SET applied")?;
    }
    let got = strings.get(GetRequest { key: key(7) }).await?.into_inner();
    check(
        got.value.as_deref() == Some(b"value 7"),
        "GET returns the value",
    )?;

    // 2. A toy unary call, through the same layers.
    let said = toy.say("hello", Duration::ZERO).await?;
    check(said == "hello", "the toy service echoes")?;

    // 3. A server stream: SCAN, several pages.
    let scan = ScanRequest {
        pattern: Some(Bytes::from(format!("stack:{transport}:*"))),
        count_hint: Some(5),
        ..Default::default()
    };
    let mut pages = keys.scan(scan).await?.into_inner();
    let mut found = 0;
    while let Some(page) = pages.message().await? {
        found += page.keys.len();
    }
    check(found == KEYS, "SCAN finds every key")?;

    // 4. Long-lived streams against the limit and the timeout. More
    //    subscriptions than the concurrency limit are opened, and all of
    //    them open: the limit's permit is returned when the response
    //    headers are, not when the stream ends.
    let channel = Bytes::from(format!("stack:{transport}:events"));
    let subscribe = SubscribeRequest {
        channels: vec![channel.clone()],
        ..Default::default()
    };
    let mut subscriptions = try_join_all((0..SUBSCRIBERS).map(|_| {
        let mut pubsub = pubsub.clone();
        let subscribe = subscribe.clone();
        async move {
            let mut events = pubsub.subscribe(subscribe).await?.into_inner();
            let first = events.message().await?.and_then(|event| event.event);
            check(
                matches!(first, Some(Event::Subscribed(_))),
                "a subscription confirms first",
            )?;
            Ok::<_, BoxError>(events)
        }
    }))
    .await?;

    //    The streams outlive the timeout layer for the same reason.
    tokio::time::sleep(TIMEOUT * 2).await;
    //    With every stream still open, unary calls are not starved.
    let publish = PublishRequest {
        channel,
        payload: Bytes::from_static(b"still here"),
    };
    let receivers = pubsub.publish(publish).await?.into_inner().receivers;
    check(
        receivers == SUBSCRIBERS as u64,
        "every subscription is live",
    )?;
    for events in &mut subscriptions {
        let event = events.message().await?.and_then(|event| event.event);
        let Some(Event::Message(message)) = event else {
            return Err("a subscription did not deliver the message".into());
        };
        check(
            message.payload.as_ref() == b"still here",
            "the payload arrives",
        )?;
    }
    let open = counts.snapshot()[SUBSCRIBE];
    check(
        open.calls == 3 && open.responses == 3 && open.ok + open.failed + open.abandoned == 0,
        "the layer has seen three streams start and none end",
    )?;
    //    Cancel all three. The layer learns of it only through the body.
    drop(subscriptions);

    // 5. The limit does bind unary calls: six slow ones, two at a time.
    let slow = join_all((0..6).map(|_| {
        let mut toy = toy.clone();
        async move { toy.say("slow", Duration::from_millis(40)).await }
    }))
    .await;
    check(slow.iter().all(Result::is_ok), "the slow calls all finish")?;
    let peak_in_flight = echo.take_peak_in_flight();
    check(
        peak_in_flight == CONCURRENCY_LIMIT as u64,
        &format!(
            "{transport}: the limit layer caps the toy service at {CONCURRENCY_LIMIT} (peak {peak_in_flight})"
        ),
    )?;

    // 6. A call slower than the timeout layer allows. The layer fails with a
    //    plain `tower::timeout::error::Elapsed`, not a gRPC status; what the
    //    caller sees depends on what sits between the layer and the caller.
    let timed_out = toy.say("too slow", TIMEOUT * 3).await;
    let Err(timed_out) = timed_out else {
        return Err("the timeout layer let a slow call through".into());
    };

    // Over HTTP/2 the server notices a cancelled stream a moment after the
    // client drops it.
    let settled = async {
        while counts.snapshot()[SUBSCRIBE].abandoned < SUBSCRIBERS as u64 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), settled)
        .await
        .map_err(|_| "the layer never saw the cancelled streams")?;

    let counts = counts.take();
    let expect = |method: &str, expected: MethodCount| {
        let seen = counts.get(method).copied().unwrap_or_default();
        check(
            seen == expected,
            &format!("{transport} {method}: saw {seen:?}, expected {expected:?}"),
        )
    };
    let unary_ok = |calls: u64| MethodCount {
        calls,
        responses: calls,
        frames: calls,
        ok: calls,
        ..Default::default()
    };
    expect(SET, unary_ok(KEYS as u64))?;
    expect(GET, unary_ok(1))?;
    expect(PUBLISH, unary_ok(1))?;
    expect(
        SUBSCRIBE,
        MethodCount {
            calls: 3,
            responses: 3,
            frames: 6, // `Subscribed` and one message, per stream
            abandoned: 3,
            ..Default::default()
        },
    )?;
    expect(
        SAY,
        MethodCount {
            calls: 8,
            responses: 7,
            errors: 1, // the timeout
            frames: 7,
            ok: 7,
            ..Default::default()
        },
    )?;
    let scan = counts.get(SCAN).copied().unwrap_or_default();
    check(
        scan.calls == 1 && scan.ok == 1 && scan.frames > 1,
        "the layer sees one SCAN call and several frames",
    )?;

    Ok(Report {
        transport,
        timeout_seen_as: timed_out.code(),
        timeout_message: timed_out.message().to_owned(),
        peak_in_flight,
        counts,
    })
}

fn check(holds: bool, claim: &str) -> Result<(), BoxError> {
    if holds {
        Ok(())
    } else {
        Err(format!("not true: {claim}").into())
    }
}

fn print(report: &Report) {
    println!("\n== {} ==", report.transport);
    println!(
        "{:<34} {:>5} {:>9} {:>6} {:>6} {:>3} {:>6} {:>9}",
        "method", "calls", "responses", "errors", "frames", "ok", "failed", "abandoned"
    );
    for (method, count) in &report.counts {
        println!(
            "{:<34} {:>5} {:>9} {:>6} {:>6} {:>3} {:>6} {:>9}",
            method,
            count.calls,
            count.responses,
            count.errors,
            count.frames,
            count.ok,
            count.failed,
            count.abandoned
        );
    }
    println!(
        "limit {CONCURRENCY_LIMIT}: {SUBSCRIBERS} streams open at once; \
         peak concurrent toy calls {}",
        report.peak_in_flight
    );
    println!(
        "timeout {TIMEOUT:?}: streams stayed open {:?}; a slow unary call failed as {:?} ({:?})",
        TIMEOUT * 2,
        report.timeout_seen_as,
        report.timeout_message
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The whole example, with its own checks, plus the one result that
    /// differs by transport.
    #[tokio::test]
    async fn the_example_runs_over_every_transport() {
        let reports = run().await.expect("the example failed");

        let seen: Vec<_> = reports
            .iter()
            .map(|report| (report.transport, report.timeout_seen_as))
            .collect();
        assert_eq!(
            seen,
            [
                // Behind a tonic server the layer's error resets the HTTP/2
                // stream, which a client reports as INTERNAL.
                ("tcp", Code::Internal),
                ("unix", Code::Internal),
                ("duplex", Code::Internal),
                // Called directly, the client receives the error itself.
                ("direct", Code::Unknown),
            ]
        );
    }
}
