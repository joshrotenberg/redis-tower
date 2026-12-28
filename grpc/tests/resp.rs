//! The RESP listener, driven by a stock client (`redis-cli`) and by raw RESP,
//! against a real Redis server.

mod common;

use std::net::SocketAddr;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use redis_tower::commands::{Del, HSet, Set, ZAdd};
use redis_tower::{Frame, RespCodec};
use redis_tower_grpc::{Backend, resp, routes};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;
use tonic::codegen::Service;
use tonic::codegen::http::Request;

/// The gRPC methods a wrapped service was asked for, in order.
type Seen = Arc<Mutex<Vec<String>>>;

/// A tower layer in miniature: records each call's path and passes it on.
#[derive(Clone)]
struct Recorded<S> {
    inner: S,
    seen: Seen,
}

impl<S, B> Service<Request<B>> for Recorded<S>
where
    S: Service<Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        self.seen
            .lock()
            .unwrap()
            .push(request.uri().path().to_owned());
        self.inner.call(request)
    }
}

/// Start a RESP listener over the services, with no HTTP/2 in between, and
/// return where it listens and what its one layer sees.
async fn front() -> (SocketAddr, Seen) {
    let fixture = common::fixture().await;
    let backend = Backend::connect(&fixture.redis_url).await.unwrap();
    let seen = Seen::default();
    let stack = Recorded {
        inner: routes(backend),
        seen: Arc::clone(&seen),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(resp::serve(listener, stack));
    (addr, seen)
}

/// Feed `script`, one command per line, to `redis-cli` and return what it
/// printed.
async fn redis_cli(port: u16, script: &str) -> String {
    let mut child = tokio::process::Command::new("redis-cli")
        .args(["-p", &port.to_string()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("redis-cli is on PATH");
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(script.as_bytes()).await.unwrap();
    drop(stdin);
    let output = child.wait_with_output().await.unwrap();
    assert!(output.status.success(), "redis-cli failed: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

/// The port of the real Redis server behind the fixture.
async fn redis_port() -> u16 {
    let url = &common::fixture().await.redis_url;
    url.rsplit(':').next().unwrap().parse().unwrap()
}

/// A connection that speaks raw RESP, for steps that must interleave.
struct Raw(Framed<TcpStream, RespCodec>);

impl Raw {
    async fn connect(addr: SocketAddr) -> Self {
        Self(Framed::new(
            TcpStream::connect(addr).await.unwrap(),
            RespCodec::new(),
        ))
    }

    async fn command(&mut self, words: &[&str]) -> Frame {
        let frame = Frame::Array(Some(
            words
                .iter()
                .map(|word| Frame::BulkString(Some(Bytes::copy_from_slice(word.as_bytes()))))
                .collect(),
        ));
        self.0.send(frame).await.unwrap();
        self.0.next().await.expect("a reply").unwrap()
    }
}

fn simple(text: &'static str) -> Frame {
    Frame::SimpleString(Bytes::from_static(text.as_bytes()))
}

fn bulk(text: &'static str) -> Frame {
    Frame::BulkString(Some(Bytes::from_static(text.as_bytes())))
}

/// The same script through the listener and straight to Redis must print the
/// same thing, byte for byte. Each run gets its own keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redis_cli_cannot_tell_the_listener_from_redis() {
    let (addr, _) = front().await;
    let redis = common::redis().await;

    let script = |p: &str| {
        format!(
            "SET {p}:s hello\n\
             GET {p}:s\n\
             GET {p}:missing\n\
             SET {p}:s again NX\n\
             SET {p}:s swapped XX\n\
             SET {p}:t short EX 100\n\
             SET {p}:u shorter PX 100000\n\
             MGET {p}:s {p}:missing {p}:t\n\
             HGETALL {p}:h\n\
             HGETALL {p}:missing\n\
             ZRANGE {p}:z 0 -1\n\
             ZRANGE {p}:z 0 -1 WITHSCORES\n\
             ZRANGE {p}:z 5 9\n\
             EVAL \"return {{1, 'two', {{3, 'four'}}, false, redis.status_reply('FINE')}}\" 0\n\
             EVAL \"return redis.call('GET', KEYS[1]) .. ARGV[1]\" 1 {p}:s !\n\
             HGETALL {p}:s\n\
             ZRANGE {p}:s 0 -1\n\
             GET {p}:h\n\
             SET {p}:s v EX 0\n\
             SET {p}:s v EX soon\n\
             GET\n\
             MULTI\n\
             SET {p}:m 1\n\
             GET {p}:m\n\
             HGETALL {p}:m\n\
             EXEC\n\
             GET {p}:m\n\
             PING\n\
             PING hello\n"
        )
    };

    let mut printed = Vec::new();
    for (prefix, port) in [
        ("grpc:resp:front", addr.port()),
        ("grpc:resp:redis", redis_port().await),
    ] {
        for suffix in ["s", "t", "u", "m"] {
            redis
                .execute(Del::new(format!("{prefix}:{suffix}")))
                .await
                .unwrap();
        }
        redis
            .execute(Del::new(format!("{prefix}:h")))
            .await
            .unwrap();
        redis
            .execute(Del::new(format!("{prefix}:z")))
            .await
            .unwrap();
        redis
            .execute(HSet::new(format!("{prefix}:h"), "field", "value"))
            .await
            .unwrap();
        redis
            .execute(
                ZAdd::new(format!("{prefix}:z"))
                    .member(1.0, "one")
                    .member(2.5, "two-and-a-half")
                    .member(f64::INFINITY, "last"),
            )
            .await
            .unwrap();
        printed.push(redis_cli(port, &script(prefix)).await);
    }

    let through_listener = &printed[0];
    let from_redis = &printed[1];
    assert!(
        through_listener.contains("two-and-a-half"),
        "the script did run:\n{through_listener}"
    );
    assert_eq!(
        through_listener, from_redis,
        "left: through the listener; right: straight from Redis"
    );
}

/// A RESP command reaches the layers as the typed gRPC method it became.
#[tokio::test]
async fn a_layer_sees_resp_commands_as_typed_methods() {
    let (addr, seen) = front().await;
    let mut client = Raw::connect(addr).await;

    assert_eq!(client.command(&["PING"]).await, simple("PONG"));
    assert_eq!(
        client.command(&["SET", "grpc:resp:seen", "1"]).await,
        simple("OK")
    );
    assert_eq!(client.command(&["GET", "grpc:resp:seen"]).await, bulk("1"));
    client
        .command(&["ZRANGE", "grpc:resp:seen:z", "0", "-1", "WITHSCORES"])
        .await;
    client.command(&["MULTI"]).await;
    client.command(&["GET", "grpc:resp:seen"]).await;
    client.command(&["EXEC"]).await;

    assert_eq!(
        *seen.lock().unwrap(),
        [
            // PING never left the listener.
            "/redistower.v1.Strings/Set",
            "/redistower.v1.Strings/Get",
            "/redistower.v1.SortedSets/ZrangeWithScores",
            // MULTI and the queued GET are local; EXEC is the one call.
            "/redistower.v1.Transactions/Exec",
        ]
    );
}

/// WATCH, read, MULTI, write, EXEC from a RESP client, with another client
/// writing in between. No connection to Redis is held for the watch.
#[tokio::test]
async fn watch_multi_exec_refuses_after_a_conflicting_write() {
    const KEY: &str = "grpc:resp:watched";
    let (addr, seen) = front().await;
    let redis = common::redis().await;
    redis.execute(Set::new(KEY, "10")).await.unwrap();
    let mut client = Raw::connect(addr).await;

    // Undisturbed, the transaction commits.
    assert_eq!(client.command(&["WATCH", KEY]).await, simple("OK"));
    assert_eq!(client.command(&["GET", KEY]).await, bulk("10"));
    assert_eq!(client.command(&["MULTI"]).await, simple("OK"));
    assert_eq!(client.command(&["SET", KEY, "11"]).await, simple("QUEUED"));
    assert_eq!(
        client.command(&["EXEC"]).await,
        Frame::Array(Some(vec![simple("OK")]))
    );

    // With a write from elsewhere after the WATCH, EXEC answers nil and
    // nothing of the transaction runs.
    assert_eq!(client.command(&["WATCH", KEY]).await, simple("OK"));
    assert_eq!(client.command(&["GET", KEY]).await, bulk("11"));
    redis.execute(Set::new(KEY, "99")).await.unwrap();
    assert_eq!(client.command(&["MULTI"]).await, simple("OK"));
    assert_eq!(client.command(&["SET", KEY, "12"]).await, simple("QUEUED"));
    assert_eq!(client.command(&["EXEC"]).await, Frame::Array(None));
    assert_eq!(client.command(&["GET", KEY]).await, bulk("99"));

    // The watch ended with that EXEC: the next transaction is unconditional.
    assert_eq!(client.command(&["MULTI"]).await, simple("OK"));
    assert_eq!(client.command(&["SET", KEY, "13"]).await, simple("QUEUED"));
    assert_eq!(
        client.command(&["EXEC"]).await,
        Frame::Array(Some(vec![simple("OK")]))
    );

    // Each WATCH was one Get, and each EXEC one Exec.
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen.iter()
            .filter(|path| path.ends_with(".Transactions/Exec"))
            .count(),
        3
    );
}

#[tokio::test]
async fn what_the_contract_lacks_is_refused_by_name() {
    let (addr, seen) = front().await;
    let mut client = Raw::connect(addr).await;

    for (command, expected) in [
        (
            vec!["LPUSH", "grpc:resp:list", "x"],
            "ERR unknown command 'LPUSH': it is not part of redistower.v1",
        ),
        (
            vec!["SET", "grpc:resp:k", "v", "KEEPTTL"],
            "ERR SET option KEEPTTL is not part of redistower.v1",
        ),
        (
            vec!["ZRANGE", "grpc:resp:z", "0", "-1", "REV"],
            "ERR ZRANGE options other than WITHSCORES are not part of redistower.v1",
        ),
        (
            vec!["HELLO", "3"],
            "NOPROTO this listener speaks RESP2 only",
        ),
        (
            vec!["SELECT", "1"],
            "ERR only database 0 is reachable through redistower.v1",
        ),
    ] {
        assert_eq!(
            client.command(&command).await,
            Frame::Error(Bytes::from_static(expected.as_bytes())),
            "{command:?}"
        );
    }
    // None of them reached the services.
    assert!(seen.lock().unwrap().is_empty());
}

/// A command refused while queueing spoils the transaction, as in Redis.
#[tokio::test]
async fn a_refused_command_inside_multi_discards_the_transaction() {
    const KEY: &str = "grpc:resp:spoiled";
    let (addr, _) = front().await;
    common::redis().await.execute(Del::new(KEY)).await.unwrap();
    let mut client = Raw::connect(addr).await;

    assert_eq!(client.command(&["MULTI"]).await, simple("OK"));
    assert_eq!(client.command(&["SET", KEY, "1"]).await, simple("QUEUED"));
    assert!(matches!(
        client.command(&["LPUSH", KEY, "x"]).await,
        Frame::Error(_)
    ));
    assert_eq!(
        client.command(&["EXEC"]).await,
        Frame::Error(Bytes::from_static(
            b"EXECABORT Transaction discarded because of previous errors."
        ))
    );
    assert_eq!(client.command(&["GET", KEY]).await, Frame::BulkString(None));
}
