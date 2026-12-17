//! Deadlines, against a real Redis server made slow with `CLIENT PAUSE`.
//!
//! One test, not several: a pause is server-wide, so separate tests running
//! on parallel threads would pause each other.

mod common;

use std::time::{Duration, Instant};

use bytes::Bytes;
use redis_tower::MultiplexedClient;
use redis_tower::commands::{ClientPause, ClientPauseMode, Set};
use redis_tower_grpc::pb::GetRequest;
use redis_tower_grpc::pb::strings_client::StringsClient;
use redis_tower_grpc::pb::strings_server::Strings;
use redis_tower_grpc::unary::StringsService;
use redis_tower_grpc::{Backend, DOMAIN_ADAPTER};
use tonic::{Code, Request};
use tonic_types::StatusExt;

/// How long Redis holds every command.
const PAUSE: Duration = Duration::from_millis(600);
/// The caller's deadline: far shorter than the pause, so it must expire.
const TIMEOUT: Duration = Duration::from_millis(60);

const KEY_A: &[u8] = b"grpc:deadline:a";
const KEY_B: &[u8] = b"grpc:deadline:b";

fn get_request(key: &'static [u8]) -> Request<GetRequest> {
    Request::new(GetRequest {
        key: Bytes::from_static(key),
    })
}

/// Pause every client of the server and return when the pause began.
async fn pause(redis: &MultiplexedClient) -> Instant {
    let millis = u64::try_from(PAUSE.as_millis()).unwrap();
    redis
        .execute(ClientPause::new(millis).mode(ClientPauseMode::All))
        .await
        .unwrap();
    Instant::now()
}

/// Sleep until a pause that began at `paused_at` is over, with a margin.
async fn wait_out(paused_at: Instant) {
    let remaining = PAUSE.saturating_sub(paused_at.elapsed());
    tokio::time::sleep(remaining + Duration::from_millis(100)).await;
}

#[tokio::test]
async fn an_expired_deadline_fails_the_call_and_leaves_the_connection_usable() {
    let fixture = common::fixture().await;
    let redis = common::redis().await;
    redis.execute(Set::new(KEY_A, "value-a")).await.unwrap();
    redis.execute(Set::new(KEY_B, "value-b")).await.unwrap();

    // Part 1: the handler alone, with no HTTP server in front of it. This is
    // how the services run when mounted in-process, where nothing but
    // `Call::of` reads `grpc-timeout`.
    let backend = Backend::connect(&fixture.redis_url).await.unwrap();
    let service = StringsService::new(backend);
    let warm = service.get(get_request(KEY_A)).await.unwrap().into_inner();
    assert_eq!(warm.value, Some(Bytes::from_static(b"value-a")));

    let paused_at = pause(&redis).await;
    let mut request = get_request(KEY_A);
    request
        .metadata_mut()
        .insert("grpc-timeout", "60m".parse().unwrap());
    let status = service.get(request).await.unwrap_err();
    let waited = paused_at.elapsed();

    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.domain, DOMAIN_ADAPTER);
    assert_eq!(info.reason, "COMMAND_TIMEOUT");
    assert!(waited >= TIMEOUT, "failed before the deadline: {waited:?}");
    assert!(waited < PAUSE, "waited for Redis instead: {waited:?}");

    // The abandoned GET was already on the wire, and its reply arrives once
    // the pause ends. On a shared, pipelined connection that reply must not
    // be handed to the next caller.
    wait_out(paused_at).await;
    let b = service.get(get_request(KEY_B)).await.unwrap().into_inner();
    assert_eq!(b.value, Some(Bytes::from_static(b"value-b")));
    let a = service.get(get_request(KEY_A)).await.unwrap().into_inner();
    assert_eq!(a.value, Some(Bytes::from_static(b"value-a")));

    // Part 2: through a tonic client and server. tonic enforces
    // `grpc-timeout` itself and reports expiry as CANCELLED, while the
    // handler's redis-tower deadline expires at the same instant and reports
    // DEADLINE_EXCEEDED. Either may win, so both are accepted; what matters
    // is that the call ends at the deadline, not when Redis answers.
    let mut client = StringsClient::new(common::channel().await);
    let paused_at = pause(&redis).await;
    let mut request = get_request(KEY_A);
    request.set_timeout(TIMEOUT);
    let status = client.get(request).await.unwrap_err();
    let waited = paused_at.elapsed();

    assert!(
        matches!(status.code(), Code::Cancelled | Code::DeadlineExceeded),
        "{status:?}"
    );
    assert!(waited < PAUSE, "waited for Redis instead: {waited:?}");

    wait_out(paused_at).await;
    let b = client.get(get_request(KEY_B)).await.unwrap().into_inner();
    assert_eq!(b.value, Some(Bytes::from_static(b"value-b")));
}
