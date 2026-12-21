//! What a missed deadline means for `Transactions.Exec`, against a real Redis
//! server made slow with `CLIENT PAUSE`.
//!
//! One test in a binary of its own: a pause is server-wide, so it would stall
//! any test running beside it.

mod common;

use std::time::{Duration, Instant};

use bytes::Bytes;
use redis_tower::MultiplexedClient;
use redis_tower::commands::{ClientPause, ClientPauseMode, Del, Get};
use redis_tower_grpc::pb::exec_command::Command as Kind;
use redis_tower_grpc::pb::exec_reply::Reply;
use redis_tower_grpc::pb::transactions_server::Transactions;
use redis_tower_grpc::pb::{
    ExecCommand, ExecCondition, ExecRequest, GetRequest, GetResponse, SetRequest,
};
use redis_tower_grpc::session::TransactionsService;
use redis_tower_grpc::{Backend, DOMAIN_ADAPTER};
use tonic::{Code, Request, Status};
use tonic_types::StatusExt;

/// How long Redis holds every command.
const PAUSE: Duration = Duration::from_millis(600);
/// The caller's deadline: far shorter than the pause, so it must expire.
const TIMEOUT: Duration = Duration::from_millis(60);

const PLAIN: &[u8] = b"grpc:tx:deadline:plain";
const CONDITIONAL: &[u8] = b"grpc:tx:deadline:conditional";

fn set(key: &'static [u8]) -> ExecCommand {
    ExecCommand {
        command: Some(Kind::Set(SetRequest {
            key: Bytes::from_static(key),
            value: Bytes::from_static(b"late"),
            ..Default::default()
        })),
    }
}

/// An `Exec` request whose caller stops waiting after [`TIMEOUT`].
fn impatient(commands: Vec<ExecCommand>, conditions: Vec<ExecCondition>) -> Request<ExecRequest> {
    let mut request = Request::new(ExecRequest {
        commands,
        conditions,
    });
    request
        .metadata_mut()
        .insert("grpc-timeout", "60m".parse().unwrap());
    request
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

fn assert_timed_out(status: &Status, waited: Duration) {
    assert_eq!(status.code(), Code::DeadlineExceeded, "{status:?}");
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.domain, DOMAIN_ADAPTER);
    assert_eq!(info.reason, "COMMAND_TIMEOUT");
    assert!(waited >= TIMEOUT, "failed before the deadline: {waited:?}");
    assert!(waited < PAUSE, "waited for Redis instead: {waited:?}");
}

#[tokio::test]
async fn a_missed_deadline_does_not_say_whether_the_batch_ran() {
    let fixture = common::fixture().await;
    let redis = common::redis().await;
    redis.execute(Del::new(PLAIN)).await.unwrap();
    redis.execute(Del::new(CONDITIONAL)).await.unwrap();

    // The handler alone, as it runs when mounted in-process: nothing but
    // `Call::of` reads `grpc-timeout`, so the status is the handler's own.
    let backend = Backend::connect(&fixture.redis_url).await.unwrap();
    let service = TransactionsService::new(backend);

    // A plain batch is on the wire as soon as it is called. The deadline ends
    // the wait, not the batch.
    let paused_at = pause(&redis).await;
    let status = service
        .exec(impatient(vec![set(PLAIN)], vec![]))
        .await
        .unwrap_err();
    assert_timed_out(&status, paused_at.elapsed());
    wait_out(paused_at).await;
    assert_eq!(
        redis.execute(Get::new(PLAIN)).await.unwrap(),
        Some(Bytes::from_static(b"late")),
        "the batch committed after its caller was told DEADLINE_EXCEEDED"
    );

    // A conditional batch that is still reading when the deadline passes has
    // not sent MULTI yet. Dropping its connection is the end of it.
    let paused_at = pause(&redis).await;
    let absent = ExecCondition {
        key: Bytes::from_static(CONDITIONAL),
        value: None,
    };
    let status = service
        .exec(impatient(vec![set(CONDITIONAL)], vec![absent]))
        .await
        .unwrap_err();
    assert_timed_out(&status, paused_at.elapsed());
    wait_out(paused_at).await;
    assert_eq!(redis.execute(Get::new(CONDITIONAL)).await.unwrap(), None);

    // The abandoned plain batch left replies behind on the shared connection.
    // The next batch on it must still get its own.
    let reply = service
        .exec(Request::new(ExecRequest {
            commands: vec![ExecCommand {
                command: Some(Kind::Get(GetRequest {
                    key: Bytes::from_static(PLAIN),
                })),
            }],
            conditions: vec![],
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        reply.replies[0].reply,
        Some(Reply::Get(GetResponse {
            value: Some(Bytes::from_static(b"late"))
        }))
    );
}
