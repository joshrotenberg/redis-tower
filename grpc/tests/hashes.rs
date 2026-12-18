//! `redistower.v1.Hashes` against a real Redis server.

mod common;

use bytes::Bytes;
use redis_tower::commands::{Del, HSet, Set};
use redis_tower_grpc::pb::HgetallRequest;
use redis_tower_grpc::pb::hashes_client::HashesClient;
use tonic::Code;
use tonic_types::StatusExt;

async fn hgetall(key: &'static [u8]) -> Result<Vec<(Bytes, Bytes)>, tonic::Status> {
    let mut client = HashesClient::new(common::channel().await);
    let reply = client
        .hgetall(HgetallRequest {
            key: Bytes::from_static(key),
        })
        .await?
        .into_inner();
    let mut fields: Vec<(Bytes, Bytes)> = reply
        .fields
        .into_iter()
        .map(|entry| (entry.field, entry.value))
        .collect();
    // Redis does not promise a field order.
    fields.sort();
    Ok(fields)
}

#[tokio::test]
async fn hgetall_returns_every_field_including_binary_ones() {
    const BINARY_FIELD: &[u8] = b"\xff\x00field";
    let redis = common::redis().await;
    redis.execute(Del::new("grpc:hashes:all")).await.unwrap();
    redis
        .execute(HSet::new("grpc:hashes:all", "name", "Ada"))
        .await
        .unwrap();
    redis
        .execute(HSet::new("grpc:hashes:all", BINARY_FIELD, ""))
        .await
        .unwrap();

    let fields = hgetall(b"grpc:hashes:all").await.unwrap();

    assert_eq!(
        fields,
        vec![
            (Bytes::from_static(b"name"), Bytes::from_static(b"Ada")),
            (Bytes::from_static(BINARY_FIELD), Bytes::new()),
        ]
    );
}

#[tokio::test]
async fn hgetall_of_a_missing_key_is_empty() {
    let redis = common::redis().await;
    redis
        .execute(Del::new("grpc:hashes:missing"))
        .await
        .unwrap();

    let fields = hgetall(b"grpc:hashes:missing").await.unwrap();

    assert!(fields.is_empty());
}

#[tokio::test]
async fn hgetall_of_a_string_is_failed_precondition() {
    let redis = common::redis().await;
    redis
        .execute(Set::new("grpc:hashes:string", "not a hash"))
        .await
        .unwrap();

    let status = hgetall(b"grpc:hashes:string").await.unwrap_err();

    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.get_details_error_info().unwrap().reason, "WRONGTYPE");
}
