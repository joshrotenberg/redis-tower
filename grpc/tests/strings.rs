//! `redistower.v1.Strings` against a real Redis server.

mod common;

use bytes::Bytes;
use redis_tower::commands::{Del, LPush, Set};
use redis_tower_grpc::DOMAIN_REDIS;
use redis_tower_grpc::pb::GetRequest;
use redis_tower_grpc::pb::strings_client::StringsClient;
use tonic::Code;
use tonic_types::StatusExt;

async fn get(key: &'static [u8]) -> Result<Option<Bytes>, tonic::Status> {
    let mut client = StringsClient::new(common::channel().await);
    let request = GetRequest {
        key: Bytes::from_static(key),
    };
    Ok(client.get(request).await?.into_inner().value)
}

#[tokio::test]
async fn get_returns_the_stored_value() {
    let redis = common::redis().await;
    redis
        .execute(Set::new("grpc:strings:stored", "hello"))
        .await
        .unwrap();

    let value = get(b"grpc:strings:stored").await.unwrap();

    assert_eq!(value, Some(Bytes::from_static(b"hello")));
}

#[tokio::test]
async fn get_of_a_missing_key_is_absent() {
    let redis = common::redis().await;
    redis
        .execute(Del::new("grpc:strings:missing"))
        .await
        .unwrap();

    let value = get(b"grpc:strings:missing").await.unwrap();

    assert_eq!(value, None);
}

#[tokio::test]
async fn get_tells_an_empty_value_from_a_missing_key() {
    let redis = common::redis().await;
    redis
        .execute(Set::new("grpc:strings:empty", ""))
        .await
        .unwrap();

    let value = get(b"grpc:strings:empty").await.unwrap();

    assert_eq!(value, Some(Bytes::new()));
}

#[tokio::test]
async fn get_is_binary_safe_for_keys_and_values() {
    const KEY: &[u8] = b"grpc:strings:\xff\x00\r\nbinary";
    const VALUE: &[u8] = b"\x00\xfe\r\n$5\r\nvalue\x80";
    let redis = common::redis().await;
    redis.execute(Set::new(KEY, VALUE)).await.unwrap();

    let value = get(KEY).await.unwrap();

    assert_eq!(value, Some(Bytes::from_static(VALUE)));
}

#[tokio::test]
async fn get_of_a_list_is_failed_precondition_with_the_redis_prefix() {
    let redis = common::redis().await;
    redis.execute(Del::new("grpc:strings:list")).await.unwrap();
    redis
        .execute(LPush::new("grpc:strings:list", "element"))
        .await
        .unwrap();

    let status = get(b"grpc:strings:list").await.unwrap_err();

    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().starts_with("WRONGTYPE"), "{status:?}");
    let info = status
        .get_details_error_info()
        .expect("status carries an ErrorInfo detail");
    assert_eq!(info.domain, DOMAIN_REDIS);
    assert_eq!(info.reason, "WRONGTYPE");
}
