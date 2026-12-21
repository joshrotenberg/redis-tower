//! `redistower.v1.Strings` against a real Redis server.

mod common;

use bytes::Bytes;
use redis_tower::commands::{Del, LPush, Pttl, Set};
use redis_tower_grpc::DOMAIN_REDIS;
use redis_tower_grpc::pb::strings_client::StringsClient;
use redis_tower_grpc::pb::{GetRequest, MgetRequest, SetCondition, SetRequest};
use tonic::Code;
use tonic::transport::Channel;
use tonic_types::StatusExt;

async fn client() -> StringsClient<Channel> {
    StringsClient::new(common::channel().await)
}

fn set_request(key: &'static [u8], value: &'static [u8]) -> SetRequest {
    SetRequest {
        key: Bytes::from_static(key),
        value: Bytes::from_static(value),
        ttl: None,
        condition: SetCondition::Unspecified.into(),
    }
}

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

#[tokio::test]
async fn set_writes_a_value_that_get_reads_back() {
    let mut client = client().await;

    let reply = client
        .set(set_request(b"grpc:strings:set", b"written"))
        .await
        .unwrap()
        .into_inner();

    assert!(reply.applied);
    assert_eq!(
        get(b"grpc:strings:set").await.unwrap(),
        Some(Bytes::from_static(b"written"))
    );
}

#[tokio::test]
async fn set_if_absent_reports_whether_it_wrote() {
    let redis = common::redis().await;
    redis.execute(Del::new("grpc:strings:nx")).await.unwrap();
    let mut client = client().await;
    let request = |value| SetRequest {
        condition: SetCondition::IfAbsent.into(),
        ..set_request(b"grpc:strings:nx", value)
    };

    let first = client.set(request(b"first")).await.unwrap().into_inner();
    let second = client.set(request(b"second")).await.unwrap().into_inner();

    assert!(first.applied);
    assert!(!second.applied);
    assert_eq!(
        get(b"grpc:strings:nx").await.unwrap(),
        Some(Bytes::from_static(b"first"))
    );
}

#[tokio::test]
async fn set_if_exists_does_not_create_a_key() {
    let redis = common::redis().await;
    redis.execute(Del::new("grpc:strings:xx")).await.unwrap();
    let mut client = client().await;

    let reply = client
        .set(SetRequest {
            condition: SetCondition::IfExists.into(),
            ..set_request(b"grpc:strings:xx", b"value")
        })
        .await
        .unwrap()
        .into_inner();

    assert!(!reply.applied);
    assert_eq!(get(b"grpc:strings:xx").await.unwrap(), None);
}

#[tokio::test]
async fn set_with_a_ttl_sets_the_expiry() {
    let redis = common::redis().await;
    let mut client = client().await;

    client
        .set(SetRequest {
            ttl: Some(prost_types::Duration {
                seconds: 90,
                nanos: 500_000_000,
            }),
            ..set_request(b"grpc:strings:ttl", b"value")
        })
        .await
        .unwrap();

    let remaining = redis.execute(Pttl::new("grpc:strings:ttl")).await.unwrap();
    assert!(
        (80_000..=90_500).contains(&remaining),
        "PTTL was {remaining}"
    );
}

#[tokio::test]
async fn set_without_a_ttl_does_not_expire() {
    let redis = common::redis().await;
    let mut client = client().await;

    client
        .set(set_request(b"grpc:strings:no-ttl", b"value"))
        .await
        .unwrap();

    // PTTL reports -1 for a key that exists and has no expiry.
    let remaining = redis
        .execute(Pttl::new("grpc:strings:no-ttl"))
        .await
        .unwrap();
    assert_eq!(remaining, -1);
}

#[tokio::test]
async fn set_rejects_a_zero_ttl_before_reaching_redis() {
    let mut client = client().await;

    let status = client
        .set(SetRequest {
            ttl: Some(prost_types::Duration {
                seconds: 0,
                nanos: 0,
            }),
            ..set_request(b"grpc:strings:zero-ttl", b"value")
        })
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn set_rejects_an_unknown_condition() {
    let mut client = client().await;

    let status = client
        .set(SetRequest {
            condition: 99,
            ..set_request(b"grpc:strings:bad-condition", b"value")
        })
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn mget_keeps_request_order_and_marks_missing_keys() {
    let redis = common::redis().await;
    redis
        .execute(Set::new("grpc:strings:mget:a", "alpha"))
        .await
        .unwrap();
    redis
        .execute(Set::new("grpc:strings:mget:empty", ""))
        .await
        .unwrap();
    redis
        .execute(Del::new("grpc:strings:mget:missing"))
        .await
        .unwrap();
    let mut client = client().await;

    let values = client
        .mget(MgetRequest {
            keys: vec![
                Bytes::from_static(b"grpc:strings:mget:empty"),
                Bytes::from_static(b"grpc:strings:mget:missing"),
                Bytes::from_static(b"grpc:strings:mget:a"),
            ],
        })
        .await
        .unwrap()
        .into_inner()
        .values;

    let values: Vec<Option<Bytes>> = values.into_iter().map(|element| element.value).collect();
    assert_eq!(
        values,
        vec![Some(Bytes::new()), None, Some(Bytes::from_static(b"alpha"))]
    );
}

#[tokio::test]
async fn mget_without_keys_is_invalid_argument() {
    let mut client = client().await;

    let status = client
        .mget(MgetRequest { keys: Vec::new() })
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
}
