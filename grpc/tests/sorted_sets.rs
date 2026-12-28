//! `redistower.v1.SortedSets` against a real Redis server.

mod common;

use bytes::Bytes;
use redis_tower::commands::{Del, Set, ZAdd};
use redis_tower_grpc::pb::sorted_sets_client::SortedSetsClient;
use redis_tower_grpc::pb::{ZrangeRequest, ZrangeWithScoresRequest};
use tonic::Code;
use tonic::transport::Channel;
use tonic_types::StatusExt;

async fn client() -> SortedSetsClient<Channel> {
    SortedSetsClient::new(common::channel().await)
}

async fn seed(key: &'static str) {
    let redis = common::redis().await;
    redis.execute(Del::new(key)).await.unwrap();
    redis
        .execute(
            ZAdd::new(key)
                .member(2.5, "middle")
                .member(-1.0, "lowest")
                .member(f64::INFINITY, "highest"),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn zrange_returns_members_in_score_order() {
    seed("grpc:zsets:range").await;

    let members = client()
        .await
        .zrange(ZrangeRequest {
            key: Bytes::from_static(b"grpc:zsets:range"),
            start: 0,
            stop: -1,
        })
        .await
        .unwrap()
        .into_inner()
        .members;

    assert_eq!(
        members,
        vec![
            Bytes::from_static(b"lowest"),
            Bytes::from_static(b"middle"),
            Bytes::from_static(b"highest"),
        ]
    );
}

#[tokio::test]
async fn zrange_honors_negative_ranks() {
    seed("grpc:zsets:negative").await;

    let members = client()
        .await
        .zrange(ZrangeRequest {
            key: Bytes::from_static(b"grpc:zsets:negative"),
            start: -2,
            stop: -1,
        })
        .await
        .unwrap()
        .into_inner()
        .members;

    assert_eq!(
        members,
        vec![
            Bytes::from_static(b"middle"),
            Bytes::from_static(b"highest")
        ]
    );
}

#[tokio::test]
async fn zrange_with_scores_pairs_each_member_with_its_score() {
    seed("grpc:zsets:scores").await;

    let members = client()
        .await
        .zrange_with_scores(ZrangeWithScoresRequest {
            key: Bytes::from_static(b"grpc:zsets:scores"),
            start: 0,
            stop: -1,
        })
        .await
        .unwrap()
        .into_inner()
        .members;

    let pairs: Vec<(Bytes, f64)> = members
        .into_iter()
        .map(|entry| (entry.member, entry.score))
        .collect();
    assert_eq!(
        pairs,
        vec![
            (Bytes::from_static(b"lowest"), -1.0),
            (Bytes::from_static(b"middle"), 2.5),
            // An infinite score is a word on the wire, not a number.
            (Bytes::from_static(b"highest"), f64::INFINITY),
        ]
    );
}

#[tokio::test]
async fn zrange_of_a_missing_key_is_empty() {
    let redis = common::redis().await;
    redis.execute(Del::new("grpc:zsets:missing")).await.unwrap();
    let mut client = client().await;

    let plain = client
        .zrange(ZrangeRequest {
            key: Bytes::from_static(b"grpc:zsets:missing"),
            start: 0,
            stop: -1,
        })
        .await
        .unwrap()
        .into_inner();
    let scored = client
        .zrange_with_scores(ZrangeWithScoresRequest {
            key: Bytes::from_static(b"grpc:zsets:missing"),
            start: 0,
            stop: -1,
        })
        .await
        .unwrap()
        .into_inner();

    assert!(plain.members.is_empty());
    assert!(scored.members.is_empty());
}

#[tokio::test]
async fn zrange_with_scores_of_a_string_is_failed_precondition() {
    let redis = common::redis().await;
    redis
        .execute(Set::new("grpc:zsets:string", "not a sorted set"))
        .await
        .unwrap();

    let status = client()
        .await
        .zrange_with_scores(ZrangeWithScoresRequest {
            key: Bytes::from_static(b"grpc:zsets:string"),
            start: 0,
            stop: -1,
        })
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.get_details_error_info().unwrap().reason, "WRONGTYPE");
}
