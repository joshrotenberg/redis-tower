//! `redistower.v1.Keys` against a real Redis server.

mod common;

use std::collections::HashSet;

use bytes::Bytes;
use redis_tower::commands::{Del, LPush, MSet, Set};
use redis_tower_grpc::pb::ScanRequest;
use redis_tower_grpc::pb::keys_client::KeysClient;

/// Run one `Scan` to the end of its stream and return the pages.
async fn scan(request: ScanRequest) -> Vec<Vec<Bytes>> {
    let mut client = KeysClient::new(common::channel().await);
    let mut pages = client.scan(request).await.unwrap().into_inner();
    let mut collected = Vec::new();
    // `message` returning `None` is the stream ending with an OK status.
    while let Some(page) = pages.message().await.unwrap() {
        collected.push(page.keys);
    }
    collected
}

fn pattern(pattern: &'static [u8]) -> ScanRequest {
    ScanRequest {
        pattern: Some(Bytes::from_static(pattern)),
        ..Default::default()
    }
}

#[tokio::test]
async fn scan_returns_every_seeded_key_and_the_stream_ends() {
    let redis = common::redis().await;
    let seeded: HashSet<Bytes> = (0..500)
        .map(|n| Bytes::from(format!("grpc:keys:all:{n}")))
        .collect();
    let pairs: Vec<(Bytes, &str)> = seeded.iter().map(|key| (key.clone(), "v")).collect();
    redis.execute(MSet::new(pairs)).await.unwrap();

    let pages = scan(ScanRequest {
        count_hint: Some(50),
        ..pattern(b"grpc:keys:all:*")
    })
    .await;

    // 500 keys at 50 per page cannot arrive in one SCAN, so the cursor loop
    // ran on the server.
    assert!(
        pages.len() > 1,
        "expected several pages, got {}",
        pages.len()
    );
    assert!(pages.iter().all(|page| !page.is_empty()));
    let returned: HashSet<Bytes> = pages.into_iter().flatten().collect();
    assert_eq!(returned, seeded);
}

#[tokio::test]
async fn scan_with_no_match_ends_without_a_page() {
    let pages = scan(pattern(b"grpc:keys:nothing-is-named-this:*")).await;

    assert!(pages.is_empty(), "{pages:?}");
}

#[tokio::test]
async fn scan_applies_the_type_filter() {
    let redis = common::redis().await;
    redis
        .execute(Set::new("grpc:keys:typed:string", "v"))
        .await
        .unwrap();
    redis
        .execute(Del::new("grpc:keys:typed:list"))
        .await
        .unwrap();
    redis
        .execute(LPush::new("grpc:keys:typed:list", "element"))
        .await
        .unwrap();

    let pages = scan(ScanRequest {
        type_filter: Some("list".to_owned()),
        ..pattern(b"grpc:keys:typed:*")
    })
    .await;

    let returned: Vec<Bytes> = pages.into_iter().flatten().collect();
    assert_eq!(returned, [Bytes::from_static(b"grpc:keys:typed:list")]);
}

#[tokio::test]
async fn scan_is_binary_safe_for_keys_and_patterns() {
    const KEY: &[u8] = b"grpc:keys:\xff\x00\r\nbinary";
    let redis = common::redis().await;
    redis.execute(Set::new(KEY, "v")).await.unwrap();

    let pages = scan(pattern(b"grpc:keys:\xff\x00*")).await;

    let returned: Vec<Bytes> = pages.into_iter().flatten().collect();
    assert_eq!(returned, [Bytes::from_static(KEY)]);
}
