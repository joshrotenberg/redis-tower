//! `redistower.v1.PubSub` against a real Redis server.

mod common;

use std::time::Duration;

use bytes::Bytes;
use redis_tower::commands::PubSubNumSub;
use redis_tower_grpc::DOMAIN_ADAPTER;
use redis_tower_grpc::pb::pub_sub_client::PubSubClient;
use redis_tower_grpc::pb::subscribe_response::Event;
use redis_tower_grpc::pb::{
    PubSubMessage, PublishRequest, SubscribeRequest, SubscribeResponse, Subscribed,
};
use tonic::transport::Channel;
use tonic::{Code, Streaming};
use tonic_types::StatusExt;

async fn client() -> PubSubClient<Channel> {
    PubSubClient::new(common::channel().await)
}

/// Subscribe and read the confirmation, which must be the first message.
async fn subscribe(request: SubscribeRequest) -> Streaming<SubscribeResponse> {
    let mut events = client()
        .await
        .subscribe(request)
        .await
        .unwrap()
        .into_inner();
    let first = events.message().await.unwrap().unwrap();
    assert_eq!(first.event, Some(Event::Subscribed(Subscribed {})));
    events
}

fn channels(names: &[&'static [u8]]) -> SubscribeRequest {
    SubscribeRequest {
        channels: names.iter().map(|name| Bytes::from_static(name)).collect(),
        ..Default::default()
    }
}

/// Publish through the gRPC service and return the receiver count.
async fn publish(channel: &'static [u8], payload: impl Into<Bytes>) -> u64 {
    let request = PublishRequest {
        channel: Bytes::from_static(channel),
        payload: payload.into(),
    };
    client()
        .await
        .publish(request)
        .await
        .unwrap()
        .into_inner()
        .receivers
}

async fn next_message(events: &mut Streaming<SubscribeResponse>) -> PubSubMessage {
    match events.message().await.unwrap().unwrap().event {
        Some(Event::Message(message)) => message,
        other => panic!("expected a message, got {other:?}"),
    }
}

/// How many connections Redis has subscribed to `channel`, asked directly.
async fn subscribers(channel: &'static [u8]) -> i64 {
    let redis = common::redis().await;
    let counts = redis
        .execute(PubSubNumSub::with_channels([channel]))
        .await
        .unwrap();
    assert_eq!(counts.len(), 1);
    counts[0].1
}

/// Wait for Redis to report `expected` subscribers on `channel`.
async fn wait_for_subscribers(channel: &'static [u8], expected: i64) {
    for _ in 0..200 {
        if subscribers(channel).await == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "{} still has {} subscribers, expected {expected}",
        String::from_utf8_lossy(channel),
        subscribers(channel).await
    );
}

#[tokio::test]
async fn a_message_published_after_subscribed_arrives() {
    const CHANNEL: &[u8] = b"grpc:pubsub:\xff\x00binary-channel";
    let mut events = subscribe(channels(&[CHANNEL])).await;

    // No sleep: `Subscribed` already means Redis confirmed the subscription.
    let receivers = publish(CHANNEL, &b"\x00\xfepayload\r\n"[..]).await;

    assert_eq!(receivers, 1);
    let message = next_message(&mut events).await;
    assert_eq!(message.channel, CHANNEL);
    assert_eq!(message.payload, &b"\x00\xfepayload\r\n"[..]);
    assert_eq!(message.pattern, None);
}

#[tokio::test]
async fn a_pattern_subscription_reports_the_pattern_that_matched() {
    let mut events = subscribe(SubscribeRequest {
        patterns: vec![Bytes::from_static(b"grpc:pubsub:pattern:*")],
        ..Default::default()
    })
    .await;

    publish(b"grpc:pubsub:pattern:one", "hello").await;

    let message = next_message(&mut events).await;
    assert_eq!(message.channel, &b"grpc:pubsub:pattern:one"[..]);
    assert_eq!(message.payload, &b"hello"[..]);
    assert_eq!(
        message.pattern,
        Some(Bytes::from_static(b"grpc:pubsub:pattern:*"))
    );
}

#[tokio::test]
async fn messages_arrive_in_publish_order() {
    const CHANNEL: &[u8] = b"grpc:pubsub:ordered";
    let mut events = subscribe(channels(&[CHANNEL])).await;

    for n in 0..100 {
        publish(CHANNEL, n.to_string()).await;
    }

    for n in 0..100 {
        assert_eq!(next_message(&mut events).await.payload, n.to_string());
    }
}

#[tokio::test]
async fn cancelling_the_call_unsubscribes_on_the_redis_side() {
    const CHANNEL: &[u8] = b"grpc:pubsub:cancelled";
    assert_eq!(subscribers(CHANNEL).await, 0);

    let events = subscribe(channels(&[CHANNEL])).await;
    assert_eq!(subscribers(CHANNEL).await, 1);

    // Dropping the response stream is how a tonic client cancels a call.
    drop(events);

    wait_for_subscribers(CHANNEL, 0).await;
    assert_eq!(publish(CHANNEL, "nobody is listening").await, 0);
}

#[tokio::test]
async fn subscribing_to_nothing_is_invalid_argument() {
    let status = client()
        .await
        .subscribe(SubscribeRequest::default())
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.domain, DOMAIN_ADAPTER);
    assert_eq!(info.reason, "NO_SUBSCRIPTIONS");
}

/// A subscriber that stops reading is not given a stream with a hole in it.
/// It gets every message up to the overflow, in order, then a status.
#[tokio::test]
async fn a_slow_subscriber_is_ended_with_resource_exhausted_and_no_gap() {
    const CHANNEL: &[u8] = b"grpc:pubsub:slow";
    let mut events = subscribe(SubscribeRequest {
        buffer_limit: Some(4),
        ..channels(&[CHANNEL])
    })
    .await;

    // Publish without reading. HTTP/2 flow control absorbs the first few
    // megabytes; after that the server's 4-message buffer fills and it gives
    // up on this subscriber, which shows on the Redis side as the receiver
    // count dropping to zero.
    let payload = Bytes::from(vec![b'x'; 256 * 1024]);
    let mut published = 0u32;
    loop {
        assert!(published < 2000, "the subscription was never ended");
        let mut numbered = published.to_be_bytes().to_vec();
        numbered.extend_from_slice(&payload);
        if publish(CHANNEL, numbered).await == 0 {
            break;
        }
        published += 1;
    }
    wait_for_subscribers(CHANNEL, 0).await;

    // Now read. Every message that arrives is the next one in order.
    let mut expected = 0u32;
    let status = loop {
        match events.message().await {
            Ok(Some(response)) => {
                let Some(Event::Message(message)) = response.event else {
                    panic!("expected a message");
                };
                assert_eq!(message.payload[..4], expected.to_be_bytes());
                expected += 1;
            }
            Ok(None) => panic!("the stream ended without saying why"),
            Err(status) => break status,
        }
    };

    assert!(
        expected > 0 && expected < published,
        "{expected} of {published}"
    );
    assert_eq!(status.code(), Code::ResourceExhausted);
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.domain, DOMAIN_ADAPTER);
    assert_eq!(info.reason, "SLOW_SUBSCRIBER");
}
