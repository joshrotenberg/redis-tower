//! `redistower.v1.Streams` against a real Redis server.

mod common;

use std::time::Duration;

use bytes::Bytes;
use redis_tower::commands::{Del, XGroupCreate, XPendingSummary, XRange};
use redis_tower_grpc::pb::streams_client::StreamsClient;
use redis_tower_grpc::pb::xreadgroup_request::Action;
use redis_tower_grpc::pb::xreadgroup_response::Event;
use redis_tower_grpc::pb::{
    StreamField, XaddRequest, XreadgroupAck, XreadgroupAcked, XreadgroupDelivery,
    XreadgroupRequest, XreadgroupResponse, XreadgroupStart,
};
use redis_tower_grpc::{DOMAIN_ADAPTER, DOMAIN_REDIS};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Code, Status, Streaming};
use tonic_types::StatusExt;

const GROUP: &[u8] = b"workers";

async fn client() -> StreamsClient<Channel> {
    StreamsClient::new(common::channel().await)
}

/// Delete `stream`, recreate it empty, and create [`GROUP`] on it.
async fn fresh_stream(stream: &'static [u8]) {
    let redis = common::redis().await;
    redis.execute(Del::new(stream)).await.unwrap();
    redis
        .execute(XGroupCreate::new(stream, GROUP, "$").mkstream())
        .await
        .unwrap();
}

/// XADD one entry through the gRPC service and return its ID.
async fn xadd(stream: &'static [u8], value: &'static str) -> String {
    let request = XaddRequest {
        key: Bytes::from_static(stream),
        fields: vec![StreamField {
            field: Bytes::from_static(b"payload"),
            value: Bytes::from_static(value.as_bytes()),
        }],
    };
    client().await.xadd(request).await.unwrap().into_inner().id
}

/// The group's pending count and the IDs bounding its pending list.
async fn pending(stream: &'static [u8]) -> (i64, Option<String>, Option<String>) {
    let redis = common::redis().await;
    let summary = redis
        .execute(XPendingSummary::new(stream, GROUP))
        .await
        .unwrap();
    (summary.count, summary.min_id, summary.max_id)
}

/// One open `Xreadgroup` call, as a client would hold it.
struct ConsumerCall {
    requests: mpsc::Sender<XreadgroupRequest>,
    responses: Streaming<XreadgroupResponse>,
}

impl ConsumerCall {
    /// Open the call and send `first` as its first message.
    async fn open(first: Action) -> Result<Self, Status> {
        let (requests, outbound) = mpsc::channel(16);
        requests
            .send(XreadgroupRequest {
                action: Some(first),
            })
            .await
            .unwrap();
        let responses = client()
            .await
            .xreadgroup(ReceiverStream::new(outbound))
            .await?
            .into_inner();
        Ok(Self {
            requests,
            responses,
        })
    }

    async fn start(consumer: &'static [u8], streams: &[&'static [u8]]) -> Self {
        Self::open(start(consumer, streams)).await.unwrap()
    }

    async fn next(&mut self) -> Result<Option<Event>, Status> {
        let response = tokio::time::timeout(Duration::from_secs(10), self.responses.message())
            .await
            .expect("no response within 10 seconds")?;
        Ok(response.map(|response| response.event.expect("a response carries an event")))
    }

    async fn delivery(&mut self) -> XreadgroupDelivery {
        match self.next().await.unwrap() {
            Some(Event::Delivery(delivery)) => delivery,
            other => panic!("expected a delivery, got {other:?}"),
        }
    }

    /// Acknowledge `ids` and wait for the server to confirm.
    async fn ack(&mut self, stream: &'static [u8], ids: &[&str]) -> XreadgroupAcked {
        self.send(Action::Ack(XreadgroupAck {
            stream: Bytes::from_static(stream),
            ids: ids.iter().map(|id| (*id).to_owned()).collect(),
        }))
        .await;
        match self.next().await.unwrap() {
            Some(Event::Acked(acked)) => acked,
            other => panic!("expected an ack confirmation, got {other:?}"),
        }
    }

    /// Close the request stream and wait for the call to end with OK.
    async fn finish(self) {
        let Self {
            requests,
            mut responses,
        } = self;
        drop(requests);
        let end = tokio::time::timeout(Duration::from_secs(10), responses.message())
            .await
            .expect("the call did not end");
        assert_eq!(end.unwrap(), None);
    }

    async fn send(&self, action: Action) {
        self.requests
            .send(XreadgroupRequest {
                action: Some(action),
            })
            .await
            .unwrap();
    }
}

fn start(consumer: &'static [u8], streams: &[&'static [u8]]) -> Action {
    Action::Start(XreadgroupStart {
        group: Bytes::from_static(GROUP),
        consumer: Bytes::from_static(consumer),
        streams: streams.iter().map(|key| Bytes::from_static(key)).collect(),
        batch_size: None,
    })
}

fn assert_adapter_reason(status: &Status, code: Code, reason: &str) {
    assert_eq!(status.code(), code, "{status:?}");
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.domain, DOMAIN_ADAPTER);
    assert_eq!(info.reason, reason);
}

#[tokio::test]
async fn xadd_appends_an_entry_and_returns_its_id() {
    const STREAM: &[u8] = b"grpc:streams:xadd";
    fresh_stream(STREAM).await;

    let id = xadd(STREAM, "hello").await;

    let redis = common::redis().await;
    let entries = redis.execute(XRange::new(STREAM, "-", "+")).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, id);
    assert_eq!(
        entries[0].fields,
        [(Bytes::from_static(b"payload"), Bytes::from_static(b"hello"))]
    );
}

#[tokio::test]
async fn xadd_without_fields_is_invalid_argument() {
    let request = XaddRequest {
        key: Bytes::from_static(b"grpc:streams:xadd-empty"),
        fields: Vec::new(),
    };

    let status = client().await.xadd(request).await.unwrap_err();

    assert_adapter_reason(&status, Code::InvalidArgument, "NO_FIELDS");
}

#[tokio::test]
async fn acked_entries_leave_the_pending_list_and_unacked_ones_stay() {
    const STREAM: &[u8] = b"grpc:streams:acks";
    fresh_stream(STREAM).await;
    let ids = [
        xadd(STREAM, "one").await,
        xadd(STREAM, "two").await,
        xadd(STREAM, "three").await,
    ];

    let mut call = ConsumerCall::start(b"consumer-1", &[STREAM]).await;
    for (id, value) in ids.iter().zip(["one", "two", "three"]) {
        let delivery = call.delivery().await;
        assert!(!delivery.redelivered);
        let entry = delivery.entry.unwrap();
        assert_eq!(entry.stream, STREAM);
        assert_eq!(&entry.id, id);
        assert_eq!(entry.fields[0].value, value);
    }
    // Delivered is not acknowledged: all three are pending.
    assert_eq!(pending(STREAM).await.0, 3);

    let acked = call.ack(STREAM, &[&ids[0], &ids[1]]).await;
    assert_eq!(acked.stream, STREAM);
    assert_eq!(acked.ids, ids[..2]);
    assert_eq!(acked.acknowledged, 2);
    // The entry that was not acked is still pending, and it is that one.
    assert_eq!(
        pending(STREAM).await,
        (1, Some(ids[2].clone()), Some(ids[2].clone()))
    );

    // Acknowledging an entry twice is reported, not hidden.
    let again = call.ack(STREAM, &[&ids[0], &ids[2]]).await;
    assert_eq!(again.acknowledged, 1);
    assert_eq!(pending(STREAM).await, (0, None, None));
}

#[tokio::test]
async fn an_unacked_entry_is_redelivered_on_the_next_call() {
    const STREAM: &[u8] = b"grpc:streams:redelivery";
    fresh_stream(STREAM).await;
    let first = xadd(STREAM, "first").await;
    let second = xadd(STREAM, "second").await;

    let mut call = ConsumerCall::start(b"consumer-1", &[STREAM]).await;
    assert_eq!(call.delivery().await.entry.unwrap().id, first);
    assert_eq!(call.delivery().await.entry.unwrap().id, second);
    call.ack(STREAM, &[&first]).await;
    // The caller stops without acknowledging `second`. Waiting for the call
    // to end means the first consumer's connection is closed before the next
    // call starts, so the two never read at the same time.
    call.finish().await;

    let mut call = ConsumerCall::start(b"consumer-1", &[STREAM]).await;
    let delivery = call.delivery().await;
    assert!(delivery.redelivered);
    assert_eq!(delivery.entry.unwrap().id, second);

    // An entry added while the consumer is blocked arrives as a new one.
    let third = xadd(STREAM, "third").await;
    let delivery = call.delivery().await;
    assert!(!delivery.redelivered);
    assert_eq!(delivery.entry.unwrap().id, third);

    call.ack(STREAM, &[&second, &third]).await;
    assert_eq!(pending(STREAM).await.0, 0);
}

#[tokio::test]
async fn one_call_reads_several_streams() {
    const LEFT: &[u8] = b"grpc:streams:multi:left";
    const RIGHT: &[u8] = b"grpc:streams:multi:right";
    fresh_stream(LEFT).await;
    fresh_stream(RIGHT).await;
    let left = xadd(LEFT, "l").await;
    let right = xadd(RIGHT, "r").await;

    let mut call = ConsumerCall::start(b"consumer-1", &[LEFT, RIGHT]).await;
    let mut seen = [
        call.delivery().await.entry.unwrap(),
        call.delivery().await.entry.unwrap(),
    ];
    seen.sort_by(|a, b| a.stream.cmp(&b.stream));
    assert_eq!((&seen[0].stream[..], &seen[0].id), (LEFT, &left));
    assert_eq!((&seen[1].stream[..], &seen[1].id), (RIGHT, &right));

    assert_eq!(call.ack(LEFT, &[&left]).await.acknowledged, 1);
    assert_eq!(call.ack(RIGHT, &[&right]).await.acknowledged, 1);
    assert_eq!(pending(LEFT).await.0, 0);
    assert_eq!(pending(RIGHT).await.0, 0);
}

#[tokio::test]
async fn closing_the_request_stream_ends_the_call_normally() {
    const STREAM: &[u8] = b"grpc:streams:half-close";
    fresh_stream(STREAM).await;
    let id = xadd(STREAM, "only").await;

    let mut call = ConsumerCall::start(b"consumer-1", &[STREAM]).await;
    assert_eq!(call.delivery().await.entry.unwrap().id, id);
    call.finish().await;
    // Nothing was acknowledged on the way out.
    assert_eq!(pending(STREAM).await.0, 1);
}

#[tokio::test]
async fn the_first_message_must_be_start() {
    let ack = Action::Ack(XreadgroupAck {
        stream: Bytes::from_static(b"grpc:streams:no-start"),
        ids: vec!["0-1".to_owned()],
    });

    let status = ConsumerCall::open(ack).await.err().unwrap();

    assert_adapter_reason(&status, Code::InvalidArgument, "START_REQUIRED");
}

#[tokio::test]
async fn a_second_start_ends_the_call_with_invalid_argument() {
    const STREAM: &[u8] = b"grpc:streams:second-start";
    fresh_stream(STREAM).await;
    let mut call = ConsumerCall::start(b"consumer-1", &[STREAM]).await;

    call.send(start(b"consumer-1", &[STREAM])).await;

    let status = call.next().await.unwrap_err();
    assert_adapter_reason(&status, Code::InvalidArgument, "ACK_REQUIRED");
}

#[tokio::test]
async fn an_ack_for_a_stream_the_call_does_not_read_is_invalid_argument() {
    const STREAM: &[u8] = b"grpc:streams:foreign-ack";
    fresh_stream(STREAM).await;
    let mut call = ConsumerCall::start(b"consumer-1", &[STREAM]).await;

    call.send(Action::Ack(XreadgroupAck {
        stream: Bytes::from_static(b"grpc:streams:some-other-stream"),
        ids: vec!["0-1".to_owned()],
    }))
    .await;

    let status = call.next().await.unwrap_err();
    assert_adapter_reason(&status, Code::InvalidArgument, "UNKNOWN_STREAM");
}

#[tokio::test]
async fn a_missing_group_is_not_found_with_the_redis_prefix() {
    const STREAM: &[u8] = b"grpc:streams:no-group";
    common::redis()
        .await
        .execute(Del::new(STREAM))
        .await
        .unwrap();

    let mut call = ConsumerCall::start(b"consumer-1", &[STREAM]).await;

    let status = call.next().await.unwrap_err();
    assert_eq!(status.code(), Code::NotFound, "{status:?}");
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.domain, DOMAIN_REDIS);
    assert_eq!(info.reason, "NOGROUP");
}
