//! Managed stream consumer for Redis Streams.
//!
//! Wraps XREADGROUP into a Rust [`Stream`](futures::Stream) with automatic
//! acknowledgement and consumer group management.
//!
//! # Acknowledgement semantics
//!
//! With [`ConsumerConfig::auto_ack`] enabled, an item is acknowledged when the
//! returned stream is polled again after yielding it. Dropping the stream
//! before that next poll leaves the item pending so another consumer can
//! recover it. Advancing the stream is only a delivery acknowledgement; it
//! cannot prove that arbitrary application-side processing succeeded. Use
//! `auto_ack: false` and send [`XAck`] explicitly when the application must
//! decide whether processing was successful.
//!
//! # Example
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{
//!     commands::XAck,
//!     consumer::{ConsumerConfig, StreamConsumer},
//!     RedisConnection,
//! };
//! use tokio_stream::StreamExt;
//!
//! let read_conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let mut ack_conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let consumer = StreamConsumer::new("my-group", "worker-1", ["my-stream"])
//!     .config(ConsumerConfig {
//!         batch_size: 20,
//!         // Manual acknowledgement lets the application define success.
//!         auto_ack: false,
//!         ..Default::default()
//!     });
//!
//! // The stream is not `Unpin`, so pin it before polling.
//! let mut stream = Box::pin(consumer.into_stream(read_conn));
//! while let Some(msg) = stream.next().await {
//!     let msg = msg?;
//!     // Process before acknowledging. The stream owns its blocking read
//!     // connection, so manual ACKs use a separate connection.
//!     println!("{}: {} fields", msg.id, msg.fields.len());
//!     ack_conn
//!         .execute(XAck::new(&msg.stream, "my-group", &msg.id))
//!         .await?;
//! }
//! # Ok(())
//! # }
//! ```

use std::collections::HashMap;

use bytes::Bytes;
use redis_tower_commands::{CommandArg, XAck, XAutoClaim, XGroupCreate, XReadGroup};
use redis_tower_core::{Command, Frame, RedisConnection, RedisError};

/// A message received from a Redis stream.
#[derive(Debug, Clone)]
pub struct StreamMessage {
    /// The stream key this message came from.
    pub stream: Bytes,
    /// The message ID (e.g., "1234567890-0").
    pub id: String,
    /// Field-value pairs in the message.
    pub fields: Vec<(Bytes, Bytes)>,
}

/// Configuration for the [`StreamConsumer`].
///
/// # Defaults
///
/// - `batch_size`: 10
/// - `block_ms`: `Some(5000)` (5 seconds)
/// - `auto_ack`: `true`
/// - `claim_idle_ms`: `None`
/// - `create_group`: `true`
#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    /// Max messages per XREADGROUP call (COUNT). Default: 10.
    pub batch_size: u64,
    /// Block timeout in milliseconds. `None` for non-blocking. Default: `Some(5000)`.
    pub block_ms: Option<u64>,
    /// Automatically XACK each message when the stream is polled again after
    /// yielding it. Default: true.
    ///
    /// This acknowledges delivery through the pull stream, not successful
    /// completion of arbitrary application-side processing. Set this to
    /// `false` and issue [`XAck`] explicitly for application-controlled
    /// acknowledgement.
    pub auto_ack: bool,
    /// If set, claim idle messages older than this many ms via XAUTOCLAIM on startup.
    pub claim_idle_ms: Option<u64>,
    /// Create the consumer group if it does not exist. Default: true.
    pub create_group: bool,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            batch_size: 10,
            block_ms: Some(5000),
            auto_ack: true,
            claim_idle_ms: None,
            create_group: true,
        }
    }
}

/// A managed Redis Streams consumer that yields messages as a Rust [`Stream`](futures::Stream).
///
/// On startup the consumer optionally creates the consumer group,
/// pages through each stream's pending entries once, and then reads new entries
/// (id `">"`). When `auto_ack` is enabled each message is acknowledged when
/// the caller polls the stream again after receiving it. Dropping the stream
/// before that next poll leaves the message pending.
pub struct StreamConsumer {
    group: CommandArg,
    consumer: CommandArg,
    streams: Vec<CommandArg>,
    config: ConsumerConfig,
}

impl StreamConsumer {
    /// Create a new consumer for the given group, consumer name, and stream keys.
    pub fn new(
        group: impl Into<CommandArg>,
        consumer: impl Into<CommandArg>,
        streams: impl IntoIterator<Item = impl Into<CommandArg>>,
    ) -> Self {
        Self {
            group: group.into(),
            consumer: consumer.into(),
            streams: streams.into_iter().map(Into::into).collect(),
            config: ConsumerConfig::default(),
        }
    }

    /// Replace the default configuration.
    pub fn config(mut self, config: ConsumerConfig) -> Self {
        self.config = config;
        self
    }

    /// Start consuming. Returns a [`Stream`](futures::Stream) of [`StreamMessage`] results.
    ///
    /// The returned stream takes exclusive ownership of the connection. On
    /// startup it:
    ///
    /// 1. Creates the consumer group (if `create_group` is true), ignoring
    ///    "BUSYGROUP" errors when the group already exists.
    /// 2. Optionally runs XAUTOCLAIM to reclaim idle messages. With manual
    ///    acknowledgements these are delivered during the pending pass.
    /// 3. Reads pending history once, advancing by ID independently for each
    ///    stream. Manual acknowledgements can be delayed without holding up new
    ///    messages. Unacknowledged messages remain pending for the next startup.
    /// 4. Enters a loop reading new messages (id `">"`) with the configured
    ///    COUNT and BLOCK settings.
    /// 5. If `auto_ack` is true, sends XACK when the caller advances the
    ///    stream after a yielded message.
    pub fn into_stream(
        self,
        mut conn: RedisConnection,
    ) -> impl futures::Stream<Item = Result<StreamMessage, RedisError>> {
        let group = self.group;
        let consumer = self.consumer;
        let streams = self.streams;
        let config = self.config;

        async_stream::try_stream! {
            // 1. Create consumer groups if requested.
            if config.create_group {
                for stream_key in &streams {
                    let cmd = XGroupCreate::new(stream_key, &group, "0").mkstream();
                    match conn.execute(cmd).await {
                        Ok(()) => {}
                        Err(RedisError::Redis(ref msg)) if msg.contains("BUSYGROUP") => {
                            // Group already exists -- not an error.
                        }
                        Err(e) => Err(e)?,
                    }
                }
            }

            // 2. Claim idle messages if configured.
            if let Some(idle_ms) = config.claim_idle_ms {
                for stream_key in &streams {
                    let mut start = "0-0".to_string();
                    loop {
                        let cmd = XAutoClaim::new(
                            stream_key,
                            &group,
                            &consumer,
                            idle_ms,
                            &start,
                        )
                        .count(config.batch_size);
                        let next = if config.auto_ack {
                            let result = conn.execute(cmd).await?;
                            for entry in result.entries {
                                let id = entry.id;
                                yield StreamMessage {
                                    stream: stream_key.clone().into_bytes(),
                                    id: id.clone(),
                                    fields: entry.fields,
                                };
                                let ack = XAck::new(stream_key, &group, &id);
                                conn.execute(ack).await?;
                            }
                            result.next_start_id
                        } else {
                            // Only the history read should fetch the body and
                            // increment the delivery count for a manual ACK.
                            conn.execute(ClaimPendingIds(cmd)).await?
                        };

                        if next == "0-0" {
                            break;
                        }
                        start = next;
                    }
                }
            }

            // Redis returns IDs strictly greater than the supplied history ID.
            // Match by key, since replies may omit streams or use RESP3 maps.
            let mut history = Some(HashMap::<Bytes, CommandArg>::new());
            loop {
                let cmd = build_xreadgroup(&group, &consumer, &streams, history.as_ref(), &config);
                let response = conn.execute(cmd).await?;
                if let Some(cursors) = &mut history {
                    if response.iter().all(|(_, entries)| entries.is_empty()) {
                        history = None;
                        continue;
                    }
                    for (key, entries) in &response {
                        if let Some(last) = entries.last() {
                            cursors.insert(key.clone(), (&last.id).into());
                        }
                    }
                }

                for (stream_key, entries) in response {
                    for entry in entries {
                        let msg = StreamMessage {
                            stream: stream_key.clone(),
                            id: entry.id.clone(),
                            fields: entry.fields,
                        };
                        let ack_stream = stream_key.clone();
                        let ack_id = msg.id.clone();
                        yield msg;
                        if config.auto_ack {
                            let ack = XAck::new(&ack_stream, &group, &ack_id);
                            conn.execute(ack).await?;
                        }
                    }
                }
            }
        }
    }
}

// JUSTID changes the entry array from payloads to IDs. The startup scan
// needs only the cursor, including on Redis 6.2 which omits deleted IDs.
struct ClaimPendingIds(XAutoClaim);

impl Command for ClaimPendingIds {
    type Response = String;

    fn name(&self) -> &str {
        self.0.name()
    }

    fn to_frame(&self) -> Frame {
        let Frame::Array(Some(mut args)) = self.0.to_frame() else {
            unreachable!("XAUTOCLAIM is an array command");
        };
        args.push(redis_tower_protocol::helpers::bulk("JUSTID"));
        Frame::Array(Some(args))
    }

    fn parse_response(&self, frame: Frame) -> Result<String, RedisError> {
        if let Frame::Array(Some(items)) = &frame
            && let [Frame::BulkString(Some(cursor)), Frame::Array(Some(_)), ..] = items.as_slice()
            && let Ok(id) = std::str::from_utf8(cursor)
        {
            return Ok(id.to_owned());
        }
        Err(RedisError::UnexpectedResponse {
            expected: "XAUTOCLAIM cursor and array of IDs",
            actual: format!("{frame:?}"),
        })
    }
}

/// Only block once the pending pass has finished.
fn build_xreadgroup(
    group: &CommandArg,
    consumer: &CommandArg,
    streams: &[CommandArg],
    history: Option<&HashMap<Bytes, CommandArg>>,
    config: &ConsumerConfig,
) -> XReadGroup {
    let (first, rest) = streams
        .split_first()
        .expect("at least one stream key is required");
    let mut cmd = XReadGroup::new(group, consumer, first).count(config.batch_size);
    if let Some(cursors) = history {
        let cursor = |key: &CommandArg| {
            cursors
                .get(key.as_bytes())
                .cloned()
                .unwrap_or_else(|| CommandArg::from_static(b"0"))
        };
        cmd = cmd.with_id(cursor(first));
        for key in rest {
            cmd = cmd.stream(key, cursor(key));
        }
    } else {
        for key in rest {
            cmd = cmd.stream(key, ">");
        }
        if let Some(ms) = config.block_ms {
            cmd = cmd.block(ms);
        }
    }
    cmd
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use futures::{SinkExt, StreamExt};
    use redis_tower_core::{RedisStream, RespCodec};
    use redis_tower_protocol::helpers::{array, bulk};
    use tokio_util::codec::Framed;

    // Verify the cursor sent on every page, including an empty page for a
    // stream whose last ID is larger than the other stream's remaining IDs.
    async fn check_pending_pages(
        keys: &[&str],
        pages: &[&[(&str, &str)]],
        auto_ack: bool,
        claim: bool,
    ) {
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let conn = RedisConnection::from_stream(RedisStream::Unix(client));
        let mut peer = Framed::new(server, RespCodec::new());
        let consumer = StreamConsumer::new("g", "c", keys.iter().copied()).config(ConsumerConfig {
            create_group: false,
            batch_size: 1,
            auto_ack,
            claim_idle_ms: claim.then_some(100),
            block_ms: None,
        });
        let mut stream = Box::pin(consumer.into_stream(conn));
        let read = async {
            for page in pages {
                for &(key, id) in *page {
                    let msg = stream.next().await.unwrap().unwrap();
                    assert_eq!(msg.stream, key);
                    assert_eq!(msg.id, id);
                }
            }
        };
        let serve = async {
            if claim {
                let cmd = peer.next().await.unwrap().unwrap();
                assert_eq!(cmd.as_array().unwrap()[0].as_str(), Some("XAUTOCLAIM"));
                assert_eq!(cmd.as_array().unwrap().last(), Some(&bulk("JUSTID")));
                peer.send(array(vec![bulk("0-0"), array(vec![bulk("1-0")])]))
                    .await
                    .unwrap();
            }
            let mut ids = vec!["0"; keys.len()];
            for (index, page) in pages.iter().enumerate() {
                let request = peer.next().await.unwrap().unwrap();
                let mut args = vec!["XREADGROUP", "GROUP", "g", "c", "COUNT", "1", "STREAMS"];
                args.extend_from_slice(keys);
                args.extend_from_slice(&ids);
                assert_eq!(request, array(args.into_iter().map(bulk).collect()));
                let mut reply = Vec::new();
                for &(key, id) in *page {
                    ids[keys.iter().position(|k| *k == key).unwrap()] = id;
                    let entry = array(vec![bulk(id), array(vec![bulk("k"), bulk("v")])]);
                    reply.push(array(vec![bulk(key), array(vec![entry])]));
                }
                peer.send(array(reply)).await.unwrap();
                if page.is_empty() {
                    ids.fill(">");
                } else if auto_ack && index + 1 < pages.len() {
                    for &(key, id) in *page {
                        let ack = peer.next().await.unwrap().unwrap();
                        assert_eq!(
                            ack,
                            array(vec![bulk("XACK"), bulk(key), bulk("g"), bulk(id)])
                        );
                        peer.send(Frame::Integer(1)).await.unwrap();
                    }
                }
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            tokio::join!(read, serve);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn pending_drain_reaches_new_entries_with_or_without_ack() {
        for auto_ack in [false, true] {
            check_pending_pages(
                &["a"],
                &[&[("a", "1-0")], &[], &[("a", "2-0")]],
                auto_ack,
                false,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn manual_ack_yields_claimed_entries_only_once() {
        check_pending_pages(
            &["a"],
            &[&[("a", "1-0")], &[], &[("a", "2-0")]],
            false,
            true,
        )
        .await;
    }

    #[tokio::test]
    async fn pending_drain_has_independent_stream_cursors() {
        check_pending_pages(
            &["a", "b"],
            &[
                &[("b", "1-0"), ("a", "99-0")],
                &[("b", "2-0")],
                &[],
                &[("a", "100-0")],
            ],
            false,
            false,
        )
        .await;
    }
}
