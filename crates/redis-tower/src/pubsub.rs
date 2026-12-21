//! Redis Pub/Sub support.
//!
//! Provides [`PubSubConnection`], which consumes a [`RedisConnection`] and
//! exposes an async [`Stream`] of [`PubSubMessage`] values.
//! Supports channel subscriptions, pattern subscriptions, and shard
//! subscriptions (Redis 7+).
//!
//! # Example
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower::{PubSubConnection, RedisConnection};
//! use tokio_stream::StreamExt;
//!
//! let conn = RedisConnection::connect("127.0.0.1:6379").await?;
//! let mut pubsub = PubSubConnection::from_connection(conn)?;
//! pubsub.subscribe(&["events"]).await?;
//!
//! while let Some(msg) = pubsub.next().await {
//!     let msg = msg?;
//!     println!("{}: {:?}", msg.channel, msg.payload);
//! }
//! # Ok(())
//! # }
//! ```

use std::collections::{BTreeSet, HashSet, VecDeque};
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::SinkExt;
use redis_tower_core::{Frame, RedisConnection, RedisError};
use redis_tower_protocol::helpers::{array, bulk};
use tokio_stream::{Stream, StreamExt};
use tokio_util::codec::Framed;

use redis_tower_core::RedisStream;
use redis_tower_protocol::{ProtocolError, RespCodec};

use crate::reconnect::{ConnectionFactory, ReconnectConfig, connect_with_timeout};

/// Channel representation used by the text and binary Pub/Sub APIs.
///
/// `String` retains the text API's lossy UTF-8 decoding; `Bytes` preserves
/// every wire byte. Applications normally use the concrete type aliases.
pub trait PubSubName: Clone + Ord + Send + Sync + Unpin + 'static {
    /// Decode a received channel or pattern name.
    fn from_name_bytes(bytes: &[u8]) -> Self;
    /// Return this name's wire representation.
    fn name_bytes(&self) -> &[u8];
}

impl PubSubName for String {
    fn from_name_bytes(bytes: &[u8]) -> Self {
        String::from_utf8_lossy(bytes).into_owned()
    }
    fn name_bytes(&self) -> &[u8] {
        self.as_bytes()
    }
}
impl PubSubName for Bytes {
    fn from_name_bytes(bytes: &[u8]) -> Self {
        Bytes::copy_from_slice(bytes)
    }
    fn name_bytes(&self) -> &[u8] {
        self.as_ref()
    }
}

/// Pub/Sub message with text channel and pattern names.
#[derive(Debug, Clone)]
pub struct PubSubMessage {
    /// Message family.
    pub kind: MessageKind,
    /// Received channel name.
    pub channel: String,
    /// Matching pattern, for pattern subscriptions.
    pub pattern: Option<String>,
    /// Message payload.
    pub payload: Bytes,
}

impl From<NamedPubSubMessage<String>> for PubSubMessage {
    fn from(message: NamedPubSubMessage<String>) -> Self {
        Self {
            kind: message.kind,
            channel: message.channel,
            pattern: message.pattern,
            payload: message.payload,
        }
    }
}
/// Pub/Sub message preserving binary channel and pattern names.
pub type BinaryPubSubMessage = NamedPubSubMessage<Bytes>;
/// Confirmed text subscriptions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Subscriptions {
    /// Channels from `SUBSCRIBE`.
    pub channels: BTreeSet<String>,
    /// Patterns from `PSUBSCRIBE`.
    pub patterns: BTreeSet<String>,
    /// Shard channels from `SSUBSCRIBE`.
    pub shard_channels: BTreeSet<String>,
}

impl From<&NamedSubscriptions<String>> for Subscriptions {
    fn from(names: &NamedSubscriptions<String>) -> Self {
        Self {
            channels: names.channels.clone(),
            patterns: names.patterns.clone(),
            shard_channels: names.shard_channels.clone(),
        }
    }
}
impl Subscriptions {
    /// True when nothing is subscribed.
    pub fn is_empty(&self) -> bool {
        self.channels.is_empty() && self.patterns.is_empty() && self.shard_channels.is_empty()
    }
    /// Frames replaying every confirmed subscription.
    pub fn replay_frames(&self) -> Vec<Frame> {
        NamedSubscriptions {
            channels: self.channels.clone(),
            patterns: self.patterns.clone(),
            shard_channels: self.shard_channels.clone(),
        }
        .replay_frames()
    }
}
/// Confirmed binary subscriptions.
pub type BinarySubscriptions = NamedSubscriptions<Bytes>;
/// Pub/Sub connection with text channel and pattern names.
pub struct PubSubConnection {
    inner: NamedPubSubConnection<String>,
    // Preserve the concrete public text subscription type and borrowed getter.
    subscriptions: Subscriptions,
    /// `inner.server_revision` when `subscriptions` was last copied.
    seen_server_revision: u64,
}

impl From<NamedPubSubConnection<String>> for PubSubConnection {
    fn from(inner: NamedPubSubConnection<String>) -> Self {
        let subscriptions = inner.subscriptions().into();
        let seen_server_revision = inner.server_revision;
        Self {
            inner,
            subscriptions,
            seen_server_revision,
        }
    }
}
impl PubSubConnection {
    /// Open a fresh dedicated connection through `factory`.
    ///
    /// A [`CredentialConnectionFactory`](crate::CredentialConnectionFactory)
    /// therefore applies the same shared provider, URL session settings, and
    /// setup deadline used by ordinary clients. Credential updates must not
    /// issue in-place `AUTH` after subscription mode begins; reconnect through
    /// the same factory and confirmed subscriptions will be replayed.
    pub async fn connect_with(factory: &dyn ConnectionFactory) -> Result<Self, RedisError> {
        NamedPubSubConnection::connect_with(factory)
            .await
            .map(Self::from)
    }

    /// Consume a dedicated connection, retaining its decode limits.
    pub fn from_connection(connection: RedisConnection) -> Result<Self, RedisError> {
        NamedPubSubConnection::from_connection(connection).map(Self::from)
    }
    /// Confirmed subscriptions replayed after a reconnect.
    pub fn subscriptions(&self) -> &Subscriptions {
        &self.subscriptions
    }
    /// Consume the connection as a typed keyspace event stream.
    pub fn into_keyspace_events(self) -> KeyspaceEventStream {
        KeyspaceEventStream { inner: self }
    }
    /// See [`NamedPubSubConnection::subscribe`].
    pub async fn subscribe(&mut self, names: &[&str]) -> Result<(), RedisError> {
        let result = self.inner.subscribe(names).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// See [`NamedPubSubConnection::psubscribe`].
    pub async fn psubscribe(&mut self, names: &[&str]) -> Result<(), RedisError> {
        let result = self.inner.psubscribe(names).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// See [`NamedPubSubConnection::ssubscribe`].
    pub async fn ssubscribe(&mut self, names: &[&str]) -> Result<(), RedisError> {
        let result = self.inner.ssubscribe(names).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// See [`NamedPubSubConnection::unsubscribe`].
    pub async fn unsubscribe(&mut self, names: &[&str]) -> Result<(), RedisError> {
        let result = self.inner.unsubscribe(names).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// See [`NamedPubSubConnection::punsubscribe`].
    pub async fn punsubscribe(&mut self, names: &[&str]) -> Result<(), RedisError> {
        let result = self.inner.punsubscribe(names).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// See [`NamedPubSubConnection::sunsubscribe`].
    pub async fn sunsubscribe(&mut self, names: &[&str]) -> Result<(), RedisError> {
        // Keep this snapshot consistent with the inner replay set if the
        // caller cancels before the acknowledgement arrives.
        self.subscriptions
            .shard_channels
            .retain(|name| !names.is_empty() && !names.contains(&name.as_str()));
        let result = self.inner.sunsubscribe(names).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// See [`NamedPubSubConnection::psubscribe_keyspace`].
    pub async fn psubscribe_keyspace(&mut self, db: u32, pattern: &str) -> Result<(), RedisError> {
        let result = self.inner.psubscribe_keyspace(db, pattern).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// See [`NamedPubSubConnection::psubscribe_keyevent`].
    pub async fn psubscribe_keyevent(&mut self, db: u32, pattern: &str) -> Result<(), RedisError> {
        let result = self.inner.psubscribe_keyevent(db, pattern).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// Replay confirmed subscriptions on the current socket.
    pub async fn resubscribe(&mut self) -> Result<(), RedisError> {
        let result = self.inner.resubscribe().await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// Reconnect using the supplied factory and replay confirmed subscriptions.
    pub async fn reconnect_with(
        &mut self,
        factory: &dyn ConnectionFactory,
    ) -> Result<(), RedisError> {
        let result = self.inner.reconnect_with(factory).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    /// Reconnect and replay under the supplied retry and backoff policy.
    pub async fn reconnect_with_backoff(
        &mut self,
        factory: &dyn ConnectionFactory,
        config: &ReconnectConfig,
    ) -> Result<(), RedisError> {
        let result = self.inner.reconnect_with_backoff(factory, config).await;
        self.subscriptions = self.inner.subscriptions().into();
        result
    }
    #[cfg(test)]
    fn parse_message(frame: Frame) -> Result<Option<PubSubMessage>, RedisError> {
        NamedPubSubConnection::<String>::parse_message(frame).map(|message| message.map(Into::into))
    }
}
impl Stream for PubSubConnection {
    type Item = Result<PubSubMessage, RedisError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let poll = Pin::new(&mut self.inner)
            .poll_next(cx)
            .map(|message| message.map(|message| message.map(Into::into)));
        // A server-initiated shard unsubscribe changes tracking while
        // streaming; keep the borrowed getter in step.
        if self.inner.server_revision != self.seen_server_revision {
            self.seen_server_revision = self.inner.server_revision;
            self.subscriptions = self.inner.subscriptions().into();
        }
        poll
    }
}

/// Pub/Sub connection preserving binary channel and pattern names.
///
/// Use the `*_bytes` subscription methods and consume its ordinary `Stream`.
/// Reconnect and resubscription preserve the exact names, including non-UTF-8.
pub type BinaryPubSubConnection = NamedPubSubConnection<Bytes>;

/// A message received on a pub/sub channel.
#[derive(Debug, Clone)]
pub struct NamedPubSubMessage<N> {
    /// The kind of message (channel or pattern).
    pub kind: MessageKind,
    /// The channel name this message was received on.
    pub channel: N,
    /// The pattern that matched (only for pattern subscriptions).
    pub pattern: Option<N>,
    /// The message payload.
    pub payload: Bytes,
}

/// One item read from a Pub/Sub connection by
/// [`NamedPubSubConnection::next_event`]: a published message, or a
/// subscription the server ended without being asked.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum NamedPubSubEvent<N> {
    /// A published message, exactly as yielded by the connection's `Stream`.
    Message(NamedPubSubMessage<N>),
    /// The server dropped this shard channel subscription on its own.
    ///
    /// Redis sends an unrequested `sunsubscribe` when a shard channel's hash
    /// slot leaves the node: a slot migration, or a failover that demotes it.
    /// The channel has already been removed from
    /// [`subscriptions`](NamedPubSubConnection::subscriptions), so a reconnect
    /// does not replay it. Subscribe again, on the slot's current owner, to
    /// keep receiving it. The `Stream` implementation skips these events.
    ShardChannelUnsubscribed(N),
}

/// A [`NamedPubSubEvent`] preserving exact channel bytes.
pub type BinaryPubSubEvent = NamedPubSubEvent<Bytes>;

/// The kind of pub/sub message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageKind {
    /// A message from a direct channel subscription.
    Message,
    /// A message from a pattern subscription.
    PMessage,
    /// A message from a sharded channel subscription.
    SMessage,
}

/// Which family a keyspace notification belongs to.
///
/// Redis publishes every key event twice when `notify-keyspace-events` is
/// configured with both `K` and `E`: once on the keyspace channel and once on
/// the keyevent channel. They carry the same `(key, event)` pair but differ in
/// how it is split between the channel name and the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationKind {
    /// A `__keyspace@<db>__:<key>` notification: the channel names the key and
    /// the payload is the event name.
    Keyspace,
    /// A `__keyevent@<db>__:<event>` notification: the channel names the event
    /// and the payload is the key.
    Keyevent,
}

/// A parsed Redis keyspace/keyevent notification.
///
/// Redis publishes keyspace notifications on channels of the form
/// `__keyspace@<db>__:<key>` (payload is the event name) and
/// `__keyevent@<db>__:<event>` (payload is the key), gated on the server's
/// `notify-keyspace-events` config. [`KeyspaceEvent`] normalizes both forms
/// into the same `(db, key, event)` triple, recording which channel family it
/// came from in [`kind`](Self::kind).
///
/// Build one from a received [`PubSubMessage`] with
/// [`from_message`](Self::from_message), or stream them directly with
/// [`PubSubConnection::into_keyspace_events`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceEvent {
    /// Which channel family this notification arrived on.
    pub kind: NotificationKind,
    /// The logical database number from the channel (`@<db>`).
    pub db: u32,
    /// The key the event happened to.
    pub key: String,
    /// The event name (for example `set`, `del`, `expired`).
    pub event: String,
}

impl KeyspaceEvent {
    /// Parse a keyspace/keyevent notification channel into its
    /// `(kind, db, tail)` parts, where `tail` is the key (for keyspace) or the
    /// event (for keyevent). Returns `None` if `channel` is not a keyspace or
    /// keyevent channel.
    fn parse_channel(channel: &str) -> Option<(NotificationKind, u32, &str)> {
        for (prefix, kind) in [
            ("__keyspace@", NotificationKind::Keyspace),
            ("__keyevent@", NotificationKind::Keyevent),
        ] {
            if let Some(rest) = channel.strip_prefix(prefix)
                && let Some((db_str, tail)) = rest.split_once("__:")
                && let Ok(db) = db_str.parse::<u32>()
            {
                return Some((kind, db, tail));
            }
        }
        None
    }

    /// Parse a [`KeyspaceEvent`] from a received [`PubSubMessage`].
    ///
    /// Returns `None` when the message's channel is not a keyspace or keyevent
    /// channel, so it can be used to filter a mixed [`PubSubConnection`] stream.
    /// The payload is decoded with [`String::from_utf8_lossy`].
    pub fn from_message(msg: &PubSubMessage) -> Option<KeyspaceEvent> {
        let (kind, db, tail) = Self::parse_channel(&msg.channel)?;
        let payload = String::from_utf8_lossy(&msg.payload).into_owned();
        let (key, event) = match kind {
            NotificationKind::Keyspace => (tail.to_string(), payload),
            NotificationKind::Keyevent => (payload, tail.to_string()),
        };
        Some(KeyspaceEvent {
            kind,
            db,
            key,
            event,
        })
    }
}

/// The subscriptions a [`PubSubConnection`] is tracking, so they can be
/// replayed after a reconnect.
///
/// Redis drops every subscription when the connection is lost, so a pub/sub
/// consumer that reconnects must re-issue them or it silently stops receiving
/// messages. [`PubSubConnection`] records each confirmed subscription here and
/// replays them via [`PubSubConnection::resubscribe`] and
/// [`PubSubConnection::reconnect_with`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NamedSubscriptions<N> {
    /// Channels from `SUBSCRIBE`.
    pub channels: BTreeSet<N>,
    /// Patterns from `PSUBSCRIBE`.
    pub patterns: BTreeSet<N>,
    /// Shard channels from `SSUBSCRIBE`.
    pub shard_channels: BTreeSet<N>,
}

impl<N: PubSubName> NamedSubscriptions<N> {
    /// True when nothing is subscribed.
    pub fn is_empty(&self) -> bool {
        self.channels.is_empty() && self.patterns.is_empty() && self.shard_channels.is_empty()
    }

    /// The command frames that re-establish every tracked subscription: one
    /// each of `SUBSCRIBE` / `PSUBSCRIBE` / `SSUBSCRIBE` for the non-empty
    /// sets, in that order.
    pub fn replay_frames(&self) -> Vec<Frame> {
        let mut frames = Vec::new();
        for (cmd, set) in [
            ("SUBSCRIBE", &self.channels),
            ("PSUBSCRIBE", &self.patterns),
            ("SSUBSCRIBE", &self.shard_channels),
        ] {
            if !set.is_empty() {
                let mut args = vec![bulk(cmd)];
                args.extend(set.iter().map(|s| bulk(s.name_bytes())));
                frames.push(array(args));
            }
        }
        frames
    }

    /// Add subscription names (channels/patterns/shard channels) to `set`.
    fn add(set: &mut BTreeSet<N>, names: &[&[u8]]) {
        set.extend(names.iter().map(|n| N::from_name_bytes(n)));
    }

    /// Remove subscription names from `set`. An empty `names` clears the whole
    /// set, mirroring Redis `UNSUBSCRIBE`/`PUNSUBSCRIBE`/`SUNSUBSCRIBE` with no
    /// arguments (unsubscribe from everything of that kind).
    fn remove(set: &mut BTreeSet<N>, names: &[&[u8]]) {
        if names.is_empty() {
            set.clear();
        } else {
            for n in names {
                set.remove(&N::from_name_bytes(n));
            }
        }
    }
}

/// A Redis connection in pub/sub mode.
///
/// Consumes a [`RedisConnection`] and provides an async [`Stream`] of
/// [`PubSubMessage`] values. Once in pub/sub mode, the connection can
/// only subscribe/unsubscribe and receive messages.
///
/// Active subscriptions are tracked and can be replayed after a connection
/// drop via [`reconnect_with`](Self::reconnect_with), so a blip does not
/// silently end message delivery.
///
/// # Example
///
/// ```no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use redis_tower::{PubSubConnection, RedisConnection};
/// use tokio_stream::StreamExt;
///
/// let conn = RedisConnection::connect("127.0.0.1:6379").await?;
/// let mut pubsub = PubSubConnection::from_connection(conn)?;
/// pubsub.subscribe(&["events"]).await?;
///
/// while let Some(msg) = pubsub.next().await {
///     let msg = msg?;
///     println!("{}: {:?}", msg.channel, msg.payload);
/// }
/// # Ok(())
/// # }
/// ```
pub struct NamedPubSubConnection<N> {
    framed: Framed<RedisStream, RespCodec>,
    /// Buffer for frames read while searching for specific confirmations.
    /// This prevents confirmations from one subscribe call being silently
    /// consumed by another's confirmation loop.
    buffered_frames: VecDeque<Frame>,
    /// Active subscriptions, tracked so they can be replayed after a reconnect.
    subs: NamedSubscriptions<N>,
    /// Bumped whenever the server, rather than a caller's request, removes a
    /// tracked subscription.
    server_revision: u64,
}

impl<N: PubSubName> NamedPubSubConnection<N> {
    /// Open a fresh dedicated connection through `factory`.
    ///
    /// This supports both text and binary subscription owners and keeps all
    /// connection setup in the supplied factory.
    pub async fn connect_with(factory: &dyn ConnectionFactory) -> Result<Self, RedisError> {
        Self::from_connection(factory.connect().await?)
    }

    /// Convert a `RedisConnection` into a pub/sub connection.
    ///
    /// The connection must not be shared (no outstanding clones of the
    /// internal Arc). Use a fresh connection for pub/sub.
    /// Any RESP decode limits configured on the connection are retained.
    pub fn from_connection(conn: RedisConnection) -> Result<Self, RedisError> {
        let framed = conn.into_framed()?;
        Ok(Self {
            framed,
            buffered_frames: VecDeque::new(),
            subs: NamedSubscriptions {
                channels: BTreeSet::new(),
                patterns: BTreeSet::new(),
                shard_channels: BTreeSet::new(),
            },
            server_revision: 0,
        })
    }

    /// Send a subscribe-family command and await its confirmations, without
    /// touching the tracked set.
    async fn send_subscribe(
        &mut self,
        cmd: &str,
        names: &[&[u8]],
        kind: &str,
    ) -> Result<(), RedisError> {
        let names = Self::unique_names(names)?;
        let mut args = vec![bulk(cmd)];
        for name in &names {
            args.push(bulk(*name));
        }
        self.framed
            .send(array(args))
            .await
            .map_err(RedisError::from)?;
        self.await_confirmations(&names, kind, false).await
    }

    /// Subscribe to one or more channels.
    pub async fn subscribe(&mut self, channels: &[&str]) -> Result<(), RedisError> {
        let names: Vec<&[u8]> = channels.iter().map(|name| name.as_bytes()).collect();
        self.subscribe_bytes(&names).await
    }

    /// Byte-oriented `SUBSCRIBE`; names and acknowledgements retain exact bytes.
    pub async fn subscribe_bytes(&mut self, channels: &[&[u8]]) -> Result<(), RedisError> {
        self.send_subscribe("SUBSCRIBE", channels, "subscribe")
            .await?;
        NamedSubscriptions::add(&mut self.subs.channels, channels);
        Ok(())
    }

    /// Subscribe to one or more patterns.
    pub async fn psubscribe(&mut self, patterns: &[&str]) -> Result<(), RedisError> {
        let names: Vec<&[u8]> = patterns.iter().map(|name| name.as_bytes()).collect();
        self.psubscribe_bytes(&names).await
    }

    /// Byte-oriented `PSUBSCRIBE`; names and acknowledgements retain exact bytes.
    pub async fn psubscribe_bytes(&mut self, patterns: &[&[u8]]) -> Result<(), RedisError> {
        self.send_subscribe("PSUBSCRIBE", patterns, "psubscribe")
            .await?;
        NamedSubscriptions::add(&mut self.subs.patterns, patterns);
        Ok(())
    }

    /// Subscribe to keyspace notifications for `db`, matching keys against
    /// `key_pattern` (a glob, for example `*` or `user:*`).
    ///
    /// This pattern-subscribes to `__keyspace@<db>__:<key_pattern>`; received
    /// messages carry the event name as the payload. The server must have
    /// keyspace notifications enabled (`notify-keyspace-events` must include
    /// `K` plus the relevant class flags). Decode messages with
    /// [`KeyspaceEvent::from_message`], or convert the connection with
    /// [`into_keyspace_events`](Self::into_keyspace_events).
    pub async fn psubscribe_keyspace(
        &mut self,
        db: u32,
        key_pattern: &str,
    ) -> Result<(), RedisError> {
        let pattern = format!("__keyspace@{db}__:{key_pattern}");
        self.psubscribe(&[pattern.as_str()]).await
    }

    /// Subscribe to keyevent notifications for `db`, matching events against
    /// `event_pattern` (a glob, for example `*` or `expired`).
    ///
    /// This pattern-subscribes to `__keyevent@<db>__:<event_pattern>`; received
    /// messages carry the affected key as the payload. The server must have
    /// keyspace notifications enabled (`notify-keyspace-events` must include
    /// `E` plus the relevant class flags). Decode messages with
    /// [`KeyspaceEvent::from_message`], or convert the connection with
    /// [`into_keyspace_events`](Self::into_keyspace_events).
    pub async fn psubscribe_keyevent(
        &mut self,
        db: u32,
        event_pattern: &str,
    ) -> Result<(), RedisError> {
        let pattern = format!("__keyevent@{db}__:{event_pattern}");
        self.psubscribe(&[pattern.as_str()]).await
    }

    /// Unsubscribe from one or more channels.
    ///
    /// If `channels` is empty, unsubscribes from all channels.
    pub async fn unsubscribe(&mut self, channels: &[&str]) -> Result<(), RedisError> {
        let names: Vec<&[u8]> = channels.iter().map(|name| name.as_bytes()).collect();
        self.unsubscribe_bytes(&names).await
    }

    /// Byte-oriented `UNSUBSCRIBE`; names and acknowledgements retain exact bytes.
    pub async fn unsubscribe_bytes(&mut self, channels: &[&[u8]]) -> Result<(), RedisError> {
        let tracked: Vec<N> = self.subs.channels.iter().cloned().collect();
        self.send_unsubscribe("UNSUBSCRIBE", channels, "unsubscribe", &tracked)
            .await?;

        NamedSubscriptions::remove(&mut self.subs.channels, channels);
        Ok(())
    }

    /// Subscribe to one or more shard channels.
    pub async fn ssubscribe(&mut self, channels: &[&str]) -> Result<(), RedisError> {
        let names: Vec<&[u8]> = channels.iter().map(|name| name.as_bytes()).collect();
        self.ssubscribe_bytes(&names).await
    }

    /// Byte-oriented `SSUBSCRIBE`; names and acknowledgements retain exact bytes.
    pub async fn ssubscribe_bytes(&mut self, channels: &[&[u8]]) -> Result<(), RedisError> {
        self.send_subscribe("SSUBSCRIBE", channels, "ssubscribe")
            .await?;
        NamedSubscriptions::add(&mut self.subs.shard_channels, channels);
        Ok(())
    }

    /// Unsubscribe from one or more shard channels.
    ///
    /// If `channels` is empty, unsubscribes from all shard channels.
    pub async fn sunsubscribe(&mut self, channels: &[&str]) -> Result<(), RedisError> {
        let names: Vec<&[u8]> = channels.iter().map(|name| name.as_bytes()).collect();
        self.sunsubscribe_bytes(&names).await
    }

    /// Byte-oriented `SUNSUBSCRIBE`. Names and acknowledgements retain exact bytes.
    /// Once polled, cancellation withdraws these channels from reconnect
    /// replay even if delivery of the command is uncertain. A server error
    /// restores the subscriptions.
    pub async fn sunsubscribe_bytes(&mut self, channels: &[&[u8]]) -> Result<(), RedisError> {
        if channels.is_empty() {
            // A no-argument SUNSUBSCRIBE is acknowledged once per channel the
            // server still holds. Apply server-initiated drops already read
            // off the wire first, or the wait would expect an
            // acknowledgement the server will never send.
            self.apply_buffered_server_unsubscribes();
        }
        let tracked: Vec<N> = self.subs.shard_channels.iter().cloned().collect();
        // Record the caller's intent before the first write can be cancelled.
        // Otherwise a late acknowledgement looks like a server-initiated
        // drop, and cluster recovery subscribes the caller again.
        NamedSubscriptions::remove(&mut self.subs.shard_channels, channels);
        let result = self
            .send_unsubscribe("SUNSUBSCRIBE", channels, "sunsubscribe", &tracked)
            .await;
        if matches!(result, Err(RedisError::Redis(_))) {
            // An explicit refusal leaves the server's subscription intact.
            self.subs.shard_channels.extend(tracked);
        }
        result
    }

    /// Unsubscribe from one or more patterns.
    pub async fn punsubscribe(&mut self, patterns: &[&str]) -> Result<(), RedisError> {
        let names: Vec<&[u8]> = patterns.iter().map(|name| name.as_bytes()).collect();
        self.punsubscribe_bytes(&names).await
    }

    /// Byte-oriented `PUNSUBSCRIBE`; names and acknowledgements retain exact bytes.
    pub async fn punsubscribe_bytes(&mut self, patterns: &[&[u8]]) -> Result<(), RedisError> {
        let tracked: Vec<N> = self.subs.patterns.iter().cloned().collect();
        self.send_unsubscribe("PUNSUBSCRIBE", patterns, "punsubscribe", &tracked)
            .await?;

        NamedSubscriptions::remove(&mut self.subs.patterns, patterns);
        Ok(())
    }

    /// The subscriptions currently tracked on this connection.
    ///
    /// These are replayed by [`resubscribe`](Self::resubscribe) and
    /// [`reconnect_with`](Self::reconnect_with).
    pub fn subscriptions(&self) -> &NamedSubscriptions<N> {
        &self.subs
    }

    /// Re-issue every tracked subscription over the current connection.
    ///
    /// Redis drops all subscriptions on disconnect, so call this after
    /// replacing the underlying connection to restore message delivery. It is
    /// a no-op when nothing is subscribed. The tracked set is unchanged.
    pub async fn resubscribe(&mut self) -> Result<(), RedisError> {
        // Snapshot to release the borrow on `self.subs` before sending.
        let channels: Vec<N> = self.subs.channels.iter().cloned().collect();
        let patterns: Vec<N> = self.subs.patterns.iter().cloned().collect();
        let shard: Vec<N> = self.subs.shard_channels.iter().cloned().collect();

        if !channels.is_empty() {
            let refs: Vec<&[u8]> = channels.iter().map(PubSubName::name_bytes).collect();
            self.send_subscribe("SUBSCRIBE", &refs, "subscribe").await?;
        }
        if !patterns.is_empty() {
            let refs: Vec<&[u8]> = patterns.iter().map(PubSubName::name_bytes).collect();
            self.send_subscribe("PSUBSCRIBE", &refs, "psubscribe")
                .await?;
        }
        if !shard.is_empty() {
            let refs: Vec<&[u8]> = shard.iter().map(PubSubName::name_bytes).collect();
            self.send_subscribe("SSUBSCRIBE", &refs, "ssubscribe")
                .await?;
        }
        Ok(())
    }

    /// Rebuild the underlying connection from `factory` and replay all tracked
    /// subscriptions.
    ///
    /// Use this when the pub/sub stream reports a connection error: instead of
    /// silently going quiet, the connection is re-established and every
    /// subscription is restored, so message delivery resumes.
    /// Connection settings, including RESP decode limits, are determined by
    /// the factory and therefore apply to every replacement connection.
    pub async fn reconnect_with(
        &mut self,
        factory: &dyn ConnectionFactory,
    ) -> Result<(), RedisError> {
        let conn = factory.connect().await?;
        self.install_replacement(conn).await
    }

    /// Rebuild the underlying connection with the retry, backoff, and timeout
    /// policy in `config`, then replay every tracked subscription.
    ///
    /// Each attempt waits for [`ReconnectConfig::base_delay`] (growing up to
    /// its configured maximum) and applies the per-attempt connection timeout.
    /// A successfully-created candidate replays every subscription before it
    /// replaces the current transport; a failed replay therefore cannot expose
    /// a partially subscribed session. If a finite retry budget is exhausted,
    /// the final error is retained as the structured cause of
    /// [`RedisError::ReconnectFailed`].
    ///
    /// As on the other reconnecting surfaces, `connect_timeout` bounds only
    /// [`ConnectionFactory::connect`]. Subscription-confirmation waits have the
    /// same caller-controlled lifetime as [`subscribe`](Self::subscribe) and
    /// [`resubscribe`](Self::resubscribe); wrap this future in an operation
    /// timeout when the complete reconnect-and-replay sequence needs a deadline.
    pub async fn reconnect_with_backoff(
        &mut self,
        factory: &dyn ConnectionFactory,
        config: &ReconnectConfig,
    ) -> Result<(), RedisError> {
        let mut attempt = 0;

        loop {
            tokio::time::sleep(config.delay_for_attempt(attempt)).await;
            let result = match connect_with_timeout(factory, config.connect_timeout).await {
                Ok(conn) => self.install_replacement(conn).await,
                Err(error) => Err(error),
            };

            match result {
                Ok(()) => return Ok(()),
                Err(last_error) => {
                    let attempts = attempt.saturating_add(1);
                    attempt = attempts;
                    if config.attempt_exhausted(attempt) {
                        return Err(RedisError::ReconnectFailed {
                            attempts,
                            last_error: std::sync::Arc::new(last_error),
                        });
                    }
                }
            }
        }
    }

    /// Prepare, fully resubscribe, then atomically install one replacement.
    ///
    /// Keeping the candidate transport local means a failed replay cannot
    /// leave `self` pointing at a partially subscribed session. Messages that
    /// arrive while the replay confirmations are read move across with the
    /// successful candidate's delivery buffer, after any messages already
    /// buffered from the previous transport (a proactive reconnect can run
    /// while those are still undelivered).
    async fn install_replacement(&mut self, conn: RedisConnection) -> Result<(), RedisError> {
        let mut replacement = Self {
            framed: conn.into_framed()?,
            buffered_frames: VecDeque::new(),
            subs: self.subs.clone(),
            server_revision: self.server_revision,
        };
        replacement.resubscribe().await?;
        self.framed = replacement.framed;
        // A server-initiated unsubscribe still buffered from the old socket
        // describes a subscription the replay has just re-established on the
        // new one; applying it later would untrack a live subscription.
        self.buffered_frames
            .retain(|frame| Self::server_shard_unsubscribe(frame).is_none());
        self.buffered_frames.extend(replacement.buffered_frames);
        Ok(())
    }

    /// Send an unsubscribe-family command and await its confirmations without
    /// discarding messages that arrive between acknowledgements.
    async fn send_unsubscribe(
        &mut self,
        cmd: &str,
        names: &[&[u8]],
        kind: &str,
        tracked: &[N],
    ) -> Result<(), RedisError> {
        let unique_names = if names.is_empty() {
            Vec::new()
        } else {
            Self::unique_names(names)?
        };
        let mut args = vec![bulk(cmd)];
        args.extend(unique_names.iter().map(|name| bulk(*name)));
        self.framed
            .send(array(args))
            .await
            .map_err(RedisError::from)?;

        if !unique_names.is_empty() {
            return self.await_confirmations(&unique_names, kind, false).await;
        }

        // With no arguments Redis acknowledges every subscription of this
        // family. Match those names instead of waiting for a total count of
        // zero: subscriptions in the other two families contribute to that
        // count and may intentionally remain active. A null-name
        // acknowledgement means the server held none of them after all.
        if !tracked.is_empty() {
            let names: Vec<&[u8]> = tracked.iter().map(PubSubName::name_bytes).collect();
            return self.await_confirmations(&names, kind, true).await;
        }

        // Redis still emits one acknowledgement with a null name when there
        // was nothing of this family to unsubscribe from.
        self.await_confirmation(kind).await
    }

    /// Reject an empty subscribe request and retain only the first occurrence
    /// of each name so the number of expected acknowledgements matches the
    /// command sent on the wire.
    fn unique_names<'a>(names: &'a [&'a [u8]]) -> Result<Vec<&'a [u8]>, RedisError> {
        if names.is_empty() {
            return Err(RedisError::Redis(
                "pub/sub subscribe requires at least one name".to_string(),
            ));
        }

        let mut seen = HashSet::with_capacity(names.len());
        Ok(names
            .iter()
            .copied()
            .filter(|name| seen.insert(*name))
            .collect())
    }

    /// Read a newly arrived frame directly from the transport.
    ///
    /// Confirmation searches deliberately bypass `buffered_frames`: those
    /// frames predate the command whose acknowledgement is being awaited and
    /// repeatedly popping and requeueing one would never make wire progress.
    async fn next_wire_frame(&mut self) -> Result<Frame, RedisError> {
        self.framed
            .next()
            .await
            .ok_or(RedisError::ConnectionClosed)?
            .map_err(RedisError::from)
    }

    /// Wait for subscribe/psubscribe/ssubscribe confirmations, matching each
    /// confirmation's channel name against the expected set.
    ///
    /// Frames that are valid confirmations for the right `kind` but whose
    /// channel name does not match any expected channel are buffered so they
    /// can be consumed by a subsequent confirmation loop or the message stream.
    /// With `null_ack_completes`, an unsubscribe acknowledgement with a null
    /// name (the server held nothing of this family) ends the wait early.
    ///
    /// Unrelated frames go straight into the connection's buffer as they are
    /// read, so a caller that cancels this wait loses no message already taken
    /// off the wire. Existing buffered frames are older than anything read
    /// here, and nothing pops the buffer during the wait, so appending keeps
    /// delivery order.
    async fn await_confirmations(
        &mut self,
        names: &[&[u8]],
        expected_kind: &str,
        null_ack_completes: bool,
    ) -> Result<(), RedisError> {
        let mut pending: HashSet<&[u8]> = names.iter().copied().collect();

        loop {
            if pending.is_empty() {
                return Ok(());
            }

            let frame = self.next_wire_frame().await?;
            if null_ack_completes && Self::is_null_unsubscribe_ack(&frame, expected_kind) {
                return Ok(());
            }

            match Self::extract_confirmation_channel(&frame, expected_kind) {
                Some(Ok(channel)) => {
                    if pending.remove(channel.as_ref()) {
                        if expected_kind == "ssubscribe" {
                            // A cancelled SUNSUBSCRIBE can leave a late reply on
                            // this socket. Only drops older than this exact ACK
                            // are stale. A later drop while waiting on another
                            // channel still belongs to the new subscription.
                            self.buffered_frames.retain(|frame| {
                                Self::server_shard_unsubscribe(frame)
                                    .is_none_or(|old| old.name_bytes() != channel.as_ref())
                            });
                        }
                        continue;
                    }
                    // Confirmation for a channel we did not request in this call.
                    // Buffer it so the caller that IS waiting for it can consume it.
                    self.buffered_frames.push_back(frame);
                }
                Some(Err(error)) => return Err(error),
                None => {
                    // Not a confirmation of the expected kind at all. Buffer it.
                    self.buffered_frames.push_back(frame);
                }
            }
        }
    }

    /// Wait for one confirmation of `expected_kind`, preserving every frame
    /// unrelated to that acknowledgement (buffered as read, as in
    /// [`await_confirmations`](Self::await_confirmations)).
    async fn await_confirmation(&mut self, expected_kind: &str) -> Result<(), RedisError> {
        loop {
            let frame = self.next_wire_frame().await?;
            match Self::is_confirmation(&frame, expected_kind) {
                Some(Ok(())) => return Ok(()),
                Some(Err(error)) => return Err(error),
                None => self.buffered_frames.push_back(frame),
            }
        }
    }

    /// Whether `frame` is an unsubscribe acknowledgement of `expected_kind`
    /// with a null name.
    fn is_null_unsubscribe_ack(frame: &Frame, expected_kind: &str) -> bool {
        let (Frame::Array(Some(items)) | Frame::Push(items)) = frame else {
            return false;
        };
        items.len() >= 3
            && matches!(&items[0], Frame::BulkString(Some(kind)) | Frame::SimpleString(kind) if kind.as_ref() == expected_kind.as_bytes())
            && matches!(&items[1], Frame::Null | Frame::BulkString(None))
    }

    /// The channel named by a `sunsubscribe` frame read outside any
    /// confirmation wait. Every request this connection sends awaits its own
    /// acknowledgements, so such a frame is the server dropping the channel
    /// on its own (slot migration or demotion), or a late duplicate of an
    /// acknowledgement for a channel that is no longer tracked.
    fn server_shard_unsubscribe(frame: &Frame) -> Option<N> {
        let (Frame::Array(Some(items)) | Frame::Push(items)) = frame else {
            return None;
        };
        if items.len() != 3 {
            return None;
        }
        match &items[0] {
            Frame::BulkString(Some(kind)) | Frame::SimpleString(kind)
                if kind.as_ref() == b"sunsubscribe" => {}
            _ => return None,
        }
        match &items[1] {
            Frame::BulkString(Some(name)) | Frame::SimpleString(name) => {
                Some(N::from_name_bytes(name))
            }
            _ => None,
        }
    }

    /// Forget tracked shard channels whose server-initiated `sunsubscribe` is
    /// buffered but not yet read by the stream. The frames stay buffered;
    /// the stream skips them once their channel is no longer tracked.
    fn apply_buffered_server_unsubscribes(&mut self) {
        let dropped: Vec<N> = self
            .buffered_frames
            .iter()
            .filter_map(Self::server_shard_unsubscribe)
            .collect();
        for channel in dropped {
            if self.subs.shard_channels.remove(&channel) {
                self.server_revision = self.server_revision.wrapping_add(1);
            }
        }
    }

    /// Receive the next message or server-initiated subscription change.
    ///
    /// Unlike the `Stream` implementation, which yields only messages, this
    /// reports a [`NamedPubSubEvent::ShardChannelUnsubscribed`] when the
    /// server drops a tracked shard channel by itself -- the only signal a
    /// sharded subscriber gets that its slot moved while the old node stays
    /// up. Returns `None` when the transport closes. Cancel-safe: a future
    /// dropped before completion loses no frame.
    pub async fn next_event(&mut self) -> Option<Result<NamedPubSubEvent<N>, RedisError>> {
        std::future::poll_fn(|cx| self.poll_next_event(cx)).await
    }

    /// Poll form of [`next_event`](Self::next_event).
    pub fn poll_next_event(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<NamedPubSubEvent<N>, RedisError>>> {
        loop {
            // Drain any buffered frames before reading from the transport.
            let frame = if let Some(frame) = self.buffered_frames.pop_front() {
                frame
            } else {
                match Pin::new(&mut self.framed).poll_next(cx) {
                    Poll::Ready(Some(Ok(frame))) => frame,
                    Poll::Ready(Some(Err(e))) => {
                        return Poll::Ready(Some(Err(pubsub_stream_error(e))));
                    }
                    Poll::Ready(None) => return Poll::Ready(None),
                    Poll::Pending => return Poll::Pending,
                }
            };

            if let Some(channel) = Self::server_shard_unsubscribe(&frame) {
                if self.subs.shard_channels.remove(&channel) {
                    self.server_revision = self.server_revision.wrapping_add(1);
                    return Poll::Ready(Some(Ok(NamedPubSubEvent::ShardChannelUnsubscribed(
                        channel,
                    ))));
                }
                continue;
            }
            match Self::parse_message(frame) {
                Ok(Some(msg)) => return Poll::Ready(Some(Ok(NamedPubSubEvent::Message(msg)))),
                Ok(None) => continue, // skip confirmations
                Err(e) => return Poll::Ready(Some(Err(e))),
            }
        }
    }

    /// Try to extract the channel name from a subscribe confirmation frame.
    ///
    /// Returns `Some(Ok(channel))` if the frame is a confirmation of the
    /// expected kind, `Some(Err(_))` if the frame is an error, or `None`
    /// if it is not a confirmation of the expected kind.
    fn extract_confirmation_channel(
        frame: &Frame,
        expected_kind: &str,
    ) -> Option<Result<Bytes, RedisError>> {
        let items = match frame {
            Frame::Array(Some(items)) | Frame::Push(items) => items,
            Frame::Error(e) => {
                return Some(Err(RedisError::Redis(
                    String::from_utf8_lossy(e).into_owned(),
                )));
            }
            _ => return None,
        };

        // items[0] = kind, items[1] = channel, items[2] = subscription count
        if items.len() < 3 {
            return None;
        }

        let kind = match &items[0] {
            Frame::BulkString(Some(b)) | Frame::SimpleString(b) => b,
            _ => return None,
        };

        if kind.as_ref() != expected_kind.as_bytes() {
            return None;
        }

        // Extract channel name from items[1].
        match &items[1] {
            Frame::BulkString(Some(b)) => Some(Ok(b.clone())),
            Frame::SimpleString(b) => Some(Ok(b.clone())),
            _ => None,
        }
    }

    /// Check whether `frame` is a confirmation of `expected_kind`.
    ///
    /// A null name is valid when an unsubscribe command targets an empty
    /// subscription family.
    fn is_confirmation(frame: &Frame, expected_kind: &str) -> Option<Result<(), RedisError>> {
        let items = match frame {
            Frame::Array(Some(items)) | Frame::Push(items) => items,
            Frame::Error(error) => {
                return Some(Err(RedisError::Redis(
                    String::from_utf8_lossy(error).into_owned(),
                )));
            }
            _ => return None,
        };
        if items.len() < 3 || !matches!(items.last(), Some(Frame::Integer(_))) {
            return None;
        }

        let kind = match &items[0] {
            Frame::BulkString(Some(kind)) | Frame::SimpleString(kind) => kind,
            _ => return None,
        };
        if kind.as_ref() != expected_kind.as_bytes() {
            return None;
        }

        match &items[1] {
            Frame::BulkString(_) | Frame::SimpleString(_) => Some(Ok(())),
            Frame::Null if expected_kind.ends_with("unsubscribe") => Some(Ok(())),
            _ => None,
        }
    }

    /// Parse a pub/sub message frame.
    fn parse_message(frame: Frame) -> Result<Option<NamedPubSubMessage<N>>, RedisError> {
        let items = match frame {
            Frame::Array(Some(items)) | Frame::Push(items) => items,
            other => {
                return Err(RedisError::UnexpectedResponse {
                    expected: "pub/sub message array",
                    actual: format!("{other:?}"),
                });
            }
        };

        let kind_bytes = match items.first() {
            Some(Frame::BulkString(Some(b))) => b,
            _ => {
                return Err(RedisError::UnexpectedResponse {
                    expected: "message type",
                    actual: format!("{items:?}"),
                });
            }
        };

        match kind_bytes.as_ref() {
            b"message" if items.len() == 3 => {
                let channel = Self::extract_string(&items[1])?;
                let payload = Self::extract_bytes(&items[2])?;
                Ok(Some(NamedPubSubMessage {
                    kind: MessageKind::Message,
                    channel,
                    pattern: None,
                    payload,
                }))
            }
            b"pmessage" if items.len() == 4 => {
                let pattern = Self::extract_string(&items[1])?;
                let channel = Self::extract_string(&items[2])?;
                let payload = Self::extract_bytes(&items[3])?;
                Ok(Some(NamedPubSubMessage {
                    kind: MessageKind::PMessage,
                    channel,
                    pattern: Some(pattern),
                    payload,
                }))
            }
            b"smessage" if items.len() == 3 => {
                let channel = Self::extract_string(&items[1])?;
                let payload = Self::extract_bytes(&items[2])?;
                Ok(Some(NamedPubSubMessage {
                    kind: MessageKind::SMessage,
                    channel,
                    pattern: None,
                    payload,
                }))
            }
            // Subscribe/unsubscribe confirmations -- skip.
            b"subscribe" | b"unsubscribe" | b"psubscribe" | b"punsubscribe" | b"ssubscribe"
            | b"sunsubscribe" => Ok(None),
            other => Err(RedisError::UnexpectedResponse {
                expected: "message or pmessage",
                actual: format!("{}", String::from_utf8_lossy(other)),
            }),
        }
    }

    fn extract_string(frame: &Frame) -> Result<N, RedisError> {
        match frame {
            Frame::BulkString(Some(b)) => Ok(N::from_name_bytes(b)),
            Frame::SimpleString(b) => Ok(N::from_name_bytes(b)),
            other => Err(RedisError::UnexpectedResponse {
                expected: "string",
                actual: format!("{other:?}"),
            }),
        }
    }

    fn extract_bytes(frame: &Frame) -> Result<Bytes, RedisError> {
        match frame {
            Frame::BulkString(Some(b)) => Ok(b.clone()),
            Frame::SimpleString(b) => Ok(b.clone()),
            other => Err(RedisError::UnexpectedResponse {
                expected: "bytes",
                actual: format!("{other:?}"),
            }),
        }
    }
}

fn pubsub_stream_error(error: ProtocolError) -> RedisError {
    match error {
        ProtocolError::Io(error) if error.kind() != std::io::ErrorKind::Unsupported => error.into(),
        error => error.into(),
    }
}

/// Yields published messages only. A server-initiated shard unsubscribe still
/// updates [`subscriptions`](NamedPubSubConnection::subscriptions) but is
/// otherwise skipped; use [`NamedPubSubConnection::next_event`] to observe it.
impl<N: PubSubName> Stream for NamedPubSubConnection<N> {
    type Item = Result<NamedPubSubMessage<N>, RedisError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            return match self.poll_next_event(cx) {
                Poll::Ready(Some(Ok(NamedPubSubEvent::Message(msg)))) => Poll::Ready(Some(Ok(msg))),
                Poll::Ready(Some(Ok(NamedPubSubEvent::ShardChannelUnsubscribed(_)))) => continue,
                Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            };
        }
    }
}

impl NamedPubSubConnection<String> {
    /// Consume this connection and yield a [`Stream`] of typed
    /// [`KeyspaceEvent`] values instead of raw [`PubSubMessage`]s.
    ///
    /// Messages whose channel is not a keyspace/keyevent channel are skipped,
    /// so it is safe to use even if other subscriptions are active. Subscribe
    /// to the relevant channels first with
    /// [`psubscribe_keyspace`](Self::psubscribe_keyspace) or
    /// [`psubscribe_keyevent`](Self::psubscribe_keyevent).
    pub fn into_keyspace_events(self) -> KeyspaceEventStream {
        KeyspaceEventStream { inner: self.into() }
    }
}

/// A [`Stream`] of typed [`KeyspaceEvent`] values, layered over a
/// [`PubSubConnection`].
///
/// Created by [`PubSubConnection::into_keyspace_events`]. Messages received on
/// channels that are not keyspace/keyevent channels are silently skipped;
/// transport errors are surfaced as `Err` items.
pub struct KeyspaceEventStream {
    inner: PubSubConnection,
}

impl KeyspaceEventStream {
    /// Borrow the underlying [`PubSubConnection`], for example to inspect
    /// [`subscriptions`](PubSubConnection::subscriptions).
    pub fn get_ref(&self) -> &PubSubConnection {
        &self.inner
    }

    /// Mutably borrow the underlying [`PubSubConnection`], for example to add
    /// or remove subscriptions while streaming.
    pub fn get_mut(&mut self) -> &mut PubSubConnection {
        &mut self.inner
    }

    /// Recover the underlying [`PubSubConnection`].
    pub fn into_inner(self) -> PubSubConnection {
        self.inner
    }
}

impl Stream for KeyspaceEventStream {
    type Item = Result<KeyspaceEvent, RedisError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match Pin::new(&mut self.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(msg))) => match KeyspaceEvent::from_message(&msg) {
                    Some(event) => return Poll::Ready(Some(Ok(event))),
                    None => continue, // not a keyspace notification -- skip
                },
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_errors_distinguish_transport_loss_from_unsupported_protocol() {
        let reset = ProtocolError::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert!(pubsub_stream_error(reset).is_connection_error());
        let unsupported = ProtocolError::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "RESP3 attributed replies are not supported",
        ));
        assert!(matches!(
            pubsub_stream_error(unsupported),
            RedisError::Protocol(_)
        ));
    }

    use redis_tower_protocol::helpers::{array, bulk};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// Helper to build a subscribe confirmation frame.
    fn sub_confirmation(kind: &str, channel: &str, count: i64) -> Frame {
        array(vec![bulk(kind), bulk(channel), Frame::Integer(count)])
    }

    fn message(channel: &str, payload: &str) -> Frame {
        array(vec![bulk("message"), bulk(channel), bulk(payload)])
    }

    #[cfg(unix)]
    async fn redis_stream_pair() -> (RedisStream, RedisStream) {
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        (RedisStream::Unix(client), RedisStream::Unix(server))
    }

    #[cfg(not(unix))]
    async fn redis_stream_pair() -> (RedisStream, RedisStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, accepted) =
            tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
        let (server, _) = accepted.unwrap();
        (RedisStream::Tcp(client.unwrap()), RedisStream::Tcp(server))
    }

    async fn pubsub_pair() -> (
        PubSubConnection,
        Framed<RedisStream, redis_tower_protocol::RespCodec>,
    ) {
        let (client, server) = redis_stream_pair().await;
        let connection = RedisConnection::from_stream(client);
        let pubsub = PubSubConnection::from_connection(connection).unwrap();
        let server = Framed::new(server, redis_tower_protocol::RespCodec::new());
        (pubsub, server)
    }

    #[tokio::test]
    async fn binary_names_survive_confirmations_delivery_and_reconnect() {
        let (client, server) = redis_stream_pair().await;
        let mut pubsub =
            BinaryPubSubConnection::from_connection(RedisConnection::from_stream(client)).unwrap();
        let mut server = Framed::new(server, redis_tower_protocol::RespCodec::new());
        let first = Bytes::from_static(b"channel\xff");
        let second = Bytes::from_static(b"channel\xfe");
        let wire_names = [first.clone(), second.clone()];
        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![
                    bulk("SUBSCRIBE"),
                    bulk(wire_names[0].clone()),
                    bulk(wire_names[1].clone())
                ])
            );
            // These names have the same lossy UTF-8 rendering. Matching
            // acknowledgements as text would lose or prematurely accept one.
            for name in &wire_names {
                server
                    .send(Frame::Push(vec![
                        bulk("subscribe"),
                        bulk(name.clone()),
                        Frame::Integer(2),
                    ]))
                    .await
                    .unwrap();
            }
            server
                .send(Frame::Push(vec![
                    bulk("message"),
                    bulk(wire_names[1].clone()),
                    bulk(Bytes::from_static(b"\0\xffpayload")),
                ]))
                .await
                .unwrap();
        });
        tokio::time::timeout(
            Duration::from_secs(1),
            pubsub.subscribe_bytes(&[&first, &second]),
        )
        .await
        .unwrap()
        .unwrap();
        let message = pubsub.next().await.unwrap().unwrap();
        assert_eq!(message.channel, second);
        assert_eq!(message.payload.as_ref(), b"\0\xffpayload");
        server_task.await.unwrap();
        assert_eq!(pubsub.subscriptions().channels.len(), 2);
        let (replacement, server) = redis_stream_pair().await;
        let replacement = std::sync::Mutex::new(Some(replacement));
        let factory = move || {
            let stream = replacement.lock().unwrap().take().unwrap();
            async move { Ok(RedisConnection::from_stream(stream)) }
        };
        let mut server = Framed::new(server, redis_tower_protocol::RespCodec::new());
        let names = pubsub
            .subscriptions()
            .channels
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let expected = pubsub.subscriptions().replay_frames();
        let replay = tokio::spawn(async move {
            assert_eq!(server.next().await.unwrap().unwrap(), expected[0]);
            for name in &names {
                server
                    .send(Frame::Push(vec![
                        bulk("subscribe"),
                        bulk(name.clone()),
                        Frame::Integer(2),
                    ]))
                    .await
                    .unwrap();
            }
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("UNSUBSCRIBE")])
            );
            for name in &names {
                server
                    .send(Frame::Push(vec![
                        bulk("unsubscribe"),
                        bulk(name.clone()),
                        Frame::Integer(0),
                    ]))
                    .await
                    .unwrap();
            }
        });
        tokio::time::timeout(Duration::from_secs(1), pubsub.reconnect_with(&factory))
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), pubsub.unsubscribe_bytes(&[]))
            .await
            .unwrap()
            .unwrap();
        assert!(pubsub.subscriptions().is_empty());
        replay.await.unwrap();
    }

    #[tokio::test]
    async fn proactive_reconnect_keeps_messages_buffered_from_the_old_transport() {
        let (client, server) = redis_stream_pair().await;
        let mut pubsub =
            BinaryPubSubConnection::from_connection(RedisConnection::from_stream(client)).unwrap();
        let mut server = Framed::new(server, redis_tower_protocol::RespCodec::new());
        let old_server = tokio::spawn(async move {
            let _ = server.next().await.unwrap().unwrap();
            // A message between the two confirmations is buffered in-process
            // before the caller has read it.
            for frame in [
                Frame::Push(vec![bulk("subscribe"), bulk("a"), Frame::Integer(1)]),
                Frame::Push(vec![bulk("message"), bulk("a"), bulk("before-rotation")]),
                Frame::Push(vec![bulk("subscribe"), bulk("b"), Frame::Integer(2)]),
            ] {
                server.send(frame).await.unwrap();
            }
            server
        });
        tokio::time::timeout(
            Duration::from_secs(1),
            pubsub.subscribe_bytes(&[b"a", b"b"]),
        )
        .await
        .unwrap()
        .unwrap();
        let _old_server = old_server.await.unwrap();

        let (replacement, server) = redis_stream_pair().await;
        let replacement = std::sync::Mutex::new(Some(replacement));
        let factory = move || {
            let stream = replacement.lock().unwrap().take().unwrap();
            async move { Ok(RedisConnection::from_stream(stream)) }
        };
        let mut server = Framed::new(server, redis_tower_protocol::RespCodec::new());
        let replay = tokio::spawn(async move {
            let _ = server.next().await.unwrap().unwrap();
            for frame in [
                Frame::Push(vec![bulk("subscribe"), bulk("a"), Frame::Integer(1)]),
                Frame::Push(vec![bulk("message"), bulk("a"), bulk("during-replay")]),
                Frame::Push(vec![bulk("subscribe"), bulk("b"), Frame::Integer(2)]),
            ] {
                server.send(frame).await.unwrap();
            }
            server
        });
        tokio::time::timeout(Duration::from_secs(1), pubsub.reconnect_with(&factory))
            .await
            .unwrap()
            .unwrap();
        let _replacement_server = replay.await.unwrap();

        for expected in [&b"before-rotation"[..], b"during-replay"] {
            let message = tokio::time::timeout(Duration::from_secs(1), pubsub.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(message.payload.as_ref(), expected);
        }
    }

    #[test]
    fn binary_pattern_and_shard_messages_preserve_names() {
        let pattern = Bytes::from_static(b"prefix\xff*");
        let channel = Bytes::from_static(b"prefix\xffitem");
        let message = BinaryPubSubConnection::parse_message(Frame::Push(vec![
            bulk("pmessage"),
            bulk(pattern.clone()),
            bulk(channel.clone()),
            bulk("value"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(message.pattern, Some(pattern));
        assert_eq!(message.channel, channel);
        let message = BinaryPubSubConnection::parse_message(array(vec![
            bulk("smessage"),
            bulk(channel.clone()),
            bulk("value"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(message.channel, channel);
        assert_eq!(message.kind, MessageKind::SMessage);
    }

    #[test]
    fn extract_confirmation_channel_matches_expected_kind() {
        let frame = sub_confirmation("subscribe", "events", 1);
        let result =
            NamedPubSubConnection::<String>::extract_confirmation_channel(&frame, "subscribe");
        assert!(result.is_some());
        assert_eq!(result.unwrap().unwrap(), "events");
    }

    #[test]
    fn extract_confirmation_channel_accepts_simple_string_kind() {
        let frame = array(vec![
            Frame::SimpleString(Bytes::from_static(b"subscribe")),
            bulk("events"),
            Frame::Integer(1),
        ]);
        assert_eq!(
            NamedPubSubConnection::<String>::extract_confirmation_channel(&frame, "subscribe")
                .unwrap()
                .unwrap(),
            "events"
        );
    }

    #[test]
    fn extract_confirmation_channel_returns_none_for_wrong_kind() {
        let frame = sub_confirmation("psubscribe", "events.*", 1);
        let result =
            NamedPubSubConnection::<String>::extract_confirmation_channel(&frame, "subscribe");
        assert!(result.is_none());
    }

    #[test]
    fn extract_confirmation_channel_returns_err_for_error_frame() {
        let frame = Frame::Error(b"ERR something"[..].into());
        let result =
            NamedPubSubConnection::<String>::extract_confirmation_channel(&frame, "subscribe");
        assert!(result.is_some());
        assert!(result.unwrap().is_err());
    }

    #[test]
    fn extract_confirmation_channel_returns_none_for_message_frame() {
        let frame = array(vec![bulk("message"), bulk("events"), bulk("hello")]);
        let result =
            NamedPubSubConnection::<String>::extract_confirmation_channel(&frame, "subscribe");
        assert!(result.is_none());
    }

    #[test]
    fn extract_confirmation_channel_returns_none_for_short_array() {
        let frame = array(vec![bulk("subscribe")]);
        let result =
            NamedPubSubConnection::<String>::extract_confirmation_channel(&frame, "subscribe");
        assert!(result.is_none());
    }

    #[test]
    fn parse_message_returns_channel_message() {
        let frame = array(vec![bulk("message"), bulk("events"), bulk("payload")]);
        let msg = PubSubConnection::parse_message(frame).unwrap().unwrap();
        assert_eq!(msg.kind, MessageKind::Message);
        assert_eq!(msg.channel, "events");
        assert_eq!(msg.payload.as_ref(), b"payload");
        assert!(msg.pattern.is_none());
    }

    #[test]
    fn parse_message_returns_pmessage() {
        let frame = array(vec![
            bulk("pmessage"),
            bulk("ev*"),
            bulk("events"),
            bulk("data"),
        ]);
        let msg = PubSubConnection::parse_message(frame).unwrap().unwrap();
        assert_eq!(msg.kind, MessageKind::PMessage);
        assert_eq!(msg.channel, "events");
        assert_eq!(msg.pattern, Some("ev*".to_string()));
    }

    #[test]
    fn parse_message_skips_subscribe_confirmation() {
        let frame = sub_confirmation("subscribe", "ch1", 1);
        assert!(PubSubConnection::parse_message(frame).unwrap().is_none());
    }

    #[test]
    fn is_confirmation_accepts_zero_count() {
        let frame = array(vec![bulk("unsubscribe"), bulk("ch1"), Frame::Integer(0)]);
        assert!(matches!(
            NamedPubSubConnection::<String>::is_confirmation(&frame, "unsubscribe"),
            Some(Ok(()))
        ));
    }

    #[test]
    fn is_confirmation_accepts_nonzero_count() {
        let frame = array(vec![bulk("unsubscribe"), bulk("ch1"), Frame::Integer(2)]);
        assert!(matches!(
            NamedPubSubConnection::<String>::is_confirmation(&frame, "unsubscribe"),
            Some(Ok(()))
        ));
    }

    #[test]
    fn is_confirmation_accepts_null_unsubscribe_name() {
        let frame = array(vec![
            bulk("unsubscribe"),
            Frame::BulkString(None),
            Frame::Integer(0),
        ]);
        assert!(matches!(
            NamedPubSubConnection::<String>::is_confirmation(&frame, "unsubscribe"),
            Some(Ok(()))
        ));
    }

    #[test]
    fn is_confirmation_accepts_resp3_null_unsubscribe_name() {
        let frame = Frame::Push(vec![bulk("unsubscribe"), Frame::Null, Frame::Integer(0)]);
        assert!(matches!(
            NamedPubSubConnection::<String>::is_confirmation(&frame, "unsubscribe"),
            Some(Ok(()))
        ));
    }

    #[tokio::test]
    async fn subscribe_bypasses_existing_buffer_and_preserves_wire_messages() {
        let (mut pubsub, mut server) = pubsub_pair().await;
        pubsub
            .inner
            .buffered_frames
            .push_back(message("events", "already-buffered"));

        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("SUBSCRIBE"), bulk("new")])
            );
            server.send(message("events", "from-wire")).await.unwrap();
            server
                .send(sub_confirmation("subscribe", "new", 2))
                .await
                .unwrap();
        });

        tokio::time::timeout(Duration::from_secs(1), pubsub.subscribe(&["new"]))
            .await
            .expect("subscribe confirmation search cycled buffered data")
            .unwrap();
        server_task.await.unwrap();

        let first = pubsub.next().await.unwrap().unwrap();
        let second = pubsub.next().await.unwrap().unwrap();
        assert_eq!(first.payload.as_ref(), b"already-buffered");
        assert_eq!(second.payload.as_ref(), b"from-wire");
    }

    #[tokio::test]
    async fn subscribe_rejects_empty_names_before_wire_io() {
        let (mut pubsub, mut server) = pubsub_pair().await;

        let error = pubsub.subscribe(&[]).await.unwrap_err();
        assert!(error.to_string().contains("at least one name"));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), server.next())
                .await
                .is_err(),
            "empty subscribe unexpectedly wrote a command"
        );
    }

    #[tokio::test]
    async fn subscribe_deduplicates_names_before_wire_and_confirmation_wait() {
        let (mut pubsub, mut server) = pubsub_pair().await;
        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("SUBSCRIBE"), bulk("a"), bulk("b")])
            );
            server
                .send(sub_confirmation("subscribe", "a", 1))
                .await
                .unwrap();
            server
                .send(sub_confirmation("subscribe", "b", 2))
                .await
                .unwrap();
        });

        tokio::time::timeout(
            Duration::from_secs(1),
            pubsub.subscribe(&["a", "a", "b", "a"]),
        )
        .await
        .expect("duplicate subscribe names left an acknowledgement pending")
        .unwrap();
        server_task.await.unwrap();
        assert_eq!(
            pubsub
                .subscriptions()
                .channels
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
    }

    #[tokio::test]
    async fn unsubscribe_all_matches_family_names_and_preserves_interleaved_message() {
        let (mut pubsub, mut server) = pubsub_pair().await;
        NamedSubscriptions::add(
            &mut pubsub.inner.subs.channels,
            &[b"a".as_slice(), b"b".as_slice()],
        );
        NamedSubscriptions::add(
            &mut pubsub.inner.subs.patterns,
            &[b"still-active.*".as_slice()],
        );

        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("UNSUBSCRIBE")])
            );
            // The total never reaches zero because a pattern subscription is
            // intentionally left active.
            server
                .send(sub_confirmation("unsubscribe", "a", 2))
                .await
                .unwrap();
            server.send(message("a", "between-acks")).await.unwrap();
            server
                .send(sub_confirmation("unsubscribe", "b", 1))
                .await
                .unwrap();
        });

        tokio::time::timeout(Duration::from_secs(1), pubsub.unsubscribe(&[]))
            .await
            .expect("unsubscribe waited for an aggregate count of zero")
            .unwrap();
        server_task.await.unwrap();

        assert!(pubsub.subscriptions().channels.is_empty());
        assert_eq!(
            pubsub
                .subscriptions()
                .patterns
                .iter()
                .next()
                .map(String::as_str),
            Some("still-active.*")
        );
        let buffered = pubsub.next().await.unwrap().unwrap();
        assert_eq!(buffered.payload.as_ref(), b"between-acks");
    }

    #[tokio::test]
    async fn unsubscribe_empty_family_accepts_resp3_null_ack_and_preserves_message() {
        let (mut pubsub, mut server) = pubsub_pair().await;
        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("UNSUBSCRIBE")])
            );
            server
                .send(message("other", "before-null-ack"))
                .await
                .unwrap();
            server
                .send(Frame::Push(vec![
                    bulk("unsubscribe"),
                    Frame::Null,
                    Frame::Integer(0),
                ]))
                .await
                .unwrap();
        });

        tokio::time::timeout(Duration::from_secs(1), pubsub.unsubscribe(&[]))
            .await
            .unwrap()
            .unwrap();
        server_task.await.unwrap();

        let buffered = pubsub.next().await.unwrap().unwrap();
        assert_eq!(buffered.payload.as_ref(), b"before-null-ack");
    }

    async fn binary_pubsub_pair() -> (
        BinaryPubSubConnection,
        Framed<RedisStream, redis_tower_protocol::RespCodec>,
    ) {
        let (client, server) = redis_stream_pair().await;
        let pubsub =
            BinaryPubSubConnection::from_connection(RedisConnection::from_stream(client)).unwrap();
        (
            pubsub,
            Framed::new(server, redis_tower_protocol::RespCodec::new()),
        )
    }

    fn push(items: Vec<Frame>) -> Frame {
        Frame::Push(items)
    }

    #[tokio::test]
    async fn resubscribe_supersedes_only_older_unsubscribe_frames_for_the_same_channel() {
        let (mut pubsub, mut server) = binary_pubsub_pair().await;
        let ack = |kind, name, count| push(vec![bulk(kind), bulk(name), Frame::Integer(count)]);
        server.send(ack("ssubscribe", "{s}a", 1)).await.unwrap();
        pubsub.ssubscribe_bytes(&[b"{s}a"]).await.unwrap();
        assert_eq!(
            server.next().await.unwrap().unwrap(),
            array(vec![bulk("SSUBSCRIBE"), bulk("{s}a")])
        );
        tokio::select! {
            result = pubsub.sunsubscribe_bytes(&[b"{s}a"]) => panic!("unexpected {result:?}"),
            request = server.next() => assert_eq!(request.unwrap().unwrap(),
                array(vec![bulk("SUNSUBSCRIBE"), bulk("{s}a")])),
        }

        // The cancelled request's reply precedes the new subscription. A
        // genuine drop follows it while the second channel is still pending.
        for frame in [
            ack("sunsubscribe", "{s}a", 0),
            ack("ssubscribe", "{s}a", 1),
            push(vec![bulk("smessage"), bulk("{s}a"), bulk("fresh")]),
            ack("sunsubscribe", "{s}a", 0),
            ack("ssubscribe", "{s}b", 1),
        ] {
            server.send(frame).await.unwrap();
        }
        pubsub.ssubscribe_bytes(&[b"{s}a", b"{s}b"]).await.unwrap();
        assert!(matches!(pubsub.next_event().await.unwrap().unwrap(),
            NamedPubSubEvent::Message(m) if m.payload.as_ref() == b"fresh"));
        assert_eq!(pubsub.subscriptions().shard_channels.len(), 2);
        assert!(matches!(pubsub.next_event().await.unwrap().unwrap(),
            NamedPubSubEvent::ShardChannelUnsubscribed(channel) if channel.as_ref() == b"{s}a"));
        assert_eq!(pubsub.subscriptions().shard_channels.len(), 1);
    }

    /// Redis drops a shard subscription by itself when the channel's slot
    /// leaves the node. That `sunsubscribe` used to be discarded as an
    /// ordinary confirmation: tracking kept the channel and a later no-arg
    /// SUNSUBSCRIBE waited forever for an acknowledgement the server never
    /// sends.
    #[tokio::test]
    async fn server_initiated_sunsubscribe_is_reported_and_untracked() {
        let (mut pubsub, mut server) = binary_pubsub_pair().await;
        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("SSUBSCRIBE"), bulk("{s}a")])
            );
            for frame in [
                push(vec![bulk("ssubscribe"), bulk("{s}a"), Frame::Integer(1)]),
                push(vec![bulk("sunsubscribe"), bulk("{s}a"), Frame::Integer(0)]),
                push(vec![bulk("smessage"), bulk("{s}a"), bulk("late")]),
            ] {
                server.send(frame).await.unwrap();
            }
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("SUNSUBSCRIBE")])
            );
            server
                .send(push(vec![
                    bulk("sunsubscribe"),
                    Frame::Null,
                    Frame::Integer(0),
                ]))
                .await
                .unwrap();
            server
        });
        pubsub.ssubscribe_bytes(&[b"{s}a"]).await.unwrap();

        match pubsub.next_event().await.unwrap().unwrap() {
            NamedPubSubEvent::ShardChannelUnsubscribed(channel) => {
                assert_eq!(channel, Bytes::from_static(b"{s}a"));
            }
            other => panic!("expected the server-initiated drop, got {other:?}"),
        }
        assert!(pubsub.subscriptions().shard_channels.is_empty());
        match pubsub.next_event().await.unwrap().unwrap() {
            NamedPubSubEvent::Message(message) => assert_eq!(message.payload.as_ref(), b"late"),
            other => panic!("expected the message, got {other:?}"),
        }
        tokio::time::timeout(Duration::from_secs(1), pubsub.sunsubscribe_bytes(&[]))
            .await
            .expect("no-arg SUNSUBSCRIBE hung after a server-initiated drop")
            .unwrap();
        let _server = server_task.await.unwrap();
    }

    /// The message `Stream` skips the drop but keeps both trackers in step,
    /// including the text wrapper's borrowed copy.
    #[tokio::test]
    async fn stream_skips_server_unsubscribe_but_updates_text_tracking() {
        let (mut pubsub, mut server) = pubsub_pair().await;
        let server_task = tokio::spawn(async move {
            let _ = server.next().await.unwrap().unwrap();
            for frame in [
                push(vec![bulk("ssubscribe"), bulk("{s}a"), Frame::Integer(1)]),
                push(vec![bulk("ssubscribe"), bulk("{s}b"), Frame::Integer(2)]),
                push(vec![bulk("sunsubscribe"), bulk("{s}a"), Frame::Integer(1)]),
                push(vec![bulk("smessage"), bulk("{s}b"), bulk("kept")]),
            ] {
                server.send(frame).await.unwrap();
            }
            server
        });
        pubsub.ssubscribe(&["{s}a", "{s}b"]).await.unwrap();
        let message = pubsub.next().await.unwrap().unwrap();
        assert_eq!(message.payload.as_ref(), b"kept");
        assert_eq!(
            pubsub.subscriptions().shard_channels,
            BTreeSet::from(["{s}b".to_string()])
        );
        let _server = server_task.await.unwrap();
    }

    /// A drop read off the wire during another request's confirmation wait is
    /// buffered, not yet seen by the stream. A no-arg SUNSUBSCRIBE must not
    /// wait for that channel's acknowledgement.
    #[tokio::test]
    async fn no_arg_sunsubscribe_applies_a_buffered_server_drop() {
        let (mut pubsub, mut server) = binary_pubsub_pair().await;
        let server_task = tokio::spawn(async move {
            let _ = server.next().await.unwrap().unwrap();
            server
                .send(push(vec![
                    bulk("ssubscribe"),
                    bulk("{s}a"),
                    Frame::Integer(1),
                ]))
                .await
                .unwrap();
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("SSUBSCRIBE"), bulk("{s}b")])
            );
            for frame in [
                push(vec![bulk("sunsubscribe"), bulk("{s}a"), Frame::Integer(0)]),
                push(vec![bulk("ssubscribe"), bulk("{s}b"), Frame::Integer(1)]),
            ] {
                server.send(frame).await.unwrap();
            }
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("SUNSUBSCRIBE")])
            );
            server
                .send(push(vec![
                    bulk("sunsubscribe"),
                    bulk("{s}b"),
                    Frame::Integer(0),
                ]))
                .await
                .unwrap();
            server
        });
        pubsub.ssubscribe_bytes(&[b"{s}a"]).await.unwrap();
        pubsub.ssubscribe_bytes(&[b"{s}b"]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), pubsub.sunsubscribe_bytes(&[]))
            .await
            .expect("no-arg SUNSUBSCRIBE waited for a channel the server already dropped")
            .unwrap();
        assert!(pubsub.subscriptions().shard_channels.is_empty());
        let _server = server_task.await.unwrap();
    }

    /// Review finding: frames read off the wire while waiting for a
    /// confirmation were kept in a future-local queue, so cancelling the wait
    /// (a caller timeout around a resubscribe) discarded messages already
    /// received on a socket the session keeps using.
    #[tokio::test]
    async fn cancelled_confirmation_wait_keeps_messages_already_read() {
        let (mut pubsub, mut server) = binary_pubsub_pair().await;
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let _ = server.next().await.unwrap().unwrap();
            server
                .send(push(vec![
                    bulk("ssubscribe"),
                    bulk("{s}a"),
                    Frame::Integer(1),
                ]))
                .await
                .unwrap();
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("SSUBSCRIBE"), bulk("{s}b")])
            );
            // A message for the existing channel arrives before the ack.
            server
                .send(push(vec![bulk("smessage"), bulk("{s}a"), bulk("early")]))
                .await
                .unwrap();
            released.await.unwrap();
            for frame in [
                push(vec![bulk("ssubscribe"), bulk("{s}b"), Frame::Integer(2)]),
                push(vec![bulk("smessage"), bulk("{s}a"), bulk("late")]),
            ] {
                server.send(frame).await.unwrap();
            }
            server
        });
        pubsub.ssubscribe_bytes(&[b"{s}a"]).await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_millis(100),
                pubsub.ssubscribe_bytes(&[b"{s}b"])
            )
            .await
            .is_err(),
            "the caller gives up waiting for the acknowledgement"
        );
        release.send(()).unwrap();
        let first = pubsub.next().await.unwrap().unwrap();
        assert_eq!(
            first.payload.as_ref(),
            b"early",
            "the received message survives"
        );
        let second = pubsub.next().await.unwrap().unwrap();
        assert_eq!(second.payload.as_ref(), b"late");
        let _server = server_task.await.unwrap();
    }

    /// Review finding: a server-initiated `sunsubscribe` buffered from the old
    /// socket survived a reconnect. The replacement replayed the channel, then
    /// the stale notice removed it from tracking, so the next reconnect
    /// silently stopped replaying a subscription the server still held.
    #[tokio::test]
    async fn reconnect_discards_server_unsubscribes_buffered_from_the_old_socket() {
        let (mut pubsub, mut server) = binary_pubsub_pair().await;
        let old_server = tokio::spawn(async move {
            let _ = server.next().await.unwrap().unwrap();
            server
                .send(push(vec![
                    bulk("ssubscribe"),
                    bulk("{s}a"),
                    Frame::Integer(1),
                ]))
                .await
                .unwrap();
            let _ = server.next().await.unwrap().unwrap();
            for frame in [
                push(vec![bulk("sunsubscribe"), bulk("{s}a"), Frame::Integer(0)]),
                push(vec![bulk("ssubscribe"), bulk("{s}b"), Frame::Integer(1)]),
            ] {
                server.send(frame).await.unwrap();
            }
            server
        });
        pubsub.ssubscribe_bytes(&[b"{s}a"]).await.unwrap();
        pubsub.ssubscribe_bytes(&[b"{s}b"]).await.unwrap();
        let _old = old_server.await.unwrap();

        let (client, replacement) = redis_stream_pair().await;
        let client = std::sync::Mutex::new(Some(client));
        let factory = move || {
            let stream = client.lock().unwrap().take().unwrap();
            async move { Ok(RedisConnection::from_stream(stream)) }
        };
        let mut replacement = Framed::new(replacement, redis_tower_protocol::RespCodec::new());
        let new_server = tokio::spawn(async move {
            assert_eq!(
                replacement.next().await.unwrap().unwrap(),
                array(vec![bulk("SSUBSCRIBE"), bulk("{s}a"), bulk("{s}b")])
            );
            for frame in [
                push(vec![bulk("ssubscribe"), bulk("{s}a"), Frame::Integer(1)]),
                push(vec![bulk("ssubscribe"), bulk("{s}b"), Frame::Integer(2)]),
                push(vec![bulk("smessage"), bulk("{s}a"), bulk("after")]),
            ] {
                replacement.send(frame).await.unwrap();
            }
            replacement
        });
        pubsub.reconnect_with(&factory).await.unwrap();
        let _new = new_server.await.unwrap();
        match pubsub.next_event().await.unwrap().unwrap() {
            NamedPubSubEvent::Message(message) => assert_eq!(message.payload.as_ref(), b"after"),
            other => panic!("the old socket's drop notice resurfaced: {other:?}"),
        }
        assert!(
            pubsub
                .subscriptions()
                .shard_channels
                .contains(&Bytes::from_static(b"{s}a")),
            "the replayed channel stays tracked"
        );
    }

    /// If tracking still claims channels the server no longer holds, the
    /// server's null-name acknowledgement ends the no-arg wait.
    #[tokio::test]
    async fn no_arg_sunsubscribe_completes_on_a_null_ack_despite_stale_tracking() {
        let (mut pubsub, mut server) = binary_pubsub_pair().await;
        NamedSubscriptions::add(&mut pubsub.subs.shard_channels, &[b"{s}stale"]);
        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("SUNSUBSCRIBE")])
            );
            server
                .send(push(vec![
                    bulk("sunsubscribe"),
                    Frame::BulkString(None),
                    Frame::Integer(0),
                ]))
                .await
                .unwrap();
            server
        });
        tokio::time::timeout(Duration::from_secs(1), pubsub.sunsubscribe_bytes(&[]))
            .await
            .expect("no-arg SUNSUBSCRIBE ignored the null acknowledgement")
            .unwrap();
        assert!(pubsub.subscriptions().shard_channels.is_empty());
        let _server = server_task.await.unwrap();
    }

    #[tokio::test]
    async fn unsubscribe_deduplicates_names_before_wire_and_confirmation_wait() {
        let (mut pubsub, mut server) = pubsub_pair().await;
        NamedSubscriptions::add(
            &mut pubsub.inner.subs.channels,
            &[b"a".as_slice(), b"b".as_slice()],
        );
        let server_task = tokio::spawn(async move {
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                array(vec![bulk("UNSUBSCRIBE"), bulk("a"), bulk("b")])
            );
            server
                .send(sub_confirmation("unsubscribe", "a", 1))
                .await
                .unwrap();
            server
                .send(sub_confirmation("unsubscribe", "b", 0))
                .await
                .unwrap();
        });

        tokio::time::timeout(Duration::from_secs(1), pubsub.unsubscribe(&["a", "a", "b"]))
            .await
            .expect("duplicate unsubscribe names left an acknowledgement pending")
            .unwrap();
        server_task.await.unwrap();
        assert!(pubsub.subscriptions().channels.is_empty());
    }

    #[tokio::test]
    async fn failed_replacement_replay_does_not_install_partial_session() {
        let (pubsub, mut original_server) = pubsub_pair().await;
        let mut pubsub = pubsub.inner;
        NamedSubscriptions::add(
            &mut pubsub.subs.channels,
            &[b"a".as_slice(), b"b".as_slice()],
        );
        pubsub
            .buffered_frames
            .push_back(message("old", "old-buffer"));

        let (candidate, candidate_server) = redis_stream_pair().await;
        let candidate = RedisConnection::from_stream(candidate);
        let mut candidate_server =
            Framed::new(candidate_server, redis_tower_protocol::RespCodec::new());

        let candidate_task = tokio::spawn(async move {
            assert_eq!(
                candidate_server.next().await.unwrap().unwrap(),
                array(vec![bulk("SUBSCRIBE"), bulk("a"), bulk("b")])
            );
            candidate_server
                .send(sub_confirmation("subscribe", "a", 1))
                .await
                .unwrap();
            candidate_server
                .send(message("candidate", "must-not-leak"))
                .await
                .unwrap();
            candidate_server
                .send(Frame::Error(Bytes::from_static(b"ERR replay failed")))
                .await
                .unwrap();
        });

        let error = pubsub.install_replacement(candidate).await.unwrap_err();
        assert!(error.to_string().contains("replay failed"));
        candidate_task.await.unwrap();

        original_server
            .send(message("old", "old-wire"))
            .await
            .unwrap();
        let buffered = pubsub.next().await.unwrap().unwrap();
        let from_original_wire = pubsub.next().await.unwrap().unwrap();
        assert_eq!(buffered.payload.as_ref(), b"old-buffer");
        assert_eq!(from_original_wire.payload.as_ref(), b"old-wire");
        assert_eq!(pubsub.subscriptions().channels.len(), 2);
    }

    #[tokio::test]
    async fn reconnect_with_backoff_returns_final_error_after_zero_delay_budget() {
        let (mut pubsub, _server) = pubsub_pair().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let factory = {
            let calls = Arc::clone(&calls);
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Err::<RedisConnection, _>(RedisError::ConnectionClosed))
            }
        };
        let config = ReconnectConfig::default()
            .max_retries(2)
            .base_delay(Duration::ZERO)
            .max_delay(Duration::ZERO)
            .jitter(false);

        let error = tokio::time::timeout(
            Duration::from_secs(1),
            pubsub.reconnect_with_backoff(&factory, &config),
        )
        .await
        .unwrap()
        .unwrap_err();

        assert_eq!(calls.load(Ordering::SeqCst), 3);
        match error {
            RedisError::ReconnectFailed {
                attempts,
                last_error,
            } => {
                assert_eq!(attempts, 3);
                assert!(matches!(last_error.as_ref(), RedisError::ConnectionClosed));
            }
            other => panic!("expected ReconnectFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn reconnect_with_backoff_wraps_per_attempt_timeout() {
        let (mut pubsub, _server) = pubsub_pair().await;
        let factory =
            || async { futures::future::pending::<Result<RedisConnection, RedisError>>().await };
        let config = ReconnectConfig::default()
            .max_retries(0)
            .base_delay(Duration::ZERO)
            .max_delay(Duration::ZERO)
            .jitter(false)
            .connect_timeout(Duration::from_millis(10));

        let error = tokio::time::timeout(
            Duration::from_secs(1),
            pubsub.reconnect_with_backoff(&factory, &config),
        )
        .await
        .unwrap()
        .unwrap_err();

        match error {
            RedisError::ReconnectFailed {
                attempts,
                last_error,
            } => {
                assert_eq!(attempts, 1);
                assert!(matches!(last_error.as_ref(), RedisError::ConnectTimeout));
            }
            other => panic!("expected ReconnectFailed, got {other:?}"),
        }
    }

    // -- subscription tracking (replayed on reconnect) --

    #[test]
    fn subscriptions_add_accumulates_each_kind() {
        let mut subs = Subscriptions::default();
        assert!(subs.is_empty());
        NamedSubscriptions::add(&mut subs.channels, &[b"a".as_slice(), b"b".as_slice()]);
        NamedSubscriptions::add(&mut subs.patterns, &[b"p.*".as_slice()]);
        NamedSubscriptions::add(&mut subs.shard_channels, &[b"s".as_slice()]);
        NamedSubscriptions::add(&mut subs.channels, &[b"b".as_slice(), b"c".as_slice()]); // dedups b
        assert!(!subs.is_empty());
        assert_eq!(
            subs.channels.iter().cloned().collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        assert_eq!(subs.patterns.len(), 1);
        assert_eq!(subs.shard_channels.len(), 1);
    }

    #[test]
    fn subscriptions_remove_named_leaves_the_rest() {
        let mut subs = Subscriptions::default();
        NamedSubscriptions::add(
            &mut subs.channels,
            &[b"a".as_slice(), b"b".as_slice(), b"c".as_slice()],
        );
        NamedSubscriptions::remove(&mut subs.channels, &[b"b".as_slice()]);
        assert_eq!(
            subs.channels.iter().cloned().collect::<Vec<_>>(),
            vec!["a", "c"]
        );
    }

    #[test]
    fn subscriptions_remove_empty_clears_that_kind_only() {
        // UNSUBSCRIBE with no args clears all channels but not patterns/shards.
        let mut subs = Subscriptions::default();
        NamedSubscriptions::add(&mut subs.channels, &[b"a".as_slice(), b"b".as_slice()]);
        NamedSubscriptions::add(&mut subs.patterns, &[b"p.*".as_slice()]);
        NamedSubscriptions::remove(&mut subs.channels, &[]);
        assert!(subs.channels.is_empty());
        assert_eq!(subs.patterns.len(), 1);
        assert!(!subs.is_empty());
    }

    #[test]
    fn replay_frames_emits_one_command_per_nonempty_kind() {
        let mut subs = Subscriptions::default();
        NamedSubscriptions::add(&mut subs.channels, &[b"c1".as_slice(), b"c2".as_slice()]);
        NamedSubscriptions::add(&mut subs.shard_channels, &[b"s1".as_slice()]);
        // No patterns -> no PSUBSCRIBE frame.
        let frames = subs.replay_frames();
        assert_eq!(
            frames,
            vec![
                array(vec![bulk("SUBSCRIBE"), bulk("c1"), bulk("c2")]),
                array(vec![bulk("SSUBSCRIBE"), bulk("s1")]),
            ]
        );
    }

    #[test]
    fn replay_frames_is_empty_when_nothing_subscribed() {
        assert!(Subscriptions::default().replay_frames().is_empty());
    }

    // -- keyspace notifications --

    /// Build a `pmessage` frame the way Redis delivers a keyspace notification.
    fn keyspace_pmessage(pattern: &str, channel: &str, payload: &str) -> Frame {
        array(vec![
            bulk("pmessage"),
            bulk(pattern),
            bulk(channel),
            bulk(payload),
        ])
    }

    #[test]
    fn keyspace_event_parses_keyspace_channel() {
        let msg = PubSubConnection::parse_message(keyspace_pmessage(
            "__keyspace@0__:*",
            "__keyspace@0__:foo",
            "set",
        ))
        .unwrap()
        .unwrap();
        let event = KeyspaceEvent::from_message(&msg).unwrap();
        assert_eq!(event.kind, NotificationKind::Keyspace);
        assert_eq!(event.db, 0);
        assert_eq!(event.key, "foo");
        assert_eq!(event.event, "set");
    }

    #[test]
    fn keyspace_event_parses_keyevent_channel() {
        let msg = PubSubConnection::parse_message(keyspace_pmessage(
            "__keyevent@3__:*",
            "__keyevent@3__:expired",
            "session:42",
        ))
        .unwrap()
        .unwrap();
        let event = KeyspaceEvent::from_message(&msg).unwrap();
        assert_eq!(event.kind, NotificationKind::Keyevent);
        assert_eq!(event.db, 3);
        assert_eq!(event.key, "session:42");
        assert_eq!(event.event, "expired");
    }

    #[test]
    fn keyspace_event_preserves_colons_in_key() {
        // Keys containing the `__:` delimiter's `:` must survive: `split_once`
        // splits on the first `__:` only.
        let msg = PubSubConnection::parse_message(keyspace_pmessage(
            "__keyspace@0__:*",
            "__keyspace@0__:a:b:c",
            "del",
        ))
        .unwrap()
        .unwrap();
        let event = KeyspaceEvent::from_message(&msg).unwrap();
        assert_eq!(event.key, "a:b:c");
        assert_eq!(event.event, "del");
    }

    #[test]
    fn keyspace_event_returns_none_for_ordinary_channel() {
        let msg = PubSubConnection::parse_message(array(vec![
            bulk("message"),
            bulk("events"),
            bulk("payload"),
        ]))
        .unwrap()
        .unwrap();
        assert!(KeyspaceEvent::from_message(&msg).is_none());
    }

    #[test]
    fn keyspace_event_returns_none_for_non_numeric_db() {
        let msg = PubSubConnection::parse_message(keyspace_pmessage(
            "__keyspace@x__:*",
            "__keyspace@x__:foo",
            "set",
        ))
        .unwrap()
        .unwrap();
        assert!(KeyspaceEvent::from_message(&msg).is_none());
    }

    #[test]
    fn keyspace_event_stream_filter_skips_non_keyspace() {
        // KeyspaceEventStream::poll_next maps each PubSubMessage through
        // KeyspaceEvent::from_message and skips the `None`s: a plain message is
        // dropped while a keyspace notification is converted.
        let plain = PubSubConnection::parse_message(array(vec![
            bulk("message"),
            bulk("events"),
            bulk("hi"),
        ]))
        .unwrap()
        .unwrap();
        assert!(KeyspaceEvent::from_message(&plain).is_none());

        let ks = PubSubConnection::parse_message(keyspace_pmessage(
            "__keyspace@0__:*",
            "__keyspace@0__:k",
            "lpush",
        ))
        .unwrap()
        .unwrap();
        let event = KeyspaceEvent::from_message(&ks).unwrap();
        assert_eq!(event.event, "lpush");
        assert_eq!(event.key, "k");
    }
}
