//! `redistower.v1.PubSub`.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::{StreamExt, stream};
use redis_tower::commands::Publish;
use redis_tower::pubsub::{BinaryPubSubConnection, BinaryPubSubMessage};
use redis_tower::{RedisConnection, RedisError, RedisExecutor};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tonic::{Code, Request, Response, Status};

use super::{ResponseStream, adapter_status, invalid, within};
use crate::pb::pub_sub_server::PubSub;
use crate::pb::subscribe_response::Event;
use crate::pb::{
    PubSubMessage, PublishRequest, PublishResponse, SubscribeRequest, SubscribeResponse, Subscribed,
};
use crate::{Backend, Call, to_status};

/// Messages held per call when the request does not say.
const DEFAULT_BUFFER_LIMIT: u32 = 1024;
/// The most a request may ask for.
const MAX_BUFFER_LIMIT: u32 = 65_536;

/// The `redistower.v1.PubSub` service over any redis-tower executor.
#[derive(Clone)]
pub struct PubSubService<E> {
    backend: Backend<E>,
}

impl<E> PubSubService<E> {
    /// Serve pub/sub from `backend`.
    pub fn new(backend: Backend<E>) -> Self {
        Self { backend }
    }
}

/// Why a subscription stream ended, left by the pump for the response stream.
type Ending = Arc<Mutex<Option<Status>>>;

#[tonic::async_trait]
impl<E> PubSub for PubSubService<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    type SubscribeStream = ResponseStream<SubscribeResponse>;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let call = Call::of(&request)?;
        let SubscribeRequest {
            channels,
            patterns,
            buffer_limit,
        } = request.into_inner();
        if channels.is_empty() && patterns.is_empty() {
            return Err(invalid(
                "NO_SUBSCRIPTIONS",
                "at least one channel or pattern is required",
            ));
        }
        let limit = buffer_limit
            .unwrap_or(DEFAULT_BUFFER_LIMIT)
            .clamp(1, MAX_BUFFER_LIMIT) as usize;

        // Returns only when Redis has confirmed every subscription, so the
        // `Subscribed` event below is true by the time the caller reads it.
        let connection = within(call, open(self.backend.url(), &channels, &patterns)).await?;

        let (buffer, buffered) = mpsc::channel(limit);
        let ending = Ending::default();
        tokio::spawn(pump(connection, buffer, Arc::clone(&ending)));

        let subscribed = stream::once(async { Ok(event(Event::Subscribed(Subscribed {}))) });
        let messages = stream::unfold(Some((buffered, ending)), |state| async {
            let (mut buffered, ending) = state?;
            match buffered.recv().await {
                Some(message) => Some((Ok(message), Some((buffered, ending)))),
                // The pump has stopped and the buffer is drained. Say why,
                // then end.
                None => {
                    let status = ending.lock().ok().and_then(|mut ending| ending.take());
                    status.map(|status| (Err(status), None))
                }
            }
        });
        Ok(Response::new(Box::pin(subscribed.chain(messages))))
    }

    async fn publish(
        &self,
        request: Request<PublishRequest>,
    ) -> Result<Response<PublishResponse>, Status> {
        let call = Call::of(&request)?;
        let PublishRequest { channel, payload } = request.into_inner();
        let receivers = self
            .backend
            .run(call, Publish::new(channel, payload))
            .await?;
        Ok(Response::new(PublishResponse {
            receivers: u64::try_from(receivers).unwrap_or(0),
        }))
    }
}

/// Open a dedicated connection and subscribe it, waiting for confirmation.
async fn open(
    url: &str,
    channels: &[Bytes],
    patterns: &[Bytes],
) -> Result<BinaryPubSubConnection, Status> {
    let connection = RedisConnection::connect_url(url).await.map_err(to_status)?;
    let mut connection = BinaryPubSubConnection::from_connection(connection).map_err(to_status)?;
    if !channels.is_empty() {
        let names: Vec<&[u8]> = channels.iter().map(Bytes::as_ref).collect();
        connection
            .subscribe_bytes(&names)
            .await
            .map_err(to_status)?;
    }
    if !patterns.is_empty() {
        let names: Vec<&[u8]> = patterns.iter().map(Bytes::as_ref).collect();
        connection
            .psubscribe_bytes(&names)
            .await
            .map_err(to_status)?;
    }
    Ok(connection)
}

/// Move messages from Redis into the call's buffer until the call ends.
///
/// Redis pushes messages whether or not anyone is reading, so this task
/// always reads. It never waits for room in the buffer: a full buffer means
/// the caller is too slow, and the subscription ends with a status instead
/// of dropping a message from the middle of the stream.
///
/// Dropping `connection` closes the socket, which is how Redis learns the
/// subscriptions are gone. That happens on every path out of this function,
/// including the one taken when the caller cancels (`buffer.closed()`).
async fn pump(
    mut connection: BinaryPubSubConnection,
    buffer: mpsc::Sender<SubscribeResponse>,
    ending: Ending,
) {
    let status = loop {
        let next = tokio::select! {
            biased;
            () = buffer.closed() => return,
            next = connection.next() => next,
        };
        match next {
            Some(Ok(message)) => match buffer.try_send(event(Event::Message(convert(message)))) {
                Ok(()) => {}
                Err(TrySendError::Closed(_)) => return,
                Err(TrySendError::Full(_)) => {
                    break adapter_status(
                        Code::ResourceExhausted,
                        "SLOW_SUBSCRIBER",
                        format!(
                            "subscriber fell more than {} messages behind; \
                             later messages were not delivered",
                            buffer.max_capacity()
                        ),
                    );
                }
            },
            Some(Err(error)) => break to_status(error),
            None => break to_status(RedisError::ConnectionClosed),
        }
    };
    // Unsubscribe first, then publish the reason, then (by returning) close
    // the buffer so the response stream reaches the reason.
    drop(connection);
    if let Ok(mut ending) = ending.lock() {
        *ending = Some(status);
    }
}

fn convert(message: BinaryPubSubMessage) -> PubSubMessage {
    PubSubMessage {
        channel: message.channel,
        payload: message.payload,
        pattern: message.pattern,
    }
}

fn event(event: Event) -> SubscribeResponse {
    SubscribeResponse { event: Some(event) }
}
