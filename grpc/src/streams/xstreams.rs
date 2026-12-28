//! `redistower.v1.Streams`.

use std::collections::HashSet;

use bytes::Bytes;
use redis_tower::commands::{self, XAck, XAdd, XReadGroup};
use redis_tower::{RedisConnection, RedisExecutor};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use super::{ResponseStream, invalid, within};
use crate::pb::streams_server::Streams;
use crate::pb::xreadgroup_request::Action;
use crate::pb::xreadgroup_response::Event;
use crate::pb::{
    StreamEntry, StreamField, XaddRequest, XaddResponse, XreadgroupAck, XreadgroupAcked,
    XreadgroupDelivery, XreadgroupRequest, XreadgroupResponse, XreadgroupStart,
};
use crate::{Backend, Call, to_status};

/// Entries per read when `XreadgroupStart.batch_size` is absent.
const DEFAULT_BATCH_SIZE: u32 = 10;
/// The most entries one read may ask for.
const MAX_BATCH_SIZE: u32 = 1000;
/// How long one `XREADGROUP` blocks before it is sent again.
///
/// Finite so that a dead connection to Redis is noticed within this long. A
/// cancelled call does not wait for it: the read is dropped with its
/// connection.
const BLOCK_MS: u64 = 5000;

/// The `redistower.v1.Streams` service over any redis-tower executor.
#[derive(Clone)]
pub struct StreamsService<E> {
    backend: Backend<E>,
}

impl<E> StreamsService<E> {
    /// Serve stream commands from `backend`.
    pub fn new(backend: Backend<E>) -> Self {
        Self { backend }
    }
}

/// Where the read loop and the ack loop both send what the caller sees.
type Outbound = mpsc::Sender<Result<XreadgroupResponse, Status>>;

#[tonic::async_trait]
impl<E> Streams for StreamsService<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    async fn xadd(&self, request: Request<XaddRequest>) -> Result<Response<XaddResponse>, Status> {
        let call = Call::of(&request)?;
        let XaddRequest { key, fields } = request.into_inner();
        if fields.is_empty() {
            return Err(invalid("NO_FIELDS", "an entry needs at least one field"));
        }
        let command = fields
            .into_iter()
            .fold(XAdd::new(key), |command, StreamField { field, value }| {
                command.field(field, value)
            });
        let id = self.backend.run(call, command).await?;
        Ok(Response::new(XaddResponse { id }))
    }

    type XreadgroupStream = ResponseStream<XreadgroupResponse>;

    async fn xreadgroup(
        &self,
        request: Request<Streaming<XreadgroupRequest>>,
    ) -> Result<Response<Self::XreadgroupStream>, Status> {
        let call = Call::of(&request)?;
        let mut requests = request.into_inner();

        let consumer = within(call, async {
            match requests.message().await?.and_then(|request| request.action) {
                Some(Action::Start(start)) => Consumer::new(start),
                _ => Err(invalid(
                    "START_REQUIRED",
                    "the first message on the call must be `start`",
                )),
            }
        })
        .await?;
        // Blocking reads would stall every other caller of the shared
        // executor, so they get a connection that belongs to this call.
        let connection = within(call, async {
            RedisConnection::connect_url(self.backend.url())
                .await
                .map_err(to_status)
        })
        .await?;

        // One slot: a read's entries are handed over one at a time, and the
        // next read is not sent until the last of them has been taken.
        let (outbound, responses) = mpsc::channel(1);
        let backend = self.backend.clone();
        tokio::spawn(async move {
            // Two loops share the call. Reads run on the dedicated
            // connection; acks run on the shared executor, so an ack never
            // waits behind a blocked read. Whichever stops first ends the
            // call, and dropping the other closes the dedicated connection.
            let outcome = tokio::select! {
                outcome = consumer.deliver(connection, &outbound) => outcome,
                outcome = consumer.acknowledge(requests, &backend, call, &outbound) => outcome,
                () = outbound.closed() => Ok(()),
            };
            if let Err(status) = outcome {
                let _ = outbound.send(Err(status)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(responses))))
    }
}

/// A validated `XreadgroupStart`.
struct Consumer {
    group: Bytes,
    name: Bytes,
    streams: Vec<Bytes>,
    batch_size: u64,
}

impl Consumer {
    fn new(start: XreadgroupStart) -> Result<Self, Status> {
        let XreadgroupStart {
            group,
            consumer,
            streams,
            batch_size,
        } = start;
        if group.is_empty() || consumer.is_empty() {
            return Err(invalid(
                "INVALID_START",
                "`group` and `consumer` must not be empty",
            ));
        }
        let distinct: HashSet<&Bytes> = streams.iter().collect();
        if streams.is_empty() || distinct.len() != streams.len() {
            return Err(invalid(
                "INVALID_START",
                "`streams` must name at least one stream, each once",
            ));
        }
        let batch_size = batch_size
            .unwrap_or(DEFAULT_BATCH_SIZE)
            .clamp(1, MAX_BATCH_SIZE);
        Ok(Self {
            group,
            name: consumer,
            streams,
            batch_size: u64::from(batch_size),
        })
    }

    /// Redeliver this consumer's pending entries, then read new ones forever.
    ///
    /// Returns `Ok` only when the caller has gone away.
    async fn deliver(
        &self,
        mut connection: RedisConnection,
        outbound: &Outbound,
    ) -> Result<(), Status> {
        // Pending history first. An explicit ID asks for entries already
        // delivered to this consumer with a greater ID, so the read is paged
        // by advancing the ID. Re-reading from `0` would return the same
        // unacknowledged page forever, since nothing here acknowledges.
        for stream in &self.streams {
            let mut after = "0".to_owned();
            loop {
                let read = XReadGroup::new(&self.group, &self.name, stream)
                    .with_id(&after)
                    .count(self.batch_size);
                let page = connection.execute(read).await.map_err(to_status)?;
                let entries: Vec<_> = page.into_iter().flat_map(|(_, entries)| entries).collect();
                let Some(last) = entries.last() else { break };
                after.clone_from(&last.id);
                for entry in entries {
                    if !send(outbound, delivery(stream.clone(), entry, true)).await {
                        return Ok(());
                    }
                }
            }
        }

        loop {
            let (first, rest) = self.streams.split_first().expect("validated as non-empty");
            let read = rest
                .iter()
                .fold(
                    XReadGroup::new(&self.group, &self.name, first),
                    |read, stream| read.stream(stream, ">"),
                )
                .count(self.batch_size)
                .block(BLOCK_MS);
            let reply = connection.execute(read).await.map_err(to_status)?;
            for (stream, entries) in reply {
                for entry in entries {
                    if !send(outbound, delivery(stream.clone(), entry, false)).await {
                        return Ok(());
                    }
                }
            }
        }
    }

    /// Apply each `ack` the caller sends and confirm it.
    ///
    /// Returns `Ok` when the caller closes or abandons the request stream.
    async fn acknowledge<E>(
        &self,
        mut requests: Streaming<XreadgroupRequest>,
        backend: &Backend<E>,
        call: Call,
        outbound: &Outbound,
    ) -> Result<(), Status>
    where
        E: RedisExecutor + Clone + Send + Sync + 'static,
    {
        loop {
            let request = match requests.message().await {
                Ok(Some(request)) => request,
                // Half-close is how a caller stops consuming. A broken
                // request stream has nobody left to report to.
                Ok(None) | Err(_) => return Ok(()),
            };
            let Some(Action::Ack(XreadgroupAck { stream, ids })) = request.action else {
                return Err(invalid(
                    "ACK_REQUIRED",
                    "every message after `start` must be `ack`",
                ));
            };
            // Without this check a typo in `stream` acknowledges nothing,
            // or acknowledges entries of a stream this call never read.
            if !self.streams.contains(&stream) {
                return Err(invalid(
                    "UNKNOWN_STREAM",
                    "`ack.stream` is not one of the streams named in `start`",
                ));
            }
            if ids.is_empty() {
                return Err(invalid("NO_IDS", "`ack.ids` must not be empty"));
            }
            let acknowledged = backend
                .run(call, XAck::ids(&stream, &self.group, &ids))
                .await?;
            let acked = XreadgroupAcked {
                stream,
                ids,
                acknowledged: u64::try_from(acknowledged).unwrap_or(0),
            };
            if !send(outbound, Event::Acked(acked)).await {
                return Ok(());
            }
        }
    }
}

/// Hand one event to the caller. `false` when the caller is gone.
async fn send(outbound: &Outbound, event: Event) -> bool {
    let response = XreadgroupResponse { event: Some(event) };
    outbound.send(Ok(response)).await.is_ok()
}

fn delivery(stream: Bytes, entry: commands::StreamEntry, redelivered: bool) -> Event {
    let fields = entry
        .fields
        .into_iter()
        .map(|(field, value)| StreamField { field, value })
        .collect();
    Event::Delivery(XreadgroupDelivery {
        entry: Some(StreamEntry {
            stream,
            id: entry.id,
            fields,
        }),
        redelivered,
    })
}
