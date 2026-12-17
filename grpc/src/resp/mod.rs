//! A RESP listener in front of the `redistower.v1` services. Stretch, M8.
//!
//! A stock Redis client connects here and speaks RESP2. Each command becomes
//! a typed request, goes through the generated gRPC client into whatever
//! tower service the listener was given, and the typed reply is written back
//! as RESP:
//!
//! ```text
//! redis-cli ── RESP ──> this listener ── redistower.v1 call ──> your layers ──> routes(backend) ──> Redis
//! ```
//!
//! So a client that has never heard of gRPC still passes through the same
//! contract and the same layers as a gRPC caller. The listener can only
//! carry what the contract has: the commands of the slice, plus the handful
//! a client sends while connecting.
//!
//! MULTI, EXEC and WATCH work without a session on the far side. The
//! listener queues typed commands locally and sends one
//! `Transactions.Exec`; a WATCH is a `Get` whose reply becomes a condition
//! on that `Exec`.

mod command;
mod reply;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use redis_tower::{Frame, RespCodec};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;
use tonic::body::Body;
use tonic::client::GrpcService;
use tonic::codegen::{Body as HttpBody, StdError};
use tonic::{Code, Status};

use crate::pb::exec_command::Command as Kind;
use crate::pb::exec_reply::Reply as Shaped;
use crate::pb::hashes_client::HashesClient;
use crate::pb::scripting_client::ScriptingClient;
use crate::pb::sorted_sets_client::SortedSetsClient;
use crate::pb::strings_client::StringsClient;
use crate::pb::transactions_client::TransactionsClient;
use crate::pb::{ExecCommand, ExecCondition, ExecRequest, GetRequest};

use command::Parsed;

/// Accept RESP connections on `listener` and serve them from `service`.
///
/// `service` is anything a generated gRPC client can call: the value
/// [`routes`](crate::routes) returns, that value under tower layers, or a
/// channel to a server somewhere else. Runs until accepting fails.
pub async fn serve<S>(listener: TcpListener, service: S) -> std::io::Result<()>
where
    S: GrpcService<Body> + Clone + Send + 'static,
    S::Error: Into<StdError>,
    S::Future: Send,
    S::ResponseBody: HttpBody<Data = Bytes> + Send + 'static,
    <S::ResponseBody as HttpBody>::Error: Into<StdError> + Send,
{
    loop {
        let (socket, _) = listener.accept().await?;
        let service = service.clone();
        tokio::spawn(async move {
            connection(socket, service).await;
        });
    }
}

/// One client connection: read a command, answer it, repeat.
async fn connection<S>(socket: TcpStream, service: S)
where
    S: GrpcService<Body> + Clone + Send + 'static,
    S::Error: Into<StdError>,
    S::Future: Send,
    S::ResponseBody: HttpBody<Data = Bytes> + Send + 'static,
    <S::ResponseBody as HttpBody>::Error: Into<StdError> + Send,
{
    // Small writes, one per reply: do not let the kernel hold them back.
    let _ = socket.set_nodelay(true);
    let mut wire = Framed::new(socket, RespCodec::new());
    let mut session = Session::new(service);
    // A frame that does not parse ends the connection: after it, where the
    // next command starts is unknown.
    while let Some(Ok(frame)) = wire.next().await {
        let (reply, open) = session.handle(frame).await;
        if wire.send(reply).await.is_err() || !open {
            break;
        }
    }
}

/// What one connection remembers between commands.
struct Session<S> {
    strings: StringsClient<S>,
    hashes: HashesClient<S>,
    sorted_sets: SortedSetsClient<S>,
    scripting: ScriptingClient<S>,
    transactions: TransactionsClient<S>,
    /// What WATCH read. Sent as the conditions of the next EXEC.
    watched: Vec<ExecCondition>,
    /// The commands queued since MULTI, when inside one.
    queue: Option<Queue>,
}

#[derive(Default)]
struct Queue {
    commands: Vec<ExecCommand>,
    /// A command was refused while queueing, so EXEC must refuse too.
    poisoned: bool,
}

impl<S> Session<S>
where
    S: GrpcService<Body> + Clone + Send + 'static,
    S::Error: Into<StdError>,
    S::Future: Send,
    S::ResponseBody: HttpBody<Data = Bytes> + Send + 'static,
    <S::ResponseBody as HttpBody>::Error: Into<StdError> + Send,
{
    fn new(service: S) -> Self {
        Self {
            strings: StringsClient::new(service.clone()),
            hashes: HashesClient::new(service.clone()),
            sorted_sets: SortedSetsClient::new(service.clone()),
            scripting: ScriptingClient::new(service.clone()),
            transactions: TransactionsClient::new(service),
            watched: Vec::new(),
            queue: None,
        }
    }

    /// Answer one command. The flag is false when the connection should
    /// close after the reply.
    async fn handle(&mut self, frame: Frame) -> (Frame, bool) {
        let parsed = match command::parse(frame) {
            Ok(parsed) => parsed,
            Err(refusal) => {
                // Redis's rule: a command refused inside MULTI spoils the
                // transaction.
                if let Some(queue) = &mut self.queue {
                    queue.poisoned = true;
                }
                return (refusal, true);
            }
        };
        let reply = match parsed {
            Parsed::Quit => return (reply::ok(), false),
            Parsed::Multi => self.multi(),
            Parsed::Exec => self.exec().await,
            Parsed::Discard => self.discard(),
            Parsed::Watch(keys) => self.watch(keys).await,
            Parsed::Unwatch => {
                self.watched.clear();
                reply::ok()
            }
            Parsed::Typed(kind) => match &mut self.queue {
                Some(queue) => {
                    queue.commands.push(ExecCommand {
                        command: Some(kind),
                    });
                    reply::queued()
                }
                None => match self.call(kind).await {
                    Ok(shaped) => reply::from_shaped(shaped),
                    Err(status) => reply::from_status(&status),
                },
            },
            Parsed::Local(answer) => match &mut self.queue {
                // Redis would queue these too. The batch contract has no
                // place for them, so the transaction is refused instead.
                Some(queue) => {
                    queue.poisoned = true;
                    reply::error("ERR only commands of redistower.v1 can be queued inside MULTI")
                }
                None => answer,
            },
        };
        (reply, true)
    }

    /// One command, as one unary call to the service that owns it.
    async fn call(&mut self, kind: Kind) -> Result<Shaped, Status> {
        Ok(match kind {
            Kind::Get(request) => Shaped::Get(self.strings.get(request).await?.into_inner()),
            Kind::Set(request) => Shaped::Set(self.strings.set(request).await?.into_inner()),
            Kind::Mget(request) => Shaped::Mget(self.strings.mget(request).await?.into_inner()),
            Kind::Hgetall(request) => {
                Shaped::Hgetall(self.hashes.hgetall(request).await?.into_inner())
            }
            Kind::Zrange(request) => {
                Shaped::Zrange(self.sorted_sets.zrange(request).await?.into_inner())
            }
            Kind::ZrangeWithScores(request) => Shaped::ZrangeWithScores(
                self.sorted_sets
                    .zrange_with_scores(request)
                    .await?
                    .into_inner(),
            ),
            Kind::Eval(request) => Shaped::Eval(self.scripting.eval(request).await?.into_inner()),
        })
    }

    fn multi(&mut self) -> Frame {
        if self.queue.is_some() {
            return reply::error("ERR MULTI calls can not be nested");
        }
        self.queue = Some(Queue::default());
        reply::ok()
    }

    fn discard(&mut self) -> Frame {
        if self.queue.take().is_none() {
            return reply::error("ERR DISCARD without MULTI");
        }
        self.watched.clear();
        reply::ok()
    }

    /// WATCH without a connection to hold it: read each key now, and let the
    /// next EXEC carry "it still reads the same" as a condition.
    async fn watch(&mut self, keys: Vec<Bytes>) -> Frame {
        if self.queue.is_some() {
            return reply::error("ERR WATCH inside MULTI is not allowed");
        }
        for key in keys {
            match self.strings.get(GetRequest { key: key.clone() }).await {
                Ok(read) => self.watched.push(ExecCondition {
                    key,
                    value: read.into_inner().value,
                }),
                // Conditions exist for string keys only.
                Err(status) if reply::reason(&status).as_deref() == Some("WRONGTYPE") => {
                    return reply::error(
                        "ERR WATCH of a key that is not a string is not supported by redistower.v1",
                    );
                }
                Err(status) => return reply::from_status(&status),
            }
        }
        reply::ok()
    }

    /// EXEC: the queue as one `Transactions.Exec`, the watches as its
    /// conditions.
    async fn exec(&mut self) -> Frame {
        let Some(queue) = self.queue.take() else {
            return reply::error("ERR EXEC without MULTI");
        };
        // EXEC ends the watch whether or not it commits.
        let conditions = std::mem::take(&mut self.watched);
        if queue.poisoned {
            return reply::error("EXECABORT Transaction discarded because of previous errors.");
        }
        if queue.commands.is_empty() {
            return Frame::Array(Some(Vec::new()));
        }
        let request = ExecRequest {
            commands: queue.commands,
            conditions,
        };
        match self.transactions.exec(request).await {
            Ok(response) => Frame::Array(Some(
                response
                    .into_inner()
                    .replies
                    .into_iter()
                    .map(|reply| match reply.reply {
                        Some(shaped) => reply::from_shaped(shaped),
                        None => reply::error("ERR the server sent a reply of an unknown kind"),
                    })
                    .collect(),
            )),
            // A watched key changed: the null reply a Redis client expects.
            Err(status)
                if status.code() == Code::Aborted
                    && reply::reason(&status).as_deref() == Some("CONDITION_FAILED") =>
            {
                Frame::Array(None)
            }
            Err(status) => reply::from_status(&status),
        }
    }
}
