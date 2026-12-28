//! Unary commands: one request, one reply. Track A.
//!
//! Every RPC here is the same three moves: turn the request message into a
//! typed redis-tower command, run it, and turn the command's typed reply into
//! the response message. [`Rpc`] names the first and the last, which are pure,
//! and [`run`] is the middle. `Transactions.Exec` reuses the two pure moves to
//! queue the same commands inside MULTI.

mod hashes;
mod scripting;
mod sorted_sets;
mod strings;

use redis_tower::{Command, RedisExecutor};
use tonic::service::RoutesBuilder;
use tonic::{Code, Request, Response, Status};

use crate::pb::hashes_server::HashesServer;
use crate::pb::scripting_server::ScriptingServer;
use crate::pb::sorted_sets_server::SortedSetsServer;
use crate::pb::strings_server::StringsServer;
use crate::{Backend, Call, adapter_status};

pub use hashes::HashesService;
pub use scripting::ScriptingService;
pub use sorted_sets::SortedSetsService;
pub use strings::StringsService;

/// Add every implemented unary service to `routes`.
pub(crate) fn register<E>(routes: &mut RoutesBuilder, backend: &Backend<E>)
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    routes.add_service(StringsServer::new(StringsService::new(backend.clone())));
    routes.add_service(HashesServer::new(HashesService::new(backend.clone())));
    routes.add_service(SortedSetsServer::new(SortedSetsService::new(
        backend.clone(),
    )));
    routes.add_service(ScriptingServer::new(ScriptingService::new(backend.clone())));
}

/// One RPC as two pure conversions around a redis-tower command.
///
/// Implemented on the request message. Neither method talks to Redis, so a
/// request can be validated, and a batch of them queued, before anything is
/// sent.
pub(crate) trait Rpc: Sized {
    /// The redis-tower command this request becomes.
    type Command: Command;
    /// The response message of the RPC.
    type Response;

    /// Validate the request and build its command.
    fn command(self) -> Result<Self::Command, Status>;

    /// Shape the command's typed reply into the response message.
    fn response(reply: Reply<Self>) -> Result<Self::Response, Status>;
}

/// What the command behind the request `R` returns.
pub(crate) type Reply<R> = <<R as Rpc>::Command as Command>::Response;

/// Run one request as one command on the shared executor.
pub(crate) async fn run<E, R>(
    backend: &Backend<E>,
    request: Request<R>,
) -> Result<Response<R::Response>, Status>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
    R: Rpc,
{
    let call = Call::of(&request)?;
    let command = request.into_inner().command()?;
    let reply = backend.run(call, command).await?;
    Ok(Response::new(R::response(reply)?))
}

/// `INVALID_ARGUMENT` for a request refused on this side, before Redis sees it.
pub(crate) fn invalid(reason: &str, message: impl Into<String>) -> Status {
    adapter_status(Code::InvalidArgument, reason, message)
}
