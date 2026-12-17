//! Unary commands: one request, one reply. Track A.
//!
//! Each handler makes the same three moves: read the [`Call`](crate::Call),
//! turn the request message into a typed redis-tower command, and turn the
//! command's typed response into the reply message.

mod strings;

use redis_tower::RedisExecutor;
use tonic::service::RoutesBuilder;

use crate::Backend;
use crate::pb::strings_server::StringsServer;

pub use strings::StringsService;

/// Add every implemented unary service to `routes`.
pub(crate) fn register<E>(routes: &mut RoutesBuilder, backend: &Backend<E>)
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    routes.add_service(StringsServer::new(StringsService::new(backend.clone())));
}
