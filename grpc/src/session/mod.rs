//! Work that spans more than one command on one connection. Track A (M3).
//!
//! MULTI/EXEC batches and WATCH sessions. See the open design point at the
//! top of `proto/redistower/v1/transactions.proto`.

use redis_tower::RedisExecutor;
use tonic::service::RoutesBuilder;

use crate::Backend;

/// Add every implemented session service to `routes`.
pub(crate) fn register<E>(_routes: &mut RoutesBuilder, _backend: &Backend<E>)
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
}
