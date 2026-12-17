//! Streaming commands: SCAN, SUBSCRIBE and XREADGROUP. Track B.
//!
//! redis-tower already exposes these as `futures::Stream`s (`ScanStream`,
//! `PubSubConnection`, `StreamConsumer`). A tonic streaming handler returns a
//! `Stream` too, so each handler is mostly a `map` from one item type to the
//! other. Subscriptions and consumer loops need a connection of their own;
//! open it from [`Backend::url`](crate::Backend::url).

use redis_tower::RedisExecutor;
use tonic::service::RoutesBuilder;

use crate::Backend;

/// Add every implemented streaming service to `routes`.
pub(crate) fn register<E>(_routes: &mut RoutesBuilder, _backend: &Backend<E>)
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
}
