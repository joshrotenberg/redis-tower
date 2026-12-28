//! What the gRPC services run against.

use std::sync::Arc;

use redis_tower::{
    Command, MultiplexedClient, RedisConnection, RedisError, RedisExecutor, WithDeadline,
};
use tonic::Status;

use crate::{Call, to_status};

/// A redis-tower executor plus the URL it was built from.
///
/// Unary commands share the executor. Work that needs a connection of its own
/// (a subscription, a blocking read, a WATCH window) takes one from
/// [`Backend::connection`].
#[derive(Clone)]
pub struct Backend<E> {
    executor: E,
    url: Arc<str>,
}

impl Backend<MultiplexedClient> {
    /// Connect an auto-pipelined client to `url`.
    pub async fn connect(url: &str) -> Result<Self, RedisError> {
        let executor = MultiplexedClient::connect_url(url).await?;
        Ok(Self::new(executor, url))
    }
}

impl<E> Backend<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    /// Wrap an existing executor. `url` must reach the same deployment.
    pub fn new(executor: E, url: impl Into<Arc<str>>) -> Self {
        Self {
            executor,
            url: url.into(),
        }
    }

    /// The URL dedicated connections are opened from.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// A connection that belongs to one call.
    ///
    /// For state Redis keeps per connection: subscriptions, a blocking read,
    /// the window between WATCH and EXEC. The caller owns it; dropping it
    /// closes the socket, which is what undoes that state on the Redis side.
    ///
    /// Each call opens a new connection. Nothing is pooled, so this costs a
    /// TCP connect and a handshake every time.
    pub async fn connection(&self) -> Result<RedisConnection, Status> {
        RedisConnection::connect_url(&self.url)
            .await
            .map_err(to_status)
    }

    /// A handle to the shared executor.
    pub fn executor(&self) -> E {
        self.executor.clone()
    }

    /// Run one typed command on behalf of one unary call.
    ///
    /// The call's deadline, when it has one, travels with the command as a
    /// [`WithDeadline`], so redis-tower can drop it instead of sending it late.
    /// A failure becomes a [`Status`] through [`to_status`].
    pub async fn run<C: Command>(&self, call: Call, command: C) -> Result<C::Response, Status> {
        let mut executor = self.executor.clone();
        let result = match call.deadline() {
            Some(deadline) => executor.execute(WithDeadline::new(command, deadline)).await,
            None => executor.execute(command).await,
        };
        result.map_err(to_status)
    }
}
