//! Streaming commands: SCAN, SUBSCRIBE and XREADGROUP. Track B.
//!
//! | Service | RPC | Shape | Connection |
//! |---|---|---|---|
//! | [`KeysService`] | `Scan` | server stream | shared executor |
//! | [`PubSubService`] | `Subscribe` | server stream | one per call |
//! | [`PubSubService`] | `Publish` | unary | shared executor |
//! | [`StreamsService`] | `Xadd` | unary | shared executor |
//! | [`StreamsService`] | `Xreadgroup` | bidirectional | one per call for reads; acks on the shared executor |
//!
//! A call that needs a connection of its own opens it from
//! [`Backend::url`](crate::Backend::url) and closes it when the call ends,
//! however the call ends. That close is what undoes the call's effect on the
//! Redis side: subscriptions disappear and a blocked read is abandoned.

mod keys;
mod pubsub;
mod xstreams;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;

use futures::Stream;
use redis_tower::RedisExecutor;
use tonic::service::RoutesBuilder;
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

use crate::pb::keys_server::KeysServer;
use crate::pb::pub_sub_server::PubSubServer;
use crate::pb::streams_server::StreamsServer;
use crate::{Backend, Call, DOMAIN_ADAPTER};

pub use keys::KeysService;
pub use pubsub::PubSubService;
pub use xstreams::StreamsService;

/// The response stream type of every streaming RPC in this module.
pub type ResponseStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Add every implemented streaming service to `routes`.
pub(crate) fn register<E>(routes: &mut RoutesBuilder, backend: &Backend<E>)
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    routes.add_service(KeysServer::new(KeysService::new(backend.clone())));
    routes.add_service(PubSubServer::new(PubSubService::new(backend.clone())));
    routes.add_service(StreamsServer::new(StreamsService::new(backend.clone())));
}

/// A status raised on this side of Redis, with the same `ErrorInfo` shape as
/// [`to_status`](crate::to_status) gives a redis-tower error.
fn adapter_status(code: Code, reason: &str, message: impl Into<String>) -> Status {
    let details = ErrorDetails::with_error_info(reason, DOMAIN_ADAPTER, HashMap::new());
    Status::with_error_details(code, message, details)
}

/// `INVALID_ARGUMENT` for a request this side refuses before asking Redis.
fn invalid(reason: &str, message: impl Into<String>) -> Status {
    adapter_status(Code::InvalidArgument, reason, message)
}

/// Run the setup phase of a streaming call within the call's deadline.
///
/// Only setup is bounded here. Once the stream is open the caller's own
/// deadline cancels the call, which is what tears the stream down.
async fn within<T>(
    call: Call,
    setup: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    match call.deadline() {
        None => setup.await,
        Some(deadline) => tokio::time::timeout_at(deadline, setup)
            .await
            .unwrap_or_else(|_| {
                Err(adapter_status(
                    Code::DeadlineExceeded,
                    "COMMAND_TIMEOUT",
                    "deadline exceeded while opening the stream",
                ))
            }),
    }
}
