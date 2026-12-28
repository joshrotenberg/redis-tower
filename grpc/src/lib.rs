//! A typed gRPC face for redis-tower.
//!
//! This crate is the seam between two Tower stacks:
//!
//! ```text
//! your tonic server            Service<http::Request>: auth, tracing, limits
//!   └─ redistower.v1 services       this crate
//!        └─ redis-tower        RedisExecutor: cache, retry, breaker, cluster
//!             └─ resp-rs
//! ```
//!
//! [`routes`] returns the `redistower.v1` services as one [`tonic::service::Routes`],
//! which is a Tower service. Mount it in a tonic server of its own, next to
//! other services in an existing server, or under whatever layers that server
//! already applies.
//!
//! Every handler is generic over [`redis_tower::RedisExecutor`], so the same
//! services run against a standalone, cluster, sentinel or cached client, with
//! whatever redis-tower layers that client carries.
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use redis_tower_grpc::{Backend, routes};
//!
//! let backend = Backend::connect("redis://127.0.0.1:6379").await?;
//! tonic::transport::Server::builder()
//!     .add_routes(routes(backend))
//!     .serve("127.0.0.1:50051".parse()?)
//!     .await?;
//! # Ok(())
//! # }
//! ```

/// Generated `redistower.v1` messages, clients and server traits.
pub mod pb {
    #![allow(missing_docs, clippy::all, clippy::pedantic)]
    tonic::include_proto!("redistower.v1");
}

mod backend;
mod call;
mod error;
pub mod resp;
pub mod session;
pub mod streams;
pub mod unary;
mod value;

pub use backend::Backend;
pub use call::Call;
pub use error::{DOMAIN_ADAPTER, DOMAIN_REDIS, adapter_status, to_status};
pub use value::value_from_frame;

use redis_tower::{RedisExecutor, TransactionExecutor};
use tonic::service::{Routes, RoutesBuilder};

/// Build every implemented `redistower.v1` service over one [`Backend`].
///
/// A service with no implementation yet is simply not registered, so calling
/// it returns `UNIMPLEMENTED`.
pub fn routes<E>(backend: Backend<E>) -> Routes
where
    E: RedisExecutor + TransactionExecutor + Clone + Send + Sync + 'static,
{
    let mut builder = RoutesBuilder::default();
    unary::register(&mut builder, &backend);
    streams::register(&mut builder, &backend);
    session::register(&mut builder, &backend);
    builder.routes()
}
