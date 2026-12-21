//! Work that spans more than one command. Track A (M3).
//!
//! | Service | RPC | Shape | Connection |
//! |---|---|---|---|
//! | [`TransactionsService`] | `Exec` | unary | shared executor |
//! | [`TransactionsService`] | `Exec` with conditions | unary | one per call |
//!
//! There is no session: WATCH became a list of conditions on `Exec`. The
//! reasoning is at the top of `proto/redistower/v1/transactions.proto`.

mod transactions;

use redis_tower::{RedisExecutor, TransactionExecutor};
use tonic::service::RoutesBuilder;

use crate::Backend;
use crate::pb::transactions_server::TransactionsServer;

pub use transactions::TransactionsService;

/// Add every implemented session service to `routes`.
pub(crate) fn register<E>(routes: &mut RoutesBuilder, backend: &Backend<E>)
where
    E: RedisExecutor + TransactionExecutor + Clone + Send + Sync + 'static,
{
    routes.add_service(TransactionsServer::new(TransactionsService::new(
        backend.clone(),
    )));
}
