//! `redistower.v1.Hashes`.

use redis_tower::RedisExecutor;
use redis_tower::commands::HGetAll;
use tonic::{Request, Response, Status};

use crate::pb::hashes_server::Hashes;
use crate::pb::{HashField, HgetallRequest, HgetallResponse};
use crate::{Backend, Call};

/// The `redistower.v1.Hashes` service over any redis-tower executor.
#[derive(Clone)]
pub struct HashesService<E> {
    backend: Backend<E>,
}

impl<E> HashesService<E> {
    /// Serve hash commands from `backend`.
    pub fn new(backend: Backend<E>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl<E> Hashes for HashesService<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    async fn hgetall(
        &self,
        request: Request<HgetallRequest>,
    ) -> Result<Response<HgetallResponse>, Status> {
        let call = Call::of(&request)?;
        let HgetallRequest { key } = request.into_inner();
        // redis-tower returns the same pairs under RESP2 (a flat array) and
        // RESP3 (a map), so the difference never reaches this layer.
        let pairs = self.backend.run(call, HGetAll::new(key)).await?;
        Ok(Response::new(HgetallResponse {
            fields: pairs
                .into_iter()
                .map(|(field, value)| HashField { field, value })
                .collect(),
        }))
    }
}
