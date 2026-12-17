//! `redistower.v1.Strings`.

use redis_tower::RedisExecutor;
use redis_tower::commands::Get;
use tonic::{Request, Response, Status};

use crate::pb::strings_server::Strings;
use crate::pb::{GetRequest, GetResponse, MgetRequest, MgetResponse, SetRequest, SetResponse};
use crate::{Backend, Call};

/// The `redistower.v1.Strings` service over any redis-tower executor.
#[derive(Clone)]
pub struct StringsService<E> {
    backend: Backend<E>,
}

impl<E> StringsService<E> {
    /// Serve string commands from `backend`.
    pub fn new(backend: Backend<E>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl<E> Strings for StringsService<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let call = Call::of(&request)?;
        let GetRequest { key } = request.into_inner();
        let value = self.backend.run(call, Get::new(key)).await?;
        Ok(Response::new(GetResponse { value }))
    }

    async fn set(&self, _request: Request<SetRequest>) -> Result<Response<SetResponse>, Status> {
        Err(Status::unimplemented("Set lands in M1"))
    }

    async fn mget(&self, _request: Request<MgetRequest>) -> Result<Response<MgetResponse>, Status> {
        Err(Status::unimplemented("Mget lands in M1"))
    }
}
