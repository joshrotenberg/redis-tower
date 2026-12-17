//! `redistower.v1.Scripting`.

use redis_tower::RedisExecutor;
use redis_tower::commands::Eval;
use tonic::{Request, Response, Status};

use crate::pb::scripting_server::Scripting;
use crate::pb::{EvalRequest, EvalResponse};
use crate::{Backend, Call, value_from_frame};

/// The `redistower.v1.Scripting` service over any redis-tower executor.
#[derive(Clone)]
pub struct ScriptingService<E> {
    backend: Backend<E>,
}

impl<E> ScriptingService<E> {
    /// Serve scripting commands from `backend`.
    pub fn new(backend: Backend<E>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl<E> Scripting for ScriptingService<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    async fn eval(&self, request: Request<EvalRequest>) -> Result<Response<EvalResponse>, Status> {
        let call = Call::of(&request)?;
        let EvalRequest { script, keys, args } = request.into_inner();
        let mut command = Eval::new(script);
        for key in keys {
            command = command.key(key);
        }
        for arg in args {
            command = command.arg(arg);
        }
        // A script can return anything, so this is the one unary reply that
        // stays dynamic.
        let frame = self.backend.run(call, command).await?;
        Ok(Response::new(EvalResponse {
            result: Some(value_from_frame(frame)?),
        }))
    }
}
