//! `redistower.v1.Scripting`.

use redis_tower::RedisExecutor;
use redis_tower::commands::Eval;
use tonic::{Request, Response, Status};

use crate::pb::scripting_server::Scripting;
use crate::pb::{EvalRequest, EvalResponse};
use crate::unary::{Reply, Rpc, run};
use crate::{Backend, value_from_frame};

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
        run(&self.backend, request).await
    }
}

impl Rpc for EvalRequest {
    type Command = Eval;
    type Response = EvalResponse;

    fn command(self) -> Result<Eval, Status> {
        let mut command = Eval::new(self.script);
        for key in self.keys {
            command = command.key(key);
        }
        for arg in self.args {
            command = command.arg(arg);
        }
        Ok(command)
    }

    // A script can return anything, so this is the one unary reply that
    // stays dynamic.
    fn response(frame: Reply<Self>) -> Result<EvalResponse, Status> {
        Ok(EvalResponse {
            result: Some(value_from_frame(frame)?),
        })
    }
}
