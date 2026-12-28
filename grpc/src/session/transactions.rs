//! `redistower.v1.Transactions`.

use std::collections::HashMap;

use bytes::Bytes;
use redis_tower::commands::{Get, Watch};
use redis_tower::{
    Pipeline, PipelineResults, RedisError, RedisExecutor, Transaction, TransactionExecutor,
    TransactionResult,
};
use tonic::{Code, Request, Response, Status};
use tonic_types::{ErrorDetails, StatusExt};

use crate::pb::exec_command::Command as Kind;
use crate::pb::exec_reply::Reply as Shaped;
use crate::pb::transactions_server::Transactions;
use crate::pb::{ErrorValue, ExecCommand, ExecCondition, ExecReply, ExecRequest, ExecResponse};
use crate::unary::{Reply, Rpc, invalid};
use crate::{Backend, Call, DOMAIN_ADAPTER, to_status};

/// The `redistower.v1.Transactions` service over any redis-tower executor
/// that can run MULTI/EXEC.
#[derive(Clone)]
pub struct TransactionsService<E> {
    backend: Backend<E>,
}

impl<E> TransactionsService<E> {
    /// Serve transactions from `backend`.
    pub fn new(backend: Backend<E>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl<E> Transactions for TransactionsService<E>
where
    E: RedisExecutor + TransactionExecutor + Clone + Send + Sync + 'static,
{
    async fn exec(&self, request: Request<ExecRequest>) -> Result<Response<ExecResponse>, Status> {
        let call = Call::of(&request)?;
        let ExecRequest {
            commands,
            conditions,
        } = request.into_inner();
        // The whole batch is built, and so validated, before anything is
        // sent: a malformed third command must not let the first two run.
        let Batch {
            transaction,
            shapers,
        } = Batch::of(commands)?;

        let mut results = call
            .within(async {
                if conditions.is_empty() {
                    // The shared executor hands MULTI, the commands and EXEC
                    // over as one exchange, so nothing can interleave.
                    let mut executor = self.backend.executor();
                    match transaction.execute(&mut executor).await {
                        Ok(TransactionResult::Committed(results)) => Ok(results),
                        // Nothing is watched, so EXEC cannot refuse.
                        Ok(TransactionResult::Aborted) => {
                            Err(to_status(RedisError::TransactionAborted))
                        }
                        Err(error) => Err(to_status(error)),
                    }
                } else {
                    self.exec_if(&conditions, transaction).await
                }
            })
            .await?;

        let replies = shapers
            .into_iter()
            .enumerate()
            .map(|(index, shape)| ExecReply {
                reply: Some(shape(&mut results, index)),
            })
            .collect();
        Ok(Response::new(ExecResponse { replies }))
    }
}

impl<E> TransactionsService<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    /// Run `transaction` only if every condition holds when it commits.
    ///
    /// WATCH, the reads and EXEC must share one connection that nothing else
    /// uses, so this takes a connection of its own. However the call ends,
    /// dropping that connection is what releases the watch.
    async fn exec_if(
        &self,
        conditions: &[ExecCondition],
        transaction: Transaction,
    ) -> Result<PipelineResults, Status> {
        let mut connection = self.backend.connection().await?;

        // WATCH goes first, in the same round trip as the reads. A write that
        // lands after a read is then caught by EXEC instead of being missed.
        let keys = conditions.iter().map(|condition| condition.key.clone());
        let mut reads = Pipeline::new().push(Watch::keys(keys));
        for condition in conditions {
            reads = reads.push(Get::new(condition.key.clone()));
        }
        let mut current = reads.execute(&mut connection).await.map_err(to_status)?;
        current.take::<()>(0).map_err(to_status)?;

        for (index, condition) in conditions.iter().enumerate() {
            let holds = match current.take::<Option<Bytes>>(index + 1) {
                Ok(value) => value == condition.value,
                // The key now holds another type. That is not what the caller
                // read either, and reading again is how it finds out.
                Err(error) if error.server_error_prefix() == Some("WRONGTYPE") => false,
                Err(error) => return Err(to_status(error)),
            };
            if !holds {
                return Err(condition_failed(Some(index)));
            }
        }

        match transaction.execute(&mut connection).await {
            Ok(TransactionResult::Committed(results)) => Ok(results),
            // A watched key was written between the reads above and EXEC.
            Ok(TransactionResult::Aborted) => Err(condition_failed(None)),
            Err(error) => Err(to_status(error)),
        }
    }
}

/// Takes one command's slot out of the results and shapes it into its reply.
type Shaper = Box<dyn FnOnce(&mut PipelineResults, usize) -> Shaped + Send>;

/// A validated batch: the commands to queue, and how to shape each reply.
struct Batch {
    transaction: Transaction,
    shapers: Vec<Shaper>,
}

impl Batch {
    fn of(commands: Vec<ExecCommand>) -> Result<Self, Status> {
        if commands.is_empty() {
            return Err(invalid("NO_COMMANDS", "commands must not be empty"));
        }
        let mut batch = Self {
            transaction: Transaction::new(),
            shapers: Vec::with_capacity(commands.len()),
        };
        for (index, command) in commands.into_iter().enumerate() {
            let queued = match command.command {
                Some(Kind::Get(request)) => batch.queue(request, Shaped::Get),
                Some(Kind::Set(request)) => batch.queue(request, Shaped::Set),
                Some(Kind::Mget(request)) => batch.queue(request, Shaped::Mget),
                Some(Kind::Hgetall(request)) => batch.queue(request, Shaped::Hgetall),
                Some(Kind::Zrange(request)) => batch.queue(request, Shaped::Zrange),
                Some(Kind::ZrangeWithScores(request)) => {
                    batch.queue(request, Shaped::ZrangeWithScores)
                }
                Some(Kind::Eval(request)) => batch.queue(request, Shaped::Eval),
                // Unset, or a kind added to the contract after this server
                // was built: proto3 drops a oneof member it does not know.
                None => Err(invalid(
                    "UNKNOWN_COMMAND",
                    "the command is unset or of a kind this server does not know",
                )),
            };
            queued.map_err(|status| at(index, &status))?;
        }
        Ok(batch)
    }

    /// Queue one request through the same [`Rpc`] conversions its unary
    /// handler uses.
    fn queue<R>(&mut self, request: R, wrap: fn(R::Response) -> Shaped) -> Result<(), Status>
    where
        R: Rpc,
        R::Response: 'static,
    {
        let command = request.command()?;
        self.transaction = std::mem::take(&mut self.transaction).push(command);
        self.shapers.push(Box::new(move |results, index| {
            let response = results
                .take::<Reply<R>>(index)
                .map_err(error_value)
                .and_then(|reply| R::response(reply).map_err(|status| status_value(&status)));
            match response {
                Ok(response) => wrap(response),
                Err(error) => Shaped::Error(error),
            }
        }));
        Ok(())
    }
}

/// The same status, with the position of the command it is about.
fn at(index: usize, status: &Status) -> Status {
    Status::with_details(
        status.code(),
        format!("commands[{index}]: {}", status.message()),
        Bytes::copy_from_slice(status.details()),
    )
}

/// `ABORTED`: what the caller read is no longer true.
fn condition_failed(index: Option<usize>) -> Status {
    let (message, metadata) = match index {
        Some(index) => (
            format!("conditions[{index}] does not hold: the key changed since it was read"),
            HashMap::from([("condition".to_owned(), index.to_string())]),
        ),
        None => (
            "a conditioned key was written while the batch was committing".to_owned(),
            HashMap::new(),
        ),
    };
    let details = ErrorDetails::with_error_info("CONDITION_FAILED", DOMAIN_ADAPTER, metadata);
    Status::with_error_details(Code::Aborted, message, details)
}

/// One command's failure, in the shape a failed command has inside a reply.
fn error_value(error: RedisError) -> ErrorValue {
    match error.server_error_prefix() {
        Some(prefix) => ErrorValue {
            prefix: prefix.to_owned(),
            message: match error {
                RedisError::Redis(line) => line,
                other => other.to_string(),
            },
        },
        // Not from the server: the reply did not parse as the command's type.
        None => status_value(&to_status(error)),
    }
}

/// A failure raised on this side, named by its `ErrorInfo` reason.
fn status_value(status: &Status) -> ErrorValue {
    ErrorValue {
        prefix: status
            .get_details_error_info()
            .map(|info| info.reason)
            .unwrap_or_default(),
        message: status.message().to_owned(),
    }
}
