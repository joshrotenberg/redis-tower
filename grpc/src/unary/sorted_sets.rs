//! `redistower.v1.SortedSets`.

use bytes::Bytes;
use redis_tower::commands::{ZRange, ZRevRangeWithScores};
use redis_tower::{Command, Frame, RedisError, RedisExecutor};
use tonic::{Request, Response, Status};

use crate::Backend;
use crate::pb::sorted_sets_server::SortedSets;
use crate::pb::{
    ScoredMember, ZrangeRequest, ZrangeResponse, ZrangeWithScoresRequest, ZrangeWithScoresResponse,
};
use crate::unary::{Reply, Rpc, run};

/// The `redistower.v1.SortedSets` service over any redis-tower executor.
#[derive(Clone)]
pub struct SortedSetsService<E> {
    backend: Backend<E>,
}

impl<E> SortedSetsService<E> {
    /// Serve sorted-set commands from `backend`.
    pub fn new(backend: Backend<E>) -> Self {
        Self { backend }
    }
}

#[tonic::async_trait]
impl<E> SortedSets for SortedSetsService<E>
where
    E: RedisExecutor + Clone + Send + Sync + 'static,
{
    async fn zrange(
        &self,
        request: Request<ZrangeRequest>,
    ) -> Result<Response<ZrangeResponse>, Status> {
        run(&self.backend, request).await
    }

    async fn zrange_with_scores(
        &self,
        request: Request<ZrangeWithScoresRequest>,
    ) -> Result<Response<ZrangeWithScoresResponse>, Status> {
        run(&self.backend, request).await
    }
}

impl Rpc for ZrangeRequest {
    type Command = ZRange;
    type Response = ZrangeResponse;

    fn command(self) -> Result<ZRange, Status> {
        Ok(ZRange::new(self.key, self.start, self.stop))
    }

    fn response(members: Reply<Self>) -> Result<ZrangeResponse, Status> {
        Ok(ZrangeResponse { members })
    }
}

impl Rpc for ZrangeWithScoresRequest {
    type Command = ZRangeWithScores;
    type Response = ZrangeWithScoresResponse;

    fn command(self) -> Result<ZRangeWithScores, Status> {
        Ok(ZRangeWithScores {
            key: self.key,
            start: self.start,
            stop: self.stop,
        })
    }

    fn response(pairs: Reply<Self>) -> Result<ZrangeWithScoresResponse, Status> {
        Ok(ZrangeWithScoresResponse {
            members: pairs
                .into_iter()
                .map(|(member, score)| ScoredMember { member, score })
                .collect(),
        })
    }
}

/// `ZRANGE key start stop WITHSCORES`.
///
/// redis-tower-commands has `ZRevRangeWithScores` but no ascending
/// counterpart, so the command is defined here through the public [`Command`]
/// trait.
pub(crate) struct ZRangeWithScores {
    key: Bytes,
    start: i64,
    stop: i64,
}

impl Command for ZRangeWithScores {
    type Response = Vec<(Bytes, f64)>;

    fn to_frame(&self) -> Frame {
        let bulk = |bytes: Bytes| Frame::BulkString(Some(bytes));
        Frame::Array(Some(vec![
            bulk(Bytes::from_static(b"ZRANGE")),
            bulk(self.key.clone()),
            bulk(self.start.to_string().into()),
            bulk(self.stop.to_string().into()),
            bulk(Bytes::from_static(b"WITHSCORES")),
        ]))
    }

    fn parse_response(&self, frame: Frame) -> Result<Self::Response, RedisError> {
        // The reply has the shape of ZREVRANGE WITHSCORES: flat under RESP2,
        // nested pairs under RESP3, scores as bulk strings or doubles. That
        // parser is private to redis-tower-commands, so borrow it through the
        // command that owns it instead of writing a second one.
        ZRevRangeWithScores::new(self.key.clone(), self.start, self.stop).parse_response(frame)
    }

    fn name(&self) -> &str {
        "ZRANGE"
    }

    fn idempotent(&self) -> bool {
        true
    }
}
