//! `redistower.v1.Strings`.

use redis_tower::RedisExecutor;
use redis_tower::commands::{Get, MGet, Set, SetWithOutcome};
use tonic::{Request, Response, Status};

use crate::Backend;
use crate::pb::strings_server::Strings;
use crate::pb::{
    GetRequest, GetResponse, MgetRequest, MgetResponse, OptionalBytes, SetCondition, SetRequest,
    SetResponse,
};
use crate::unary::{Reply, Rpc, invalid, run};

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
        run(&self.backend, request).await
    }

    async fn set(&self, request: Request<SetRequest>) -> Result<Response<SetResponse>, Status> {
        run(&self.backend, request).await
    }

    async fn mget(&self, request: Request<MgetRequest>) -> Result<Response<MgetResponse>, Status> {
        run(&self.backend, request).await
    }
}

impl Rpc for GetRequest {
    type Command = Get;
    type Response = GetResponse;

    fn command(self) -> Result<Get, Status> {
        Ok(Get::new(self.key))
    }

    fn response(value: Reply<Self>) -> Result<GetResponse, Status> {
        Ok(GetResponse { value })
    }
}

impl Rpc for SetRequest {
    // `SetWithOutcome` is redis-tower's unambiguous form: a plain `Set`
    // reports an unmet condition and an ordinary write the same way.
    type Command = SetWithOutcome;
    type Response = SetResponse;

    fn command(self) -> Result<SetWithOutcome, Status> {
        let mut command = Set::new(self.key, self.value);
        if let Some(ttl) = self.ttl {
            command = command.px(ttl_millis(ttl)?);
        }
        command = match SetCondition::try_from(self.condition) {
            Ok(SetCondition::Unspecified) => command,
            Ok(SetCondition::IfAbsent) => command.nx(),
            Ok(SetCondition::IfExists) => command.xx(),
            Err(_) => {
                return Err(invalid("UNKNOWN_ENUM_VALUE", "unknown SetCondition value"));
            }
        };
        Ok(command.with_outcome())
    }

    fn response(outcome: Reply<Self>) -> Result<SetResponse, Status> {
        Ok(SetResponse {
            applied: outcome.is_applied(),
        })
    }
}

impl Rpc for MgetRequest {
    type Command = MGet;
    type Response = MgetResponse;

    fn command(self) -> Result<MGet, Status> {
        // Redis answers an empty MGET with a generic `ERR` about arity.
        // Rejecting it here gives the caller a specific status code instead.
        if self.keys.is_empty() {
            return Err(invalid("NO_KEYS", "keys must not be empty"));
        }
        Ok(MGet::new(self.keys))
    }

    fn response(values: Reply<Self>) -> Result<MgetResponse, Status> {
        Ok(MgetResponse {
            values: values
                .into_iter()
                .map(|value| OptionalBytes { value })
                .collect(),
        })
    }
}

/// A time to live as whole milliseconds, which is Redis's precision.
///
/// A fraction of a millisecond rounds up, so a key never expires earlier than
/// asked. Zero, negative and unrepresentable durations are `INVALID_ARGUMENT`:
/// Redis rejects a non-positive expiry too, but under a generic `ERR`.
fn ttl_millis(ttl: prost_types::Duration) -> Result<u64, Status> {
    const NANOS_PER_MILLI: i64 = 1_000_000;
    let invalid = || invalid("INVALID_TTL", "ttl must be a positive duration");

    // A normalized Duration has nanos within one second and of the same sign
    // as seconds; anything else is rejected instead of guessed at.
    if ttl.seconds < 0 || !(0..1_000_000_000).contains(&ttl.nanos) {
        return Err(invalid());
    }
    let nanos = i64::from(ttl.nanos);
    let millis = ttl
        .seconds
        .checked_mul(1_000)
        .and_then(|whole| whole.checked_add(nanos / NANOS_PER_MILLI))
        .and_then(|whole| whole.checked_add(i64::from(nanos % NANOS_PER_MILLI != 0)))
        .ok_or_else(invalid)?;
    if millis == 0 {
        return Err(invalid());
    }
    u64::try_from(millis).map_err(|_| invalid())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn duration(seconds: i64, nanos: i32) -> prost_types::Duration {
        prost_types::Duration { seconds, nanos }
    }

    #[test]
    fn whole_milliseconds_pass_through() {
        assert_eq!(ttl_millis(duration(2, 0)).unwrap(), 2_000);
        assert_eq!(ttl_millis(duration(0, 250_000_000)).unwrap(), 250);
        assert_eq!(ttl_millis(duration(1, 500_000_000)).unwrap(), 1_500);
    }

    #[test]
    fn a_fraction_of_a_millisecond_rounds_up() {
        assert_eq!(ttl_millis(duration(0, 1)).unwrap(), 1);
        assert_eq!(ttl_millis(duration(0, 1_500_000)).unwrap(), 2);
        assert_eq!(ttl_millis(duration(3, 999_999_999)).unwrap(), 4_000);
    }

    #[test]
    fn non_positive_and_malformed_durations_are_rejected() {
        for ttl in [
            duration(0, 0),
            duration(-1, 0),
            duration(0, -1),
            duration(1, -1),
            duration(0, 1_000_000_000),
            duration(i64::MAX, 0),
        ] {
            let status = ttl_millis(ttl).unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{ttl:?}");
        }
    }
}
