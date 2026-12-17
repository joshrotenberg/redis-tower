//! `RedisError` to gRPC status.
//!
//! Every status carries a `google.rpc.ErrorInfo` detail, so a caller in any
//! language can branch on a stable `reason` instead of parsing message text:
//!
//! | `domain` | `reason` |
//! |---|---|
//! | [`DOMAIN_REDIS`] | The leading word of the server's error, such as `WRONGTYPE` |
//! | [`DOMAIN_ADAPTER`] | A condition raised on this side of the server, such as `COMMAND_TIMEOUT` |

use std::collections::HashMap;

use redis_tower::RedisError;
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

/// `ErrorInfo.domain` when the Redis server returned the error.
pub const DOMAIN_REDIS: &str = "redis";

/// `ErrorInfo.domain` when the error was raised between the caller and Redis.
pub const DOMAIN_ADAPTER: &str = "redis-tower";

/// Convert a redis-tower error into a gRPC status with an `ErrorInfo` detail.
pub fn to_status(error: RedisError) -> Status {
    let (code, domain, reason, message) = match &error {
        RedisError::Redis(message) => {
            // An empty error line has no first word; `ERR` is what Redis
            // itself uses for an unclassified error.
            let prefix = error.server_error_prefix().unwrap_or("ERR");
            (
                code_for_prefix(prefix),
                DOMAIN_REDIS,
                prefix.to_owned(),
                message.clone(),
            )
        }
        other => {
            let (code, reason) = classify_adapter_error(other);
            (code, DOMAIN_ADAPTER, reason.to_owned(), other.to_string())
        }
    };
    let details = ErrorDetails::with_error_info(reason, domain, HashMap::new());
    Status::with_error_details(code, message, details)
}

/// A status for a condition raised on this side of Redis.
///
/// It has the same `ErrorInfo` shape as [`to_status`] gives a redis-tower
/// error, with [`DOMAIN_ADAPTER`] as the domain, so a caller branches on
/// `reason` the same way for both. Reasons are `UPPER_SNAKE_CASE`; the ones
/// in use are listed in `PLAN.md`.
pub fn adapter_status(code: Code, reason: &str, message: impl Into<String>) -> Status {
    let details = ErrorDetails::with_error_info(reason, DOMAIN_ADAPTER, HashMap::new());
    Status::with_error_details(code, message, details)
}

/// The status code for a server error, chosen by its leading word.
///
/// `ERR` is Redis's catch-all: syntax errors, wrong arity and bad integers all
/// arrive under it with nothing but prose to tell them apart. Those map to
/// `UNKNOWN` instead of a code guessed from the text.
fn code_for_prefix(prefix: &str) -> Code {
    match prefix {
        // `EXECABORT` is here and not under `ABORTED`: Redis refused a
        // command while queueing it, which reading again will not fix.
        // `ABORTED` is kept for a condition the caller can retry past.
        "WRONGTYPE" | "MISCONF" | "NOREPLICAS" | "NOTBUSY" | "UNKILLABLE" | "EXECABORT" => {
            Code::FailedPrecondition
        }
        "NOAUTH" | "WRONGPASS" => Code::Unauthenticated,
        "NOPERM" => Code::PermissionDenied,
        "NOSCRIPT" | "NOGROUP" => Code::NotFound,
        "BUSYGROUP" => Code::AlreadyExists,
        "OOM" => Code::ResourceExhausted,
        "CROSSSLOT" => Code::InvalidArgument,
        // Conditions that clear on their own or after a topology refresh.
        "BUSY" | "LOADING" | "TRYAGAIN" | "CLUSTERDOWN" | "MASTERDOWN" | "READONLY" | "MOVED"
        | "ASK" => Code::Unavailable,
        _ => Code::Unknown,
    }
}

/// The status code and reason for an error that did not come from the server.
fn classify_adapter_error(error: &RedisError) -> (Code, &'static str) {
    match error {
        RedisError::CommandTimeout => (Code::DeadlineExceeded, "COMMAND_TIMEOUT"),
        RedisError::ConnectTimeout => (Code::Unavailable, "CONNECT_TIMEOUT"),
        RedisError::Connection { .. } => (Code::Unavailable, "CONNECTION_FAILED"),
        RedisError::ConnectionClosed => (Code::Unavailable, "CONNECTION_CLOSED"),
        RedisError::ReconnectFailed { .. } => (Code::Unavailable, "RECONNECT_FAILED"),
        RedisError::CircuitOpen => (Code::Unavailable, "CIRCUIT_OPEN"),
        RedisError::QueueFull => (Code::ResourceExhausted, "QUEUE_FULL"),
        RedisError::PoolAcquisitionTimeout { .. } => {
            (Code::ResourceExhausted, "POOL_ACQUISITION_TIMEOUT")
        }
        RedisError::TransactionAborted => (Code::Aborted, "TRANSACTION_ABORTED"),
        RedisError::Protocol(_) => (Code::Internal, "PROTOCOL_ERROR"),
        RedisError::UnexpectedResponse { .. } => (Code::Internal, "UNEXPECTED_RESPONSE"),
        RedisError::TypeMismatch { .. } => (Code::Internal, "TYPE_MISMATCH"),
        RedisError::IndexOutOfBounds { .. } => (Code::Internal, "INDEX_OUT_OF_BOUNDS"),
        RedisError::InvalidUrl(_) => (Code::Internal, "INVALID_URL"),
        RedisError::ConnectionInUse => (Code::Internal, "CONNECTION_IN_USE"),
        // `Redis` is handled by the caller; this also covers variants added
        // to redis-tower after this table was written.
        _ => (Code::Unknown, "UNCLASSIFIED"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error_info(status: &Status) -> tonic_types::ErrorInfo {
        status
            .get_details_error_info()
            .expect("status carries an ErrorInfo detail")
    }

    #[test]
    fn adapter_status_uses_the_adapter_domain() {
        let status = adapter_status(Code::ResourceExhausted, "SLOW_SUBSCRIBER", "too slow");
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), "too slow");
        let info = error_info(&status);
        assert_eq!(info.domain, DOMAIN_ADAPTER);
        assert_eq!(info.reason, "SLOW_SUBSCRIBER");
    }

    #[test]
    fn server_error_keeps_its_prefix_and_text() {
        let status = to_status(RedisError::Redis(
            "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
        ));
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(
            status.message(),
            "WRONGTYPE Operation against a key holding the wrong kind of value"
        );
        let info = error_info(&status);
        assert_eq!(info.domain, DOMAIN_REDIS);
        assert_eq!(info.reason, "WRONGTYPE");
    }

    #[test]
    fn a_discarded_transaction_is_not_aborted() {
        let status = to_status(RedisError::Redis(
            "EXECABORT Transaction discarded because of previous errors.".into(),
        ));
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(error_info(&status).reason, "EXECABORT");
    }

    #[test]
    fn unclassified_server_error_is_unknown() {
        let status = to_status(RedisError::Redis("ERR syntax error".into()));
        assert_eq!(status.code(), Code::Unknown);
        assert_eq!(error_info(&status).reason, "ERR");
    }

    #[test]
    fn empty_server_error_falls_back_to_err() {
        let status = to_status(RedisError::Redis(String::new()));
        assert_eq!(status.code(), Code::Unknown);
        assert_eq!(error_info(&status).reason, "ERR");
    }

    #[test]
    fn retryable_server_conditions_are_unavailable() {
        for line in [
            "LOADING Redis is loading",
            "BUSY script running",
            "TRYAGAIN x",
        ] {
            let status = to_status(RedisError::Redis(line.into()));
            assert_eq!(status.code(), Code::Unavailable, "{line}");
        }
    }

    #[test]
    fn adapter_errors_use_the_adapter_domain() {
        let status = to_status(RedisError::CommandTimeout);
        assert_eq!(status.code(), Code::DeadlineExceeded);
        let info = error_info(&status);
        assert_eq!(info.domain, DOMAIN_ADAPTER);
        assert_eq!(info.reason, "COMMAND_TIMEOUT");

        let status = to_status(RedisError::QueueFull);
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(error_info(&status).reason, "QUEUE_FULL");
    }
}
