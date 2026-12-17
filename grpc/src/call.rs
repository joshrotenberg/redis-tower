//! Per-call context read from request metadata.

use std::time::Duration;

use tokio::time::Instant;
use tonic::{Request, Status};

/// What a handler needs from the request besides its message.
///
/// Build it before calling `Request::into_inner`, which discards the metadata.
#[derive(Clone, Copy, Debug, Default)]
pub struct Call {
    deadline: Option<Instant>,
}

impl Call {
    /// Read the call context from `request`.
    ///
    /// Fails with `INVALID_ARGUMENT` when `grpc-timeout` is present but
    /// malformed.
    pub fn of<T>(request: &Request<T>) -> Result<Self, Status> {
        let deadline = match request.metadata().get("grpc-timeout") {
            None => None,
            Some(value) => {
                let timeout = value
                    .to_str()
                    .ok()
                    .and_then(parse_grpc_timeout)
                    .ok_or_else(|| Status::invalid_argument("malformed grpc-timeout header"))?;
                Some(Instant::now() + timeout)
            }
        };
        Ok(Self { deadline })
    }

    /// When the caller stops waiting, if it said.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
}

/// Parse a `grpc-timeout` value: one to eight ASCII digits and a unit.
///
/// The units are `H`, `M`, `S`, `m` (milli), `u` (micro) and `n` (nano), per
/// the gRPC over HTTP/2 specification.
fn parse_grpc_timeout(value: &str) -> Option<Duration> {
    let (digits, unit) = value.split_at_checked(value.len().checked_sub(1)?)?;
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let amount: u64 = digits.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(amount * 3600),
        "M" => Duration::from_secs(amount * 60),
        "S" => Duration::from_secs(amount),
        "m" => Duration::from_millis(amount),
        "u" => Duration::from_micros(amount),
        "n" => Duration::from_nanos(amount),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_every_unit() {
        assert_eq!(parse_grpc_timeout("2H"), Some(Duration::from_secs(7200)));
        assert_eq!(parse_grpc_timeout("3M"), Some(Duration::from_secs(180)));
        assert_eq!(parse_grpc_timeout("4S"), Some(Duration::from_secs(4)));
        assert_eq!(parse_grpc_timeout("50m"), Some(Duration::from_millis(50)));
        assert_eq!(parse_grpc_timeout("6u"), Some(Duration::from_micros(6)));
        assert_eq!(parse_grpc_timeout("7n"), Some(Duration::from_nanos(7)));
    }

    #[test]
    fn rejects_malformed_values() {
        for value in ["", "S", "5", "5x", "-5S", "5.0S", "123456789S", "5 S", "५S"] {
            assert_eq!(parse_grpc_timeout(value), None, "{value:?}");
        }
    }

    #[test]
    fn call_without_a_timeout_has_no_deadline() {
        let call = Call::of(&Request::new(())).unwrap();
        assert!(call.deadline().is_none());
    }

    #[test]
    fn call_reads_the_deadline_from_metadata() {
        let mut request = Request::new(());
        request
            .metadata_mut()
            .insert("grpc-timeout", "250m".parse().unwrap());
        let before = Instant::now();
        let deadline = Call::of(&request).unwrap().deadline().unwrap();
        let after = Instant::now();
        assert!(deadline >= before + Duration::from_millis(250));
        assert!(deadline <= after + Duration::from_millis(250));
    }

    #[test]
    fn call_rejects_a_malformed_timeout() {
        let mut request = Request::new(());
        request
            .metadata_mut()
            .insert("grpc-timeout", "soon".parse().unwrap());
        let status = Call::of(&request).unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }
}
