//! Per-call context read from request metadata.

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;
use tonic::{Code, Request, Status};

use crate::error::adapter_status;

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
                    .ok_or_else(|| {
                        adapter_status(
                            Code::InvalidArgument,
                            "INVALID_TIMEOUT",
                            "malformed grpc-timeout header",
                        )
                    })?;
                Some(Instant::now() + timeout)
            }
        };
        Ok(Self { deadline })
    }

    /// When the caller stops waiting, if it said.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Run `work` until it finishes or the call's deadline passes.
    ///
    /// For work that is more than one command, where [`Backend::run`] does
    /// not apply: opening a dedicated connection, a transaction, the setup of
    /// a stream. A missed deadline is `DEADLINE_EXCEEDED` with the reason
    /// `COMMAND_TIMEOUT`, the same as a single command gives. `work` is
    /// dropped at that point, so it must be safe to abandon between awaits.
    ///
    /// [`Backend::run`]: crate::Backend::run
    pub async fn within<T>(
        &self,
        work: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        match self.deadline {
            None => work.await,
            Some(deadline) => match tokio::time::timeout_at(deadline, work).await {
                Ok(result) => result,
                Err(_) => Err(adapter_status(
                    Code::DeadlineExceeded,
                    "COMMAND_TIMEOUT",
                    "the call's deadline passed before the work finished",
                )),
            },
        }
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
    use tonic_types::StatusExt;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn within_passes_the_result_through_without_a_deadline() {
        let call = Call::default();
        assert_eq!(call.within(async { Ok(7) }).await.unwrap(), 7);
        let failed = call
            .within(async { Err::<(), _>(Status::not_found("gone")) })
            .await
            .unwrap_err();
        assert_eq!(failed.code(), Code::NotFound);
    }

    #[tokio::test(start_paused = true)]
    async fn within_ends_work_that_outlives_the_deadline() {
        let call = Call {
            deadline: Some(Instant::now() + Duration::from_millis(50)),
        };
        let status = call
            .within(async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                Ok(())
            })
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded);
        let info = status.get_details_error_info().expect("an ErrorInfo");
        assert_eq!(info.domain, crate::DOMAIN_ADAPTER);
        assert_eq!(info.reason, "COMMAND_TIMEOUT");
    }

    #[tokio::test(start_paused = true)]
    async fn within_lets_work_finish_before_the_deadline() {
        let call = Call {
            deadline: Some(Instant::now() + Duration::from_secs(60)),
        };
        let value = call
            .within(async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok("done")
            })
            .await
            .unwrap();
        assert_eq!(value, "done");
    }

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
