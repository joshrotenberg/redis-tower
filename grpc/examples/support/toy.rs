//! A toy gRPC service written by hand: no `.proto`, no build script.
//!
//! `toy.v1.Echo/Say` returns its text, optionally after a delay. It stands in
//! for "the services your server already has". What it takes to be mountable
//! beside `redis_tower_grpc::routes`:
//!
//! - a `tower::Service<http::Request<B>>` whose error is `Infallible`,
//! - a [`NamedService`] name, which becomes the route prefix,
//! - a codec. The messages derive `prost::Message` directly.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use http::uri::PathAndQuery;
use tonic::body::Body;
use tonic::client::GrpcService;
use tonic::server::NamedService;
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;
use tower::{BoxError, Service, service_fn};

const SAY: &str = "/toy.v1.Echo/Say";

/// What to say, and how long to think about it first.
#[derive(Clone, PartialEq, prost::Message)]
pub struct SayRequest {
    #[prost(string, tag = "1")]
    pub text: String,
    #[prost(uint32, tag = "2")]
    pub delay_ms: u32,
}

/// The text back.
#[derive(Clone, PartialEq, prost::Message)]
pub struct SayReply {
    #[prost(string, tag = "1")]
    pub text: String,
}

/// The server half. Clones share the in-flight gauge.
#[derive(Clone, Default)]
pub struct EchoServer {
    gauge: Arc<Gauge>,
}

#[derive(Default)]
struct Gauge {
    in_flight: AtomicU64,
    peak: AtomicU64,
}

/// One running call. A layer above may drop the handler's future at any
/// await point (a timeout does), so the count goes down in `Drop`.
struct Running(Arc<Gauge>);

impl Running {
    fn enter(gauge: Arc<Gauge>) -> Self {
        let now = gauge.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        gauge.peak.fetch_max(now, Ordering::SeqCst);
        Self(gauge)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

impl EchoServer {
    /// The most `Say` calls that were running at once since the last call
    /// to this method.
    pub fn take_peak_in_flight(&self) -> u64 {
        self.gauge.peak.swap(0, Ordering::SeqCst)
    }
}

impl NamedService for EchoServer {
    const NAME: &'static str = "toy.v1.Echo";
}

impl<B> Service<http::Request<B>> for EchoServer
where
    B: http_body::Body + Send + 'static,
    B::Error: Into<BoxError> + Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        if request.uri().path() != SAY {
            return Box::pin(async { Ok(Status::unimplemented("").into_http()) });
        }
        let gauge = self.gauge.clone();
        Box::pin(async move {
            // The handler for one method is itself a tower service, from the
            // decoded request to the reply or a status.
            let say = service_fn(move |request: Request<SayRequest>| {
                let gauge = gauge.clone();
                async move {
                    let SayRequest { text, delay_ms } = request.into_inner();
                    let _running = Running::enter(gauge);
                    tokio::time::sleep(Duration::from_millis(delay_ms.into())).await;
                    Ok::<_, Status>(Response::new(SayReply { text }))
                }
            });
            let mut grpc = tonic::server::Grpc::new(ProstCodec::default());
            Ok(grpc.unary(say, request).await)
        })
    }
}

/// The client half, over anything a generated tonic client accepts.
#[derive(Clone)]
pub struct EchoClient<T> {
    inner: tonic::client::Grpc<T>,
}

impl<T> EchoClient<T>
where
    T: GrpcService<Body>,
    T::ResponseBody: http_body::Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as http_body::Body>::Error: Into<BoxError> + Send,
{
    /// Wrap a channel, or a tower service called in-process.
    pub fn new(inner: T) -> Self {
        Self {
            inner: tonic::client::Grpc::new(inner),
        }
    }

    /// Say `text` after `delay`.
    pub async fn say(&mut self, text: &str, delay: Duration) -> Result<String, Status> {
        self.inner.ready().await.map_err(|error| {
            let error: BoxError = error.into();
            Status::unknown(format!("service was not ready: {error}"))
        })?;
        let request = Request::new(SayRequest {
            text: text.to_owned(),
            delay_ms: u32::try_from(delay.as_millis()).unwrap_or(u32::MAX),
        });
        let reply: Response<SayReply> = self
            .inner
            .unary(
                request,
                PathAndQuery::from_static(SAY),
                ProstCodec::default(),
            )
            .await?;
        Ok(reply.into_inner().text)
    }
}
