//! A small custom tower layer: count what passes, per gRPC method.
//!
//! It knows nothing about Redis or about the toy service. The gRPC method is
//! the request path, so one layer in front of both sees both.
//!
//! A tower `Service` call ends when the response *headers* are ready. To see
//! anything after that (the messages of a stream, how the call ended) the
//! layer has to wrap the response body, which is what [`CountedBody`] does.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

use futures::future::BoxFuture;
use http::{HeaderMap, Request, Response};
use http_body::{Body, Frame, SizeHint};
use tower::{Layer, Service};

/// What the layer saw for one gRPC method.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MethodCount {
    /// Requests that entered the layer.
    pub calls: u64,
    /// Calls whose inner service returned a response (headers).
    pub responses: u64,
    /// Calls whose inner service returned an error in place of a response.
    pub errors: u64,
    /// DATA frames that passed through response bodies. One gRPC message is
    /// normally one frame.
    pub frames: u64,
    /// Calls that reported `grpc-status: 0`.
    pub ok: u64,
    /// Calls that reported any other `grpc-status`.
    pub failed: u64,
    /// Of `ok + failed`, how many carried the status in the response headers
    /// ("trailers-only") and not in trailers.
    pub status_in_headers: u64,
    /// Bodies dropped before they ended: the caller went away.
    pub abandoned: u64,
}

/// A shared table of [`MethodCount`] keyed by request path.
#[derive(Clone, Default)]
pub struct Counts(Arc<Mutex<BTreeMap<String, MethodCount>>>);

impl Counts {
    /// A copy of the table as it stands.
    pub fn snapshot(&self) -> BTreeMap<String, MethodCount> {
        self.0.lock().expect("counts lock").clone()
    }

    /// Empty the table and return what it held.
    pub fn take(&self) -> BTreeMap<String, MethodCount> {
        std::mem::take(&mut *self.0.lock().expect("counts lock"))
    }

    fn update(&self, method: &str, change: impl FnOnce(&mut MethodCount)) {
        let mut table = self.0.lock().expect("counts lock");
        change(table.entry(method.to_owned()).or_default());
    }
}

/// The layer. Clones share one [`Counts`].
#[derive(Clone, Default)]
pub struct CountLayer {
    counts: Counts,
}

impl CountLayer {
    /// A layer that records into `counts`.
    pub fn new(counts: Counts) -> Self {
        Self { counts }
    }
}

impl<S> Layer<S> for CountLayer {
    type Service = CountService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CountService {
            inner,
            counts: self.counts.clone(),
        }
    }
}

/// The service [`CountLayer`] produces.
#[derive(Clone)]
pub struct CountService<S> {
    inner: S,
    counts: Counts,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for CountService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>>,
    S::Future: Send + 'static,
{
    type Response = Response<CountedBody<ResBody>>;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<Self::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<ReqBody>) -> Self::Future {
        let method: Arc<str> = request.uri().path().into();
        let counts = self.counts.clone();
        counts.update(&method, |count| count.calls += 1);
        let response = self.inner.call(request);
        Box::pin(async move {
            let response = match response.await {
                Ok(response) => response,
                Err(error) => {
                    counts.update(&method, |count| count.errors += 1);
                    return Err(error);
                }
            };
            counts.update(&method, |count| count.responses += 1);
            // A call that fails before its first message has no body and
            // reports its status in the headers.
            let reported = record_status(&counts, &method, response.headers(), true);
            Ok(response.map(|inner| CountedBody {
                inner,
                method,
                counts,
                reported,
            }))
        })
    }
}

/// Record `grpc-status` if `headers` carries one. Returns whether it did.
fn record_status(counts: &Counts, method: &str, headers: &HeaderMap, in_headers: bool) -> bool {
    let Some(status) = headers.get("grpc-status") else {
        return false;
    };
    counts.update(method, |count| {
        if status.as_bytes() == b"0" {
            count.ok += 1;
        } else {
            count.failed += 1;
        }
        if in_headers {
            count.status_in_headers += 1;
        }
    });
    true
}

pin_project_lite::pin_project! {
    /// A response body that reports its frames and its ending to [`Counts`].
    pub struct CountedBody<B> {
        #[pin]
        inner: B,
        method: Arc<str>,
        counts: Counts,
        reported: bool,
    }

    impl<B> PinnedDrop for CountedBody<B> {
        fn drop(this: Pin<&mut Self>) {
            if !this.reported {
                this.counts.update(&this.method, |count| count.abandoned += 1);
            }
        }
    }
}

impl<B: Body> Body for CountedBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<B::Data>, B::Error>>> {
        let this = self.project();
        let frame = ready!(this.inner.poll_frame(cx));
        if let Some(Ok(frame)) = &frame {
            if frame.is_data() {
                this.counts.update(this.method, |count| count.frames += 1);
            } else if let Some(trailers) = frame.trailers_ref()
                && !*this.reported
            {
                *this.reported = record_status(this.counts, this.method, trailers, false);
            }
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
