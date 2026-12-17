//! Three ways to put HTTP/2 between a gRPC client and a tower service.
//!
//! Each function serves `service` with a stock `tonic::transport::Server` and
//! returns a connected [`Channel`]. The fourth way, no HTTP/2 at all, needs no
//! code: a generated client accepts the service itself in place of a channel.
//!
//! Shared by `examples/stack.rs` and `benches/transports.rs`.

use std::convert::Infallible;
use std::io;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use futures::StreamExt;
use http::{Request, Response, Uri};
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{TcpListenerStream, UnboundedReceiverStream, UnixListenerStream};
use tonic::body::Body;
use tonic::transport::{Channel, Endpoint, Server};
use tower::{BoxError, Service, service_fn};

/// A running server and a channel connected to it.
///
/// Dropping it stops the server and, for a Unix socket, removes the file.
pub struct Served {
    /// A client connection to the server.
    pub channel: Channel,
    task: JoinHandle<()>,
    socket: Option<PathBuf>,
}

impl Drop for Served {
    fn drop(&mut self) {
        self.task.abort();
        if let Some(path) = &self.socket {
            std::fs::remove_file(path).ok();
        }
    }
}

/// Serve over TCP on a free loopback port.
pub async fn tcp<S, B>(service: S) -> Result<Served, BoxError>
where
    S: Service<Request<Body>, Response = Response<B>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Into<BoxError> + Send + 'static,
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        // `serve_with_incoming` ignores the builder's `tcp_nodelay`, so it
        // is set here: without it Nagle's algorithm delays small replies.
        let incoming = TcpListenerStream::new(listener).map(|stream| {
            stream.and_then(|stream| {
                stream.set_nodelay(true)?;
                Ok(stream)
            })
        });
        let served = Server::builder().serve_with_incoming(service, incoming);
        if let Err(error) = served.await {
            eprintln!("TCP server stopped: {error}");
        }
    });
    let channel = Endpoint::try_from(format!("http://{addr}"))?
        .tcp_nodelay(true)
        .connect()
        .await?;
    Ok(Served {
        channel,
        task,
        socket: None,
    })
}

/// Serve over a Unix-domain socket at `path`, replacing a stale socket file.
pub async fn unix<S, B>(service: S, path: &Path) -> Result<Served, BoxError>
where
    S: Service<Request<Body>, Response = Response<B>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Into<BoxError> + Send + 'static,
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    std::fs::remove_file(path).ok();
    let listener = UnixListener::bind(path)?;
    let task = tokio::spawn(async move {
        let served =
            Server::builder().serve_with_incoming(service, UnixListenerStream::new(listener));
        if let Err(error) = served.await {
            eprintln!("Unix socket server stopped: {error}");
        }
    });
    // The URI is required and ignored: the connector decides where to go.
    let connect_to = path.to_owned();
    let channel = Endpoint::from_static("http://unix.invalid")
        .connect_with_connector(service_fn(move |_: Uri| {
            let path = connect_to.clone();
            async move { Ok::<_, io::Error>(TokioIo::new(UnixStream::connect(path).await?)) }
        }))
        .await?;
    Ok(Served {
        channel,
        task,
        socket: Some(path.to_owned()),
    })
}

/// Serve HTTP/2 over `tokio::io::duplex` pipes: no socket, no file descriptor.
///
/// Every connection the channel opens makes a new pipe with `buffer` bytes of
/// capacity each way and hands the far end to the server.
pub async fn duplex<S, B>(service: S, buffer: usize) -> Result<Served, BoxError>
where
    S: Service<Request<Body>, Response = Response<B>> + Clone + Send + 'static,
    S::Future: Send,
    S::Error: Into<BoxError> + Send + 'static,
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let (accept, accepted) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        let incoming = UnboundedReceiverStream::new(accepted).map(Ok::<_, Infallible>);
        let served = Server::builder().serve_with_incoming(service, incoming);
        if let Err(error) = served.await {
            eprintln!("in-process server stopped: {error}");
        }
    });
    let channel = Endpoint::from_static("http://in-process.invalid")
        .connect_with_connector(service_fn(move |_: Uri| {
            let (client, server) = tokio::io::duplex(buffer);
            let handed_over = accept
                .send(server)
                .map_err(|_| io::Error::other("the in-process server has stopped"));
            async move { handed_over.map(|()| TokioIo::new(client)) }
        }))
        .await?;
    Ok(Served {
        channel,
        task,
        socket: None,
    })
}
