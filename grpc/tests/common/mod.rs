//! Shared fixture: one real `redis-server` and one in-process gRPC server per
//! test binary.
//!
//! Set `REDIS_URL` (for example `redis://127.0.0.1:6379`) to use an existing
//! server instead of starting one on port 6520.

#![allow(dead_code)]

use std::net::SocketAddr;

use redis_server_wrapper::{RedisServer, RedisServerHandle};
use redis_tower::MultiplexedClient;
use redis_tower_grpc::{Backend, routes};
use tokio::net::TcpListener;
use tokio::sync::OnceCell;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};

/// Where the fixture's servers are listening.
pub struct Fixture {
    /// `redis://host:port` of the Redis server behind the gRPC services.
    pub redis_url: String,
    /// Address of the gRPC server.
    pub grpc_addr: SocketAddr,
    _redis: Option<RedisServerHandle>,
}

static FIXTURE: OnceCell<Fixture> = OnceCell::const_new();

/// Start the servers on first use and return where they are.
pub async fn fixture() -> &'static Fixture {
    FIXTURE
        .get_or_init(|| async {
            let (redis_url, redis) = match std::env::var("REDIS_URL") {
                Ok(url) => (url, None),
                Err(_) => {
                    let handle = RedisServer::new()
                        .port(6520)
                        .start()
                        .await
                        .expect("failed to start redis-server");
                    (format!("redis://{}", handle.addr()), Some(handle))
                }
            };

            // Each `#[tokio::test]` has its own runtime, which ends with the
            // test. The gRPC server gets a runtime of its own on a separate
            // thread so it outlives whichever test started it.
            let (ready, listening) = tokio::sync::oneshot::channel();
            let backend_url = redis_url.clone();
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .expect("failed to build the gRPC server runtime");
                runtime.block_on(async move {
                    let backend = Backend::connect(&backend_url)
                        .await
                        .expect("failed to connect the gRPC backend to Redis");
                    let listener = TcpListener::bind("127.0.0.1:0")
                        .await
                        .expect("failed to bind the gRPC listener");
                    ready
                        .send(listener.local_addr().expect("listener has an address"))
                        .ok();
                    Server::builder()
                        .add_routes(routes(backend))
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                        .expect("gRPC server failed");
                });
            });
            let grpc_addr = listening.await.expect("gRPC server did not start");

            Fixture {
                redis_url,
                grpc_addr,
                _redis: redis,
            }
        })
        .await
}

/// A gRPC channel to the fixture's server.
pub async fn channel() -> Channel {
    let fixture = fixture().await;
    Channel::from_shared(format!("http://{}", fixture.grpc_addr))
        .expect("valid gRPC endpoint")
        .connect()
        .await
        .expect("failed to connect to the gRPC server")
}

/// A redis-tower client connected straight to Redis, for seeding and checking
/// state without going through the code under test.
pub async fn redis() -> MultiplexedClient {
    let fixture = fixture().await;
    MultiplexedClient::connect_url(&fixture.redis_url)
        .await
        .expect("failed to connect to Redis")
}
