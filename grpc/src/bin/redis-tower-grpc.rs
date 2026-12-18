//! Sidecar: the `redistower.v1` services in a tonic server of their own.
//!
//! ```sh
//! REDIS_URL=redis://127.0.0.1:6379 GRPC_LISTEN=127.0.0.1:50051 \
//!     cargo run --bin redis-tower-grpc
//! ```
//!
//! Set `RESP_LISTEN` as well (for example `127.0.0.1:6380`) and a stock Redis
//! client can connect there. Its commands go through the same services.

use std::net::SocketAddr;

use redis_tower_grpc::{Backend, resp, routes};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    let listen: SocketAddr = std::env::var("GRPC_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:50051".to_owned())
        .parse()?;

    let backend = Backend::connect(&redis_url).await?;
    let services = routes(backend);
    // The Redis URL can carry credentials, so it is not printed.
    eprintln!("redis-tower-grpc listening on {listen}");

    if let Ok(resp_listen) = std::env::var("RESP_LISTEN") {
        let listener = TcpListener::bind(&resp_listen).await?;
        eprintln!("RESP listening on {}", listener.local_addr()?);
        // The same services, called in-process: no HTTP/2 hop for RESP.
        let services = services.clone();
        tokio::spawn(async move {
            if let Err(error) = resp::serve(listener, services).await {
                eprintln!("RESP listener stopped: {error}");
            }
        });
    }

    tonic::transport::Server::builder()
        .add_routes(services)
        .serve_with_shutdown(listen, async {
            tokio::signal::ctrl_c().await.ok();
        })
        .await?;
    Ok(())
}
