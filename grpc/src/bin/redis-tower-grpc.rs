//! Sidecar: the `redistower.v1` services in a tonic server of their own.
//!
//! ```sh
//! REDIS_URL=redis://127.0.0.1:6379 GRPC_LISTEN=127.0.0.1:50051 \
//!     cargo run --bin redis-tower-grpc
//! ```

use std::net::SocketAddr;

use redis_tower_grpc::{Backend, routes};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    let listen: SocketAddr = std::env::var("GRPC_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:50051".to_owned())
        .parse()?;

    let backend = Backend::connect(&redis_url).await?;
    // The Redis URL can carry credentials, so it is not printed.
    eprintln!("redis-tower-grpc listening on {listen}");

    tonic::transport::Server::builder()
        .add_routes(routes(backend))
        .serve_with_shutdown(listen, async {
            tokio::signal::ctrl_c().await.ok();
        })
        .await?;
    Ok(())
}
