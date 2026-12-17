//! What `routes` exposes.

mod common;

use bytes::Bytes;
use redis_tower_grpc::pb::HgetallRequest;
use redis_tower_grpc::pb::hashes_client::HashesClient;
use tonic::Code;

/// A service defined in the protos but not yet implemented is not registered,
/// so the server answers for it with `UNIMPLEMENTED`.
#[tokio::test]
async fn a_service_without_an_implementation_is_unimplemented() {
    let mut client = HashesClient::new(common::channel().await);

    let status = client
        .hgetall(HgetallRequest {
            key: Bytes::from_static(b"grpc:routes:any"),
        })
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::Unimplemented);
}
