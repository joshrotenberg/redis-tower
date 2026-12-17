//! What `routes` exposes.

mod common;

use redis_tower_grpc::pb::{GetRequest, GetResponse};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::{Code, Request};
use tonic_prost::ProstCodec;

/// A service the router does not hold answers `UNIMPLEMENTED`.
///
/// That is also what a caller sees for a service defined in the protos but
/// not registered by its track's `register` function. Every service of the
/// slice is implemented now, so the test asks for one that does not exist.
#[tokio::test]
async fn a_service_without_an_implementation_is_unimplemented() {
    let mut client = tonic::client::Grpc::new(common::channel().await);
    client.ready().await.unwrap();

    let codec: ProstCodec<GetRequest, GetResponse> = ProstCodec::default();
    let status = client
        .unary(
            Request::new(GetRequest::default()),
            PathAndQuery::from_static("/redistower.v1.NotAService/Call"),
            codec,
        )
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::Unimplemented);
}
