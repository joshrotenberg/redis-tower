//! What `routes` exposes.

mod common;

use redis_tower_grpc::pb::ExecRequest;
use redis_tower_grpc::pb::transactions_client::TransactionsClient;
use tonic::Code;

/// A service defined in the protos but not yet implemented is not registered,
/// so the server answers for it with `UNIMPLEMENTED`.
///
/// `Transactions` is milestone M3. When it lands, point this at whichever
/// service is still unimplemented, or delete the test once none is.
#[tokio::test]
async fn a_service_without_an_implementation_is_unimplemented() {
    let mut client = TransactionsClient::new(common::channel().await);

    let status = client
        .exec(ExecRequest { commands: vec![] })
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::Unimplemented);
}
