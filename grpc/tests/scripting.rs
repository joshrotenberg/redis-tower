//! `redistower.v1.Scripting` against a real Redis server.

mod common;

use bytes::Bytes;
use redis_tower::commands::Del;
use redis_tower_grpc::DOMAIN_REDIS;
use redis_tower_grpc::pb::scripting_client::ScriptingClient;
use redis_tower_grpc::pb::value::Kind;
use redis_tower_grpc::pb::{ErrorValue, EvalRequest, Null, Value, ValueList, ValueMap};
use tonic::Code;
use tonic_types::StatusExt;

async fn eval(
    script: &str,
    keys: &[&'static [u8]],
    args: &[&'static [u8]],
) -> Result<Kind, tonic::Status> {
    let mut client = ScriptingClient::new(common::channel().await);
    let request = EvalRequest {
        script: script.to_owned(),
        keys: keys.iter().map(|key| Bytes::from_static(key)).collect(),
        args: args.iter().map(|arg| Bytes::from_static(arg)).collect(),
    };
    let result = client.eval(request).await?.into_inner().result;
    Ok(result
        .expect("EvalResponse carries a result")
        .kind
        .expect("the result has a kind"))
}

fn kinds(values: Vec<Value>) -> Vec<Kind> {
    values
        .into_iter()
        .map(|value| value.kind.expect("every element has a kind"))
        .collect()
}

fn data(bytes: &'static [u8]) -> Kind {
    Kind::Data(Bytes::from_static(bytes))
}

#[tokio::test]
async fn eval_passes_keys_and_args_as_separate_lists() {
    let kind = eval(
        "return {KEYS[1], KEYS[2], ARGV[1], #KEYS, #ARGV}",
        &[b"grpc:eval:k1", b"grpc:eval:\xff\x00k2"],
        &[b"only-arg"],
    )
    .await
    .unwrap();

    let Kind::Array(ValueList { values }) = kind else {
        panic!("expected an array, got {kind:?}");
    };
    assert_eq!(
        kinds(values),
        vec![
            data(b"grpc:eval:k1"),
            data(b"grpc:eval:\xff\x00k2"),
            data(b"only-arg"),
            Kind::Integer(2),
            Kind::Integer(1),
        ]
    );
}

#[tokio::test]
async fn eval_of_a_missing_key_is_null() {
    let redis = common::redis().await;
    redis.execute(Del::new("grpc:eval:missing")).await.unwrap();

    let kind = eval(
        "return redis.call('GET', KEYS[1])",
        &[b"grpc:eval:missing"],
        &[],
    )
    .await
    .unwrap();

    assert_eq!(kind, Kind::Null(Null {}));
}

/// A script that opts into RESP3 can return every richer type, and each
/// arrives as its own `Value` kind instead of a string to be re-parsed.
#[tokio::test]
async fn eval_returns_resp3_types_as_distinct_kinds() {
    let kind = eval(
        "redis.setresp(3)
         return {
             7,
             'text',
             {double = 2.5},
             true,
             false,
             {map = {field = 'value'}},
             {set = {member = true}},
             redis.status_reply('FINE'),
         }",
        &[],
        &[],
    )
    .await
    .unwrap();

    let Kind::Array(ValueList { values }) = kind else {
        panic!("expected an array, got {kind:?}");
    };
    let values = kinds(values);
    assert_eq!(values[0], Kind::Integer(7));
    assert_eq!(values[1], data(b"text"));
    assert_eq!(values[2], Kind::Double(2.5));
    assert_eq!(values[3], Kind::Boolean(true));
    assert_eq!(values[4], Kind::Boolean(false));
    let Kind::Map(ValueMap { entries }) = &values[5] else {
        panic!("expected a map, got {:?}", values[5]);
    };
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].key.as_ref().unwrap().kind, Some(data(b"field")));
    assert_eq!(
        entries[0].value.as_ref().unwrap().kind,
        Some(data(b"value"))
    );
    let Kind::Set(ValueList { values: members }) = &values[6] else {
        panic!("expected a set, got {:?}", values[6]);
    };
    assert_eq!(kinds(members.clone()), vec![data(b"member")]);
    assert_eq!(values[7], Kind::Status("FINE".into()));
}

/// An error a script returns as its whole reply fails the call, with the
/// script's own first word as the machine-readable reason.
#[tokio::test]
async fn eval_error_reply_is_a_status_with_the_scripts_prefix() {
    let status = eval(
        "return redis.error_reply('MYERR the script said no')",
        &[],
        &[],
    )
    .await
    .unwrap_err();

    assert_eq!(status.code(), Code::Unknown);
    assert_eq!(status.message(), "MYERR the script said no");
    let info = status
        .get_details_error_info()
        .expect("status carries an ErrorInfo detail");
    assert_eq!(info.domain, DOMAIN_REDIS);
    assert_eq!(info.reason, "MYERR");
}

/// An error nested inside a reply does not fail the call: the other elements
/// are still delivered, and the error is a value.
#[tokio::test]
async fn eval_error_inside_a_reply_is_an_error_value() {
    let kind = eval("return {1, redis.error_reply('MYERR inner'), 3}", &[], &[])
        .await
        .unwrap();

    let Kind::Array(ValueList { values }) = kind else {
        panic!("expected an array, got {kind:?}");
    };
    assert_eq!(
        kinds(values),
        vec![
            Kind::Integer(1),
            Kind::Error(ErrorValue {
                prefix: "MYERR".into(),
                message: "MYERR inner".into(),
            }),
            Kind::Integer(3),
        ]
    );
}
