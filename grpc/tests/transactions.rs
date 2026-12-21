//! `redistower.v1.Transactions` against a real Redis server.

mod common;

use bytes::Bytes;
use redis_tower::commands::{Del, Get, HSet, Set, ZAdd};
use redis_tower_grpc::DOMAIN_ADAPTER;
use redis_tower_grpc::pb::exec_command::Command as Kind;
use redis_tower_grpc::pb::exec_reply::Reply;
use redis_tower_grpc::pb::strings_client::StringsClient;
use redis_tower_grpc::pb::transactions_client::TransactionsClient;
use redis_tower_grpc::pb::value::Kind as ValueKind;
use redis_tower_grpc::pb::{
    EvalRequest, ExecCommand, ExecCondition, ExecRequest, GetRequest, GetResponse, HashField,
    HgetallRequest, MgetRequest, OptionalBytes, ScoredMember, SetRequest, SetResponse,
    ZrangeRequest, ZrangeWithScoresRequest,
};
use tonic::{Code, Status};
use tonic_types::StatusExt;

fn bytes(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

fn command(kind: Kind) -> ExecCommand {
    ExecCommand {
        command: Some(kind),
    }
}

fn get(key: &str) -> ExecCommand {
    command(Kind::Get(GetRequest { key: bytes(key) }))
}

fn set(key: &str, value: &str) -> ExecCommand {
    command(Kind::Set(SetRequest {
        key: bytes(key),
        value: bytes(value),
        ..Default::default()
    }))
}

/// "`Get(key)` still returns `value`", where `None` is an absent key.
fn unchanged(key: &str, value: Option<&str>) -> ExecCondition {
    ExecCondition {
        key: bytes(key),
        value: value.map(bytes),
    }
}

async fn exec(
    commands: Vec<ExecCommand>,
    conditions: Vec<ExecCondition>,
) -> Result<Vec<Reply>, Status> {
    let mut client = TransactionsClient::new(common::channel().await);
    let response = client
        .exec(ExecRequest {
            commands,
            conditions,
        })
        .await?
        .into_inner();
    Ok(response
        .replies
        .into_iter()
        .map(|reply| reply.reply.expect("every reply is set"))
        .collect())
}

/// The value of a string key, read directly from Redis.
async fn stored(key: &str) -> Option<Bytes> {
    common::redis()
        .await
        .execute(Get::new(key.to_owned()))
        .await
        .unwrap()
}

async fn delete(keys: &[&str]) {
    let redis = common::redis().await;
    for key in keys {
        redis.execute(Del::new((*key).to_owned())).await.unwrap();
    }
}

fn reason(status: &Status) -> String {
    let info = status.get_details_error_info().expect("an ErrorInfo");
    assert_eq!(info.domain, DOMAIN_ADAPTER);
    info.reason
}

#[tokio::test]
async fn a_batch_runs_in_order_and_each_reply_has_the_type_of_its_rpc() {
    const STRING: &str = "grpc:tx:typed:string";
    const HASH: &str = "grpc:tx:typed:hash";
    const ZSET: &str = "grpc:tx:typed:zset";
    delete(&[STRING, HASH, ZSET]).await;
    let redis = common::redis().await;
    redis.execute(HSet::new(HASH, "name", "Ada")).await.unwrap();
    redis
        .execute(ZAdd::new(ZSET).member(1.5, "low").member(2.5, "high"))
        .await
        .unwrap();

    let replies = exec(
        vec![
            get(STRING),
            set(STRING, "one"),
            get(STRING),
            command(Kind::Mget(MgetRequest {
                keys: vec![bytes(STRING), bytes("grpc:tx:typed:missing")],
            })),
            command(Kind::Hgetall(HgetallRequest { key: bytes(HASH) })),
            command(Kind::Zrange(ZrangeRequest {
                key: bytes(ZSET),
                start: 0,
                stop: -1,
            })),
            command(Kind::ZrangeWithScores(ZrangeWithScoresRequest {
                key: bytes(ZSET),
                start: 0,
                stop: 0,
            })),
            command(Kind::Eval(EvalRequest {
                script: "return redis.call('GET', KEYS[1])".into(),
                keys: vec![bytes(STRING)],
                args: vec![],
            })),
        ],
        vec![],
    )
    .await
    .unwrap();

    assert_eq!(replies.len(), 8);
    // The first Get ran before the Set of the same batch, the second after.
    assert_eq!(replies[0], Reply::Get(GetResponse { value: None }));
    assert_eq!(replies[1], Reply::Set(SetResponse { applied: true }));
    assert_eq!(
        replies[2],
        Reply::Get(GetResponse {
            value: Some(bytes("one"))
        })
    );
    let Reply::Mget(mget) = &replies[3] else {
        panic!("expected an Mget reply, got {:?}", replies[3]);
    };
    assert_eq!(
        mget.values,
        vec![
            OptionalBytes {
                value: Some(bytes("one"))
            },
            OptionalBytes { value: None },
        ]
    );
    let Reply::Hgetall(hash) = &replies[4] else {
        panic!("expected an Hgetall reply, got {:?}", replies[4]);
    };
    assert_eq!(
        hash.fields,
        vec![HashField {
            field: bytes("name"),
            value: bytes("Ada"),
        }]
    );
    let Reply::Zrange(range) = &replies[5] else {
        panic!("expected a Zrange reply, got {:?}", replies[5]);
    };
    assert_eq!(range.members, vec![bytes("low"), bytes("high")]);
    let Reply::ZrangeWithScores(scored) = &replies[6] else {
        panic!("expected a ZrangeWithScores reply, got {:?}", replies[6]);
    };
    assert_eq!(
        scored.members,
        vec![ScoredMember {
            member: bytes("low"),
            score: 1.5,
        }]
    );
    let Reply::Eval(eval) = &replies[7] else {
        panic!("expected an Eval reply, got {:?}", replies[7]);
    };
    assert_eq!(
        eval.result.as_ref().and_then(|value| value.kind.clone()),
        Some(ValueKind::Data(bytes("one")))
    );
}

#[tokio::test]
async fn a_command_that_fails_is_reported_in_place_and_the_rest_still_run() {
    const KEY: &str = "grpc:tx:partial";
    delete(&[KEY]).await;

    let replies = exec(
        vec![
            set(KEY, "a string"),
            command(Kind::Hgetall(HgetallRequest { key: bytes(KEY) })),
            set(KEY, "still written"),
        ],
        vec![],
    )
    .await
    .unwrap();

    assert_eq!(replies[0], Reply::Set(SetResponse { applied: true }));
    let Reply::Error(error) = &replies[1] else {
        panic!("expected an error in place, got {:?}", replies[1]);
    };
    assert_eq!(error.prefix, "WRONGTYPE");
    assert!(error.message.starts_with("WRONGTYPE "), "{error:?}");
    assert_eq!(replies[2], Reply::Set(SetResponse { applied: true }));
    assert_eq!(stored(KEY).await, Some(bytes("still written")));
}

#[tokio::test]
async fn an_empty_batch_is_rejected() {
    let status = exec(vec![], vec![]).await.unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "NO_COMMANDS");
}

#[tokio::test]
async fn one_malformed_command_stops_the_whole_batch_before_it_starts() {
    const KEY: &str = "grpc:tx:validated";
    delete(&[KEY]).await;

    let zero_ttl = command(Kind::Set(SetRequest {
        key: bytes(KEY),
        value: bytes("never"),
        ttl: Some(prost_types::Duration {
            seconds: 0,
            nanos: 0,
        }),
        ..Default::default()
    }));
    let status = exec(vec![set(KEY, "first"), zero_ttl], vec![])
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "INVALID_TTL");
    assert!(
        status.message().starts_with("commands[1]: "),
        "the message names the command: {}",
        status.message()
    );
    // The well-formed command before it did not run either.
    assert_eq!(stored(KEY).await, None);
}

#[tokio::test]
async fn an_unset_command_is_rejected() {
    let status = exec(vec![ExecCommand { command: None }], vec![])
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "UNKNOWN_COMMAND");
    assert!(status.message().starts_with("commands[0]: "));
}

#[tokio::test]
async fn a_condition_that_holds_lets_the_batch_run() {
    const KEY: &str = "grpc:tx:holds";
    common::redis()
        .await
        .execute(Set::new(KEY, "before"))
        .await
        .unwrap();

    let replies = exec(
        vec![set(KEY, "after")],
        vec![unchanged(KEY, Some("before"))],
    )
    .await
    .unwrap();

    assert_eq!(replies, vec![Reply::Set(SetResponse { applied: true })]);
    assert_eq!(stored(KEY).await, Some(bytes("after")));
}

/// The milestone's test: two callers read the same value, both decide on a
/// write, and the second one to commit is refused.
#[tokio::test]
async fn a_conflicting_write_aborts_the_batch_and_nothing_of_it_runs() {
    const KEY: &str = "grpc:tx:conflict";
    const OTHER: &str = "grpc:tx:conflict:other";
    delete(&[OTHER]).await;
    common::redis()
        .await
        .execute(Set::new(KEY, "10"))
        .await
        .unwrap();

    // Both callers read 10 through the ordinary unary RPC.
    let mut strings = StringsClient::new(common::channel().await);
    let read = strings
        .get(GetRequest { key: bytes(KEY) })
        .await
        .unwrap()
        .into_inner()
        .value;
    assert_eq!(read, Some(bytes("10")));
    let read_it = || ExecCondition {
        key: bytes(KEY),
        value: read.clone(),
    };

    exec(vec![set(KEY, "11")], vec![read_it()]).await.unwrap();
    let status = exec(vec![set(OTHER, "written"), set(KEY, "12")], vec![read_it()])
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::Aborted, "{status:?}");
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.domain, DOMAIN_ADAPTER);
    assert_eq!(info.reason, "CONDITION_FAILED");
    assert_eq!(
        info.metadata.get("condition").map(String::as_str),
        Some("0")
    );
    // The first caller's write stands, and no part of the refused batch ran.
    assert_eq!(stored(KEY).await, Some(bytes("11")));
    assert_eq!(stored(OTHER).await, None);
}

#[tokio::test]
async fn absent_is_a_condition_too() {
    const KEY: &str = "grpc:tx:absent";
    delete(&[KEY]).await;
    let create = || exec(vec![set(KEY, "created")], vec![unchanged(KEY, None)]);

    create().await.unwrap();
    let status = create().await.unwrap_err();

    assert_eq!(status.code(), Code::Aborted);
    assert_eq!(reason(&status), "CONDITION_FAILED");
    assert_eq!(stored(KEY).await, Some(bytes("created")));
}

#[tokio::test]
async fn the_condition_that_failed_is_named() {
    const FIRST: &str = "grpc:tx:named:first";
    const SECOND: &str = "grpc:tx:named:second";
    let redis = common::redis().await;
    redis.execute(Set::new(FIRST, "same")).await.unwrap();
    redis.execute(Set::new(SECOND, "changed")).await.unwrap();

    let status = exec(
        vec![set(FIRST, "never")],
        vec![
            unchanged(FIRST, Some("same")),
            unchanged(SECOND, Some("as read")),
        ],
    )
    .await
    .unwrap_err();

    assert_eq!(status.code(), Code::Aborted);
    let info = status.get_details_error_info().unwrap();
    assert_eq!(
        info.metadata.get("condition").map(String::as_str),
        Some("1")
    );
    assert_eq!(stored(FIRST).await, Some(bytes("same")));
}

#[tokio::test]
async fn a_key_that_became_another_type_fails_its_condition() {
    const KEY: &str = "grpc:tx:retyped";
    delete(&[KEY]).await;
    common::redis()
        .await
        .execute(HSet::new(KEY, "field", "value"))
        .await
        .unwrap();

    // Neither "it held this string" nor "it did not exist" is still true.
    for claim in [Some("a string"), None] {
        let status = exec(vec![get(KEY)], vec![unchanged(KEY, claim)])
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Aborted, "{claim:?}: {status:?}");
        assert_eq!(reason(&status), "CONDITION_FAILED");
    }
}

/// Read, add one, write back if unchanged; start over when refused. With
/// several callers on one key, every increment must land exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_increments_lose_no_update() {
    const KEY: &str = "grpc:tx:counter";
    const CALLERS: usize = 8;
    const INCREMENTS: usize = 25;
    delete(&[KEY]).await;

    let callers: Vec<_> = (0..CALLERS)
        .map(|_| {
            tokio::spawn(async {
                let mut strings = StringsClient::new(common::channel().await);
                let mut refused = 0_usize;
                for _ in 0..INCREMENTS {
                    loop {
                        let read = strings
                            .get(GetRequest { key: bytes(KEY) })
                            .await
                            .unwrap()
                            .into_inner()
                            .value;
                        let count: usize = match &read {
                            Some(digits) => std::str::from_utf8(digits).unwrap().parse().unwrap(),
                            None => 0,
                        };
                        let condition = ExecCondition {
                            key: bytes(KEY),
                            value: read,
                        };
                        match exec(vec![set(KEY, &(count + 1).to_string())], vec![condition]).await
                        {
                            Ok(_) => break,
                            Err(status) if status.code() == Code::Aborted => refused += 1,
                            Err(status) => panic!("unexpected status: {status:?}"),
                        }
                    }
                }
                refused
            })
        })
        .collect();
    let mut refused = 0;
    for caller in callers {
        refused += caller.await.unwrap();
    }

    let expected = (CALLERS * INCREMENTS).to_string();
    assert_eq!(stored(KEY).await, Some(bytes(&expected)));
    // Not asserted, because it depends on timing: shown with `--nocapture`.
    println!("{refused} attempts were refused on the way to {expected}");
}

/// A plain batch rides the connection every other call shares. Each batch
/// must still see only its own writes between its own commands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plain_batches_on_the_shared_connection_do_not_interleave() {
    const KEY: &str = "grpc:tx:shared";
    const BATCHES: usize = 64;

    let batches: Vec<_> = (0..BATCHES)
        .map(|index| {
            tokio::spawn(async move {
                let value = format!("batch-{index}");
                let replies = exec(vec![set(KEY, &value), get(KEY)], vec![])
                    .await
                    .unwrap();
                (value, replies)
            })
        })
        .collect();

    for batch in batches {
        let (value, replies) = batch.await.unwrap();
        // Every batch writes the same key. Its own Get, queued right behind
        // its own Set, must read that Set and no other batch's.
        assert_eq!(
            replies[1],
            Reply::Get(GetResponse {
                value: Some(bytes(&value))
            })
        );
    }
}
