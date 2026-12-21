//! Cluster Pub/Sub recovery from migrations, failovers, and node loss against
//! scripted fake cluster nodes (see `fake_cluster`).

mod fake_cluster;

use fake_cluster::*;
use redis_tower::auto_pipeline::AutoPipelineReconnectConfig;
use redis_tower::reconnect::ReconnectConfig;
use redis_tower_cluster::{MultiplexedClusterClient, NodeAddr, slot_for_key};
use redis_tower_core::{Frame, RedisError};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::time::Duration;

const CHANNEL: &str = "{s}orders";

/// SSUBSCRIBE on any node but the current owner answers MOVED to it.
fn shard_owner_handler(owner: Arc<AtomicU16>) -> Handler {
    Arc::new(move |request| {
        let owner = owner.load(Ordering::SeqCst);
        (request.is(b"SSUBSCRIBE") && request.port != owner).then(|| {
            let slot = slot_for_key(&request.args[1]);
            Action::Reply(err(&format!("MOVED {slot} 127.0.0.1:{owner}")))
        })
    })
}

/// Once `node` has received `count` of `command`, push `message` from it.
fn publish_after_subscribe(
    node: &FakeNode,
    command: &'static str,
    count: usize,
    message: Frame,
) -> impl std::future::Future<Output = ()> + Send + 'static {
    let commands = node.commands.clone();
    let pusher = node.pusher();
    async move {
        loop {
            let seen = commands
                .lock()
                .unwrap()
                .iter()
                .filter(|seen| seen.as_str() == command)
                .count();
            if seen >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Let the acknowledgement land before the message.
        tokio::time::sleep(Duration::from_millis(50)).await;
        pusher.push(message);
    }
}

fn smessage(payload: &str) -> Frame {
    Frame::Array(Some(vec![bulk("smessage"), bulk(CHANNEL), bulk(payload)]))
}

async fn expect_payload(
    session: &mut redis_tower_cluster::ShardedClusterPubSubConnection,
    payload: &str,
    scenario: &str,
) {
    let message = tokio::time::timeout(Duration::from_secs(10), session.next_message())
        .await
        .unwrap_or_else(|_| panic!("{scenario}: no message after recovery"))
        .unwrap_or_else(|error| panic!("{scenario}: session failed: {error}"));
    assert_eq!(message.payload.as_ref(), payload.as_bytes(), "{scenario}");
}

#[tokio::test]
async fn cancelled_shard_unsubscribe_does_not_rejoin_on_a_late_ack() {
    const KEEP: &str = "{s}keep";
    let cluster = Cluster::new();
    let written = Arc::new(tokio::sync::Notify::new());
    let received = written.clone();
    let node = fake_node(
        cluster.clone(),
        Arc::new(move |request| {
            request.is(b"SUNSUBSCRIBE").then(|| {
                received.notify_one();
                Action::Replies(Vec::new())
            })
        }),
    )
    .await;
    cluster.set(slots(vec![(0, 16383, node.port, vec![])]));
    let client = MultiplexedClusterClient::connect(&node.addr())
        .await
        .unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL, KEEP]).await.unwrap();
    tokio::select! {
        result = session.sunsubscribe(&[CHANNEL]) => panic!("unexpected result: {result:?}"),
        _ = written.notified() => {}
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("unsubscribe never arrived"),
    }
    assert!(!session.subscriptions().shard_channels.contains(CHANNEL));
    node.push(sunsubscribe_push(CHANNEL));
    node.push(Frame::Array(Some(vec![
        bulk("smessage"),
        bulk(KEEP),
        bulk("retained"),
    ])));
    expect_payload(&mut session, "retained", "late ack").await;
    assert_eq!(node.received("SSUBSCRIBE"), 1);
    assert!(!session.subscriptions().shard_channels.contains(CHANNEL));
    assert!(session.subscriptions().shard_channels.contains(KEEP));
}

#[tokio::test]
async fn rejected_shard_unsubscribe_keeps_the_subscription() {
    let cluster = Cluster::new();
    let node = fake_node(
        cluster.clone(),
        Arc::new(|request| {
            request
                .is(b"SUNSUBSCRIBE")
                .then(|| Action::Reply(err("NOPERM denied")))
        }),
    )
    .await;
    cluster.set(slots(vec![(0, 16383, node.port, vec![])]));
    let client = MultiplexedClusterClient::connect(&node.addr())
        .await
        .unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();
    assert!(session.unsubscribe(&["{other}key"]).await.is_err());
    assert_eq!(node.received("SUNSUBSCRIBE"), 0);
    assert!(session.subscriptions().shard_channels.contains(CHANNEL));
    assert!(session.unsubscribe(&[]).await.is_err());
    assert_eq!(node.received("SUNSUBSCRIBE"), 1);
    assert!(session.subscriptions().shard_channels.contains(CHANNEL));
}

#[tokio::test]
async fn text_subscriptions_follow_a_dropped_channel_through_recovery_failure() {
    let cluster = Cluster::new();
    let refuse = Arc::new(AtomicBool::new(false));
    let deny = refuse.clone();
    let node = fake_node(
        cluster.clone(),
        Arc::new(move |request| {
            (request.is(b"SSUBSCRIBE") && deny.load(Ordering::SeqCst))
                .then(|| Action::Reply(err("NOPERM denied")))
        }),
    )
    .await;
    cluster.set(slots(vec![(0, 16383, node.port, vec![])]));
    let client = MultiplexedClusterClient::connect(&node.addr())
        .await
        .unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();
    assert!(session.subscriptions().shard_channels.contains(CHANNEL));
    refuse.store(true, Ordering::SeqCst);
    node.push(sunsubscribe_push(CHANNEL));
    let result = tokio::time::timeout(Duration::from_secs(3), session.next_message())
        .await
        .unwrap();
    assert!(matches!(result, Err(RedisError::Redis(ref msg)) if msg.contains("NOPERM")));
    assert!(session.subscriptions().shard_channels.is_empty());

    refuse.store(false, Ordering::SeqCst);
    tokio::spawn(publish_after_subscribe(
        &node,
        "SSUBSCRIBE",
        3,
        smessage("resumed"),
    ));
    expect_payload(&mut session, "resumed", "recovery after refusal").await;
    assert!(session.subscriptions().shard_channels.contains(CHANNEL));
}

#[tokio::test]
async fn dropped_channel_rechecks_topology_after_redirect_budget_is_spent() {
    let cluster = Cluster::new();
    let owner = Arc::new(AtomicU16::new(0));
    let a = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
    let b = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
    owner.store(a.port, Ordering::SeqCst);
    cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
    let client = MultiplexedClusterClient::builder(a.addr())
        .max_redirects(0)
        .connect()
        .await
        .unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();

    owner.store(b.port, Ordering::SeqCst);
    a.push(sunsubscribe_push(CHANNEL));
    let result = tokio::time::timeout(Duration::from_secs(3), session.next_message())
        .await
        .unwrap();
    assert!(matches!(result, Err(RedisError::Redis(ref msg)) if msg.starts_with("MOVED ")));
    assert_eq!(b.received("SSUBSCRIBE"), 0);
    cluster.set(slots(vec![(0, 16383, b.port, vec![])]));
    tokio::spawn(publish_after_subscribe(
        &b,
        "SSUBSCRIBE",
        1,
        smessage("new owner"),
    ));
    expect_payload(&mut session, "new owner", "retry after MOVED").await;
    assert_eq!(session.current_node().port, b.port);
}

#[tokio::test]
async fn dropped_channel_retries_transient_rejection_with_a_bounded_budget() {
    for persistent in [false, true] {
        let cluster = Cluster::new();
        let blocked = Arc::new(AtomicBool::new(false));
        let handler: Handler = {
            let blocked = blocked.clone();
            Arc::new(move |request| {
                (request.is(b"SSUBSCRIBE") && blocked.swap(persistent, Ordering::SeqCst))
                    .then(|| Action::Reply(err("CLUSTERDOWN migrating")))
            })
        };
        let a = fake_node(cluster.clone(), handler).await;
        cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
        let client = MultiplexedClusterClient::builder(a.addr())
            .pubsub_reconnect_config(
                ReconnectConfig::default()
                    .max_retries(1)
                    .base_delay(Duration::from_millis(5)),
            )
            .connect()
            .await
            .unwrap();
        let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();
        blocked.store(true, Ordering::SeqCst);
        a.push(sunsubscribe_push(CHANNEL));
        if persistent {
            let result = tokio::time::timeout(Duration::from_secs(3), session.next_message())
                .await
                .unwrap();
            assert!(
                matches!(result, Err(RedisError::ReconnectFailed { attempts: 2, .. })),
                "{result:?}"
            );
        } else {
            tokio::spawn(publish_after_subscribe(
                &a,
                "SSUBSCRIBE",
                3,
                smessage("recovered"),
            ));
            expect_payload(&mut session, "recovered", "transient resubscribe").await;
        }
        assert_eq!(a.received("SSUBSCRIBE"), 3);
    }
}

async fn recover_after_unreachable_redirect(disconnect: bool) {
    let cluster = Cluster::new();
    let parked = parked_socket();
    let unavailable = parked.local_addr().unwrap().port();
    let redirect = Arc::new(AtomicBool::new(false));
    let handler: Handler = {
        let redirect = redirect.clone();
        Arc::new(move |request| {
            (request.is(b"SSUBSCRIBE") && redirect.swap(false, Ordering::SeqCst)).then(|| {
                let slot = slot_for_key(&request.args[1]);
                Action::Reply(err(&format!("MOVED {slot} 127.0.0.1:{unavailable}")))
            })
        })
    };
    let a = fake_node(cluster.clone(), handler).await;
    cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
    let client = MultiplexedClusterClient::builder(a.addr())
        .reconnect_config(AutoPipelineReconnectConfig::new(
            ReconnectConfig::default().connect_timeout(Duration::from_millis(500)),
        ))
        .connect()
        .await
        .unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();
    redirect.store(true, Ordering::SeqCst);
    if disconnect {
        a.kill_connections();
    } else {
        a.push(sunsubscribe_push(CHANNEL));
    }
    tokio::spawn(publish_after_subscribe(
        &a,
        "SSUBSCRIBE",
        3,
        smessage("back"),
    ));
    expect_payload(&mut session, "back", "unreachable redirected node").await;
    assert_eq!(session.current_node().port, a.port);
}

#[tokio::test]
async fn dropped_channel_recovers_after_unreachable_redirect() {
    recover_after_unreachable_redirect(false).await;
}

#[tokio::test]
async fn sharded_replay_recovers_after_unreachable_redirect() {
    recover_after_unreachable_redirect(true).await;
}

/// Redis drops a shard subscription with an unrequested `sunsubscribe` when
/// the slot migrates away, leaving the socket open. The session used to
/// discard it as a confirmation and wait on the old owner forever.
#[tokio::test]
async fn sharded_session_follows_a_server_initiated_unsubscribe() {
    // `refreshed` = the migration is visible in CLUSTER SLOTS by the time the
    // session refreshes; otherwise the old owner's MOVED must be followed.
    for refreshed in [true, false] {
        let cluster = Cluster::new();
        let owner = Arc::new(AtomicU16::new(0));
        let a = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
        let b = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
        owner.store(a.port, Ordering::SeqCst);
        cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
        let client = MultiplexedClusterClient::connect(&a.addr()).await.unwrap();
        let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();
        assert_eq!(session.current_node().port, a.port);

        // Migrate the slot to b; a drops the subscription.
        owner.store(b.port, Ordering::SeqCst);
        if refreshed {
            cluster.set(slots(vec![(0, 16383, b.port, vec![])]));
        }
        a.push(sunsubscribe_push(CHANNEL));
        tokio::spawn(publish_after_subscribe(
            &b,
            "SSUBSCRIBE",
            1,
            smessage("after"),
        ));

        expect_payload(&mut session, "after", "slot migration").await;
        assert_eq!(session.current_node().port, b.port);
        assert!(
            session.subscriptions().shard_channels.contains(CHANNEL),
            "the dropped channel is tracked again"
        );
    }
}

/// The owner dies and the failover takes longer than the node workers'
/// reconnect budget (~1.5 s). The session used to keep dialing the dead
/// address from its cached topology and give up after that budget.
#[tokio::test]
async fn sharded_session_survives_a_slow_hard_failover() {
    let cluster = Cluster::new();
    let owner = Arc::new(AtomicU16::new(0));
    let a = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
    let b = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
    owner.store(a.port, Ordering::SeqCst);
    cluster.set(slots(vec![(0, 16383, a.port, vec![b.port])]));
    // Keep the default Pub/Sub policy derived from a bounded node policy.
    // Two consecutive jittered waits can otherwise exceed the test's 10 s
    // timeout: one before discovery and one before the promoted node dial.
    let client = MultiplexedClusterClient::builder(a.addr())
        .reconnect_config(AutoPipelineReconnectConfig::new(
            ReconnectConfig::default()
                .max_retries(3)
                .max_delay(Duration::from_millis(250))
                .jitter(false),
        ))
        .connect()
        .await
        .unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();

    drop(a);
    let failover = {
        let cluster = cluster.clone();
        let owner = owner.clone();
        let b_port = b.port;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2500)).await;
            owner.store(b_port, Ordering::SeqCst);
            cluster.set(slots(vec![(0, 16383, b_port, vec![])]));
        })
    };
    tokio::spawn(publish_after_subscribe(
        &b,
        "SSUBSCRIBE",
        1,
        smessage("promoted"),
    ));

    expect_payload(&mut session, "promoted", "hard failover").await;
    assert_eq!(session.current_node().port, b.port);
    failover.await.unwrap();
}

async fn assert_replay_refusal(sharded: bool) {
    let cluster = Cluster::new();
    let reject = Arc::new(AtomicBool::new(false));
    let handler: Handler = {
        let reject = reject.clone();
        Arc::new(move |request| {
            (reject.load(Ordering::SeqCst)
                && (request.is(b"SUBSCRIBE") || request.is(b"SSUBSCRIBE")))
            .then(|| Action::Reply(err("NOPERM denied")))
        })
    };
    let a = fake_node(cluster.clone(), handler).await;
    cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
    let client = MultiplexedClusterClient::builder(a.addr())
        .pubsub_reconnect_config(ReconnectConfig::default().base_delay(Duration::from_millis(5)))
        .connect()
        .await
        .unwrap();
    let wait = async {
        if sharded {
            let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();
            reject.store(true, Ordering::SeqCst);
            a.kill_connections();
            session.next_message().await
        } else {
            let mut session = client
                .pubsub_on(NodeAddr::new("127.0.0.1", a.port))
                .await
                .unwrap();
            session.subscribe(&[CHANNEL]).await.unwrap();
            reject.store(true, Ordering::SeqCst);
            a.kill_connections();
            session.next_message().await
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(2), wait)
        .await
        .expect("a permanent replay refusal must end an unlimited reconnect loop");
    assert!(
        matches!(&result, Err(RedisError::Redis(msg)) if msg == "NOPERM denied"),
        "{result:?}"
    );
    assert_eq!(
        a.received(if sharded { "SSUBSCRIBE" } else { "SUBSCRIBE" }),
        2
    );
}

#[tokio::test]
async fn regular_replay_refusal_surfaces_without_retrying() {
    assert_replay_refusal(false).await;
}

#[tokio::test]
async fn sharded_replay_refusal_surfaces_without_retrying() {
    assert_replay_refusal(true).await;
}

#[tokio::test]
async fn sharded_replay_retries_loading() {
    let cluster = Cluster::new();
    let loading = Arc::new(AtomicBool::new(false));
    let handler: Handler = {
        let loading = loading.clone();
        Arc::new(move |request| {
            (request.is(b"SSUBSCRIBE") && loading.swap(false, Ordering::SeqCst))
                .then(|| Action::Reply(err("LOADING dataset")))
        })
    };
    let a = fake_node(cluster.clone(), handler).await;
    cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
    let client = MultiplexedClusterClient::connect(&a.addr()).await.unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();
    loading.store(true, Ordering::SeqCst);
    a.kill_connections();
    tokio::spawn(publish_after_subscribe(
        &a,
        "SSUBSCRIBE",
        3,
        smessage("loaded"),
    ));
    expect_payload(&mut session, "loaded", "transient replay refusal").await;
}

/// A bounded `pubsub_reconnect_config` still ends the session.
#[tokio::test]
async fn sharded_session_honors_a_bounded_reconnect_budget() {
    let cluster = Cluster::new();
    let owner = Arc::new(AtomicU16::new(0));
    let a = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
    let b = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
    owner.store(a.port, Ordering::SeqCst);
    cluster.set(slots(vec![
        (0, 8191, a.port, vec![]),
        (8192, 16383, b.port, vec![]),
    ]));
    let client = MultiplexedClusterClient::builder(b.addr())
        .pubsub_reconnect_config(
            ReconnectConfig::default()
                .max_retries(1)
                .base_delay(Duration::from_millis(10)),
        )
        .connect()
        .await
        .unwrap();
    let channel = key_in(0, 8191);
    let mut session = client.sharded_pubsub(&[channel.as_str()]).await.unwrap();

    drop(a);
    let result = tokio::time::timeout(Duration::from_secs(5), session.next_message())
        .await
        .expect("a bounded budget must end the session");
    assert!(
        matches!(result, Err(RedisError::ReconnectFailed { attempts: 2, .. })),
        "{result:?}"
    );
}

/// `changes.changed()` marks a topology revision seen as soon as it returns.
/// Cancelling `next_message` while it was following that change lost it, and
/// the session stayed on the old owner.
#[tokio::test]
async fn sharded_session_resumes_an_owner_change_after_cancellation() {
    let cluster = Cluster::new();
    let owner = Arc::new(AtomicU16::new(0));
    let stall_first = Arc::new(AtomicBool::new(true));
    let handler: Handler = {
        let base = shard_owner_handler(owner.clone());
        let owner = owner.clone();
        let stall_first = stall_first.clone();
        Arc::new(move |request| {
            if request.is(b"SSUBSCRIBE")
                && request.port == owner.load(Ordering::SeqCst)
                && stall_first.swap(false, Ordering::SeqCst)
            {
                // Long enough for the caller's timeout to cancel the wait.
                return Some(Action::Hang);
            }
            base(request)
        })
    };
    let a = fake_node(cluster.clone(), handler.clone()).await;
    let b = fake_node(cluster.clone(), handler).await;
    owner.store(a.port, Ordering::SeqCst);
    stall_first.store(false, Ordering::SeqCst);
    cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
    let client = MultiplexedClusterClient::connect(&a.addr()).await.unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();

    owner.store(b.port, Ordering::SeqCst);
    stall_first.store(true, Ordering::SeqCst);
    cluster.set(slots(vec![(0, 16383, b.port, vec![])]));
    client.refresh_topology().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), session.next_message())
            .await
            .is_err(),
        "the first resubscribe on b stalls and the caller gives up"
    );
    assert_eq!(session.current_node().port, a.port);

    tokio::spawn(publish_after_subscribe(
        &b,
        "SSUBSCRIBE",
        2,
        smessage("resumed"),
    ));
    expect_payload(&mut session, "resumed", "cancelled owner change").await;
    assert_eq!(session.current_node().port, b.port);
}

fn message(channel: &str, payload: &str) -> Frame {
    Frame::Array(Some(vec![bulk("message"), bulk(channel), bulk(payload)]))
}

/// A pinned regular session reconnects to its node across a restart longer
/// than the node workers' reconnect budget.
#[tokio::test]
async fn regular_session_survives_a_node_restart() {
    let cluster = Cluster::new();
    let a = fake_node(cluster.clone(), default_handler()).await;
    let b = fake_node(cluster.clone(), default_handler()).await;
    let a_port = a.port;
    cluster.set(slots(vec![
        (0, 8191, a_port, vec![]),
        (8192, 16383, b.port, vec![]),
    ]));
    let client = MultiplexedClusterClient::connect(&b.addr()).await.unwrap();
    let mut session = client
        .pubsub_on(NodeAddr::new("127.0.0.1", a_port))
        .await
        .unwrap();
    session.subscribe(&["news"]).await.unwrap();

    let restarted = tokio::spawn(async move {
        a.restart_after(Duration::from_millis(2500), 1).await;
        publish_after_subscribe(&a, "SUBSCRIBE", 2, message("news", "back")).await;
        a
    });
    let received = tokio::time::timeout(Duration::from_secs(10), session.next_message())
        .await
        .expect("regular session never recovered")
        .unwrap();
    assert_eq!(received.payload.as_ref(), b"back");
    let _a = restarted.await.unwrap();
}

/// Once the pinned node leaves the topology the session ends with a clear
/// error instead of retrying forever.
#[tokio::test]
async fn regular_session_ends_when_its_node_leaves_the_topology() {
    let cluster = Cluster::new();
    let a = fake_node(cluster.clone(), default_handler()).await;
    let b = fake_node(cluster.clone(), default_handler()).await;
    cluster.set(slots(vec![
        (0, 8191, a.port, vec![]),
        (8192, 16383, b.port, vec![]),
    ]));
    let client = MultiplexedClusterClient::connect(&b.addr()).await.unwrap();
    let mut session = client
        .pubsub_on(NodeAddr::new("127.0.0.1", a.port))
        .await
        .unwrap();
    session.subscribe(&["news"]).await.unwrap();

    cluster.set(slots(vec![(0, 16383, b.port, vec![])]));
    drop(a);
    let error = tokio::time::timeout(Duration::from_secs(5), session.next_message())
        .await
        .expect("the session must end")
        .unwrap_err();
    assert!(
        error.to_string().contains("left the cluster topology"),
        "{error}"
    );
}

#[tokio::test]
async fn sharded_replay_bounds_repeated_redirects() {
    let cluster = Cluster::new();
    let redirect = Arc::new(AtomicBool::new(false));
    let handler: Handler = {
        let redirect = redirect.clone();
        Arc::new(move |request| {
            (request.is(b"SSUBSCRIBE") && redirect.load(Ordering::SeqCst)).then(|| {
                let slot = slot_for_key(&request.args[1]);
                Action::Reply(err(&format!("MOVED {slot} 127.0.0.1:{}", request.port)))
            })
        })
    };
    let a = fake_node(cluster.clone(), handler).await;
    cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
    let client = MultiplexedClusterClient::builder(a.addr())
        .max_redirects(1)
        .pubsub_reconnect_config(ReconnectConfig::default().base_delay(Duration::from_millis(5)))
        .connect()
        .await
        .unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();
    redirect.store(true, Ordering::SeqCst);
    a.kill_connections();
    let result = tokio::time::timeout(Duration::from_secs(2), session.next_message())
        .await
        .expect("a redirect loop must not consume an unlimited reconnect budget");
    assert!(matches!(result, Err(RedisError::Redis(ref msg)) if msg.starts_with("MOVED ")));
    assert_eq!(a.received("SSUBSCRIBE"), 3);
}

/// The socket breaks and the cached topology still names the old owner, which
/// answers the replayed SSUBSCRIBE with MOVED. The reconnect must commit the
/// redirect and continue on the new owner.
#[tokio::test]
async fn sharded_reconnect_follows_a_replay_time_moved() {
    let cluster = Cluster::new();
    let owner = Arc::new(AtomicU16::new(0));
    let a = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
    let b = fake_node(cluster.clone(), shard_owner_handler(owner.clone())).await;
    owner.store(a.port, Ordering::SeqCst);
    // CLUSTER SLOTS keeps naming a, so only the MOVED reveals b.
    cluster.set(slots(vec![(0, 16383, a.port, vec![])]));
    let client = MultiplexedClusterClient::connect(&a.addr()).await.unwrap();
    let mut session = client.sharded_pubsub(&[CHANNEL]).await.unwrap();

    owner.store(b.port, Ordering::SeqCst);
    a.kill_connections();
    tokio::spawn(publish_after_subscribe(
        &b,
        "SSUBSCRIBE",
        1,
        smessage("moved"),
    ));

    expect_payload(&mut session, "moved", "replay-time MOVED").await;
    assert_eq!(session.current_node().port, b.port);
    assert_eq!(
        client
            .topology()
            .await
            .master_for_slot(slot_for_key(CHANNEL.as_bytes()))
            .map(|node| node.port),
        Some(b.port),
        "the redirect is committed for command routing too"
    );
}
