use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::sync::{RwLock, RwLockReadGuard};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

use super::*;
use crate::serializer::Format;
use crate::vectors;

/// Held shared by every test that talks to Redis, and exclusively by the one
/// that kills connections.
pub(super) static REDIS: RwLock<()> = RwLock::const_new(());

const WAIT: Duration = Duration::from_secs(3);

/// The Redis servers to test against (CHANX_RS_REDIS, the docker compose pair
/// by default), or None with a note when they are not reachable.
pub(super) async fn hosts() -> Option<Vec<String>> {
    let hosts = std::env::var("CHANX_RS_REDIS")
        .ok()
        .filter(|hosts| !hosts.is_empty())
        .unwrap_or_else(|| "redis://localhost:6395,redis://localhost:6396".to_string());
    let hosts: Vec<String> = hosts.split(',').map(str::to_string).collect();
    for host in &hosts {
        if let Err(reason) = ping(host).await {
            eprintln!("skipped: Redis at {host} not reachable (docker compose up -d): {reason}");
            return None;
        }
    }
    Some(hosts)
}

pub(super) async fn admin(host: &str) -> std::result::Result<redis::aio::MultiplexedConnection, String> {
    let client = redis::Client::open(host).map_err(|e| e.to_string())?;
    match timeout(Duration::from_secs(1), client.get_multiplexed_async_connection()).await {
        Ok(connected) => connected.map_err(|e| e.to_string()),
        Err(_) => Err("timed out".to_string()),
    }
}

async fn ping(host: &str) -> std::result::Result<(), String> {
    let mut connection = admin(host).await?;
    redis::cmd("PING")
        .exec_async(&mut connection)
        .await
        .map_err(|e| e.to_string())
}

pub(super) async fn shared() -> Option<(RwLockReadGuard<'static, ()>, Vec<String>)> {
    let guard = REDIS.read().await;
    Some((guard, hosts().await?))
}

pub(super) fn unique_prefix() -> String {
    format!("test{}", &random_suffix()[..16])
}

async fn layer(options: RedisPubSubOptions) -> RedisPubSubLayer {
    let prefix = if options.prefix == "asgi" {
        unique_prefix()
    } else {
        options.prefix
    };
    RedisPubSubLayer::new(RedisPubSubOptions { prefix, ..options })
        .await
        .unwrap()
}

pub(super) fn message(value: Value) -> Message {
    value.as_object().cloned().expect("an object")
}

async fn receive(layer: &RedisPubSubLayer, channel: &str) -> Message {
    timeout(WAIT, layer.receive(channel))
        .await
        .expect("a message in time")
        .unwrap()
}

#[test]
fn consistent_hash_vectors() {
    let cases = vectors::load("consistent_hash.json");
    let cases = cases.as_array().unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let ring = case["ring"].as_u64().unwrap() as usize;
        assert_eq!(
            consistent_hash(name, ring) as u64,
            case["index"].as_u64().unwrap(),
            "consistent_hash({name:?}, {ring})"
        );
    }
}

#[tokio::test]
async fn options() {
    // Nothing connects until first use.
    let layer = RedisPubSubLayer::new(RedisPubSubOptions {
        hosts: vec!["redis://localhost:1".to_string()],
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(layer.inner.group_channel("room.lobby"), "asgi__group__room.lobby");
    let empty = RedisPubSubOptions {
        hosts: Vec::new(),
        prefix: String::new(),
        serializer_format: String::new(),
        buffer_size: 0,
        subscribe_timeout: Duration::ZERO,
        ..Default::default()
    };
    let layer = RedisPubSubLayer::new(empty).await.unwrap();
    assert_eq!(layer.inner.prefix, "asgi");
    assert_eq!(layer.inner.buffer_size, 1024);
    assert_eq!(layer.inner.subscribe_timeout, Duration::from_secs(5));
    for (format, hosts) in [("xml", "redis://localhost:1"), ("json", "not a url")] {
        let bad = RedisPubSubOptions {
            serializer_format: format.to_string(),
            hosts: vec![hosts.to_string()],
            ..Default::default()
        };
        assert!(matches!(
            RedisPubSubLayer::new(bad).await,
            Err(LayerError::Backend(_))
        ));
    }
}

async fn suite(options: impl Fn(Vec<String>) -> RedisPubSubOptions) {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    crate::testing::run(|| async { Arc::new(layer(options(hosts.clone())).await) as Arc<dyn Layer> }).await;
}

#[tokio::test]
async fn suite_msgpack_one_shard() {
    suite(|hosts| RedisPubSubOptions {
        hosts: hosts[..1].to_vec(),
        ..Default::default()
    })
    .await;
}

#[tokio::test]
async fn suite_msgpack_two_shards() {
    suite(|hosts| RedisPubSubOptions {
        hosts,
        ..Default::default()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn suite_json_fernet() {
    suite(|hosts| RedisPubSubOptions {
        hosts,
        serializer_format: "json".to_string(),
        symmetric_encryption_keys: vec!["k1".to_string(), "k0".to_string()],
        ..Default::default()
    })
    .await;
}

#[tokio::test]
async fn suite_sharded_one_shard() {
    suite(|hosts| RedisPubSubOptions {
        hosts: hosts[..1].to_vec(),
        sharded: true,
        ..Default::default()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn suite_sharded_two_shards() {
    suite(|hosts| RedisPubSubOptions {
        hosts,
        sharded: true,
        symmetric_encryption_keys: vec!["k1".to_string()],
        ..Default::default()
    })
    .await;
}

#[tokio::test]
async fn suite_ready_clients() {
    suite(|hosts| RedisPubSubOptions {
        hosts: vec!["redis://ignored.invalid:1".to_string()],
        clients: hosts
            .iter()
            .map(|host| redis::Client::open(host.as_str()).unwrap().into())
            .collect(),
        ..Default::default()
    })
    .await;
}

/// Sharded messages travel as SPUBLISH, apart from the plain channels of the
/// same name, and unsubscribing does not disturb the connection.
#[tokio::test]
async fn sharded_wire() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let options = RedisPubSubOptions {
        hosts: hosts[..1].to_vec(),
        prefix: unique_prefix(),
        sharded: true,
        ..Default::default()
    };
    let sharded = layer(options.clone()).await;
    let plain = layer(RedisPubSubOptions {
        sharded: false,
        ..options.clone()
    })
    .await;
    let channel = sharded.new_channel("specific.").await.unwrap();
    let other = plain.new_channel("specific.").await.unwrap();
    sharded.group_add("room", &channel).await.unwrap();
    plain.group_add("room", &other).await.unwrap();

    let mut admin = admin(&hosts[0]).await.unwrap();
    let subscribed = |admin: &mut redis::aio::MultiplexedConnection| {
        let mut numsub = redis::cmd("PUBSUB");
        numsub
            .arg("SHARDNUMSUB")
            .arg(format!("{}__group__room", options.prefix));
        let mut admin = admin.clone();
        async move {
            let (_, count): (String, i64) = numsub.query_async(&mut admin).await.unwrap();
            count
        }
    };
    assert_eq!(subscribed(&mut admin).await, 1);

    sharded
        .group_send("room", message(json!({"type": "sharded"})))
        .await
        .unwrap();
    assert_eq!(receive(&sharded, &channel).await["type"], "sharded");
    let quiet = timeout(Duration::from_millis(150), plain.receive(&other)).await;
    assert!(quiet.is_err(), "a sharded message reached SUBSCRIBE: {quiet:?}");

    // Leave and join again, several times over the same connection.
    for round in 0..5 {
        sharded.group_discard("room", &channel).await.unwrap();
        sharded.group_add("room", &channel).await.unwrap();
        sharded
            .group_send("room", message(json!({"type": "again", "round": round})))
            .await
            .unwrap();
        assert_eq!(receive(&sharded, &channel).await["round"], round);
    }
    sharded.group_discard("room", &channel).await.unwrap();
    let deadline = Instant::now() + WAIT;
    while subscribed(&mut admin).await != 0 {
        assert!(Instant::now() < deadline, "SUNSUBSCRIBE never reached Redis");
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn tls_hosts() {
    let options = RedisPubSubOptions {
        hosts: vec!["rediss://localhost:1".to_string()],
        ..Default::default()
    };
    let built = RedisPubSubLayer::new(options).await;
    #[cfg(feature = "redis-tls")]
    assert!(built.is_ok(), "{:?}", built.err());
    #[cfg(not(feature = "redis-tls"))]
    assert!(
        matches!(&built, Err(LayerError::Backend(reason)) if reason.contains("`redis-tls` feature")),
        "{:?}",
        built.err()
    );
}

/// Against the optional TLS server of docker compose (CHANX_RS_REDIS_TLS), whose
/// certificate is self-signed: it is refused unless the URL asks otherwise.
#[cfg(feature = "redis-tls")]
#[tokio::test]
async fn suite_tls() {
    let host = std::env::var("CHANX_RS_REDIS_TLS")
        .ok()
        .filter(|host| !host.is_empty())
        .unwrap_or_else(|| "rediss://localhost:6397".to_string());
    let insecure = format!("{host}/#insecure");
    let _guard = REDIS.read().await;
    // Opening a layer first installs the crypto provider the probe needs too.
    let strict = layer(RedisPubSubOptions {
        hosts: vec![host.clone()],
        subscribe_timeout: Duration::from_millis(500),
        ..Default::default()
    })
    .await;
    if let Err(reason) = ping(&insecure).await {
        eprintln!("skipped: no TLS Redis at {host} (docker compose --profile tls up -d): {reason}");
        return;
    }
    let refused = strict.new_channel("specific.").await;
    assert!(
        matches!(refused, Err(LayerError::Backend(_))),
        "an unknown certificate was accepted: {refused:?}"
    );
    crate::testing::run(|| async {
        let options = RedisPubSubOptions {
            hosts: vec![insecure.clone()],
            ..Default::default()
        };
        Arc::new(layer(options).await) as Arc<dyn Layer>
    })
    .await;
}

/// Against the optional Sentinel of docker compose (CHANX_RS_REDIS_SENTINEL,
/// master "mymaster").
#[cfg(feature = "redis-sentinel")]
#[tokio::test]
async fn suite_sentinel() {
    let sentinel = std::env::var("CHANX_RS_REDIS_SENTINEL")
        .ok()
        .filter(|host| !host.is_empty())
        .unwrap_or_else(|| "redis://localhost:26398".to_string());
    let _guard = REDIS.read().await;
    if let Err(reason) = ping(&sentinel).await {
        eprintln!("skipped: no Sentinel at {sentinel} (docker compose --profile sentinel up -d): {reason}");
        return;
    }
    let master = || {
        RedisHost::sentinel(RedisSentinelOptions {
            sentinels: vec![sentinel.clone()],
            master_name: "mymaster".to_string(),
            ..Default::default()
        })
        .unwrap()
    };
    for sharded in [false, true] {
        crate::testing::run(|| async {
            let options = RedisPubSubOptions {
                clients: vec![master()],
                sharded,
                ..Default::default()
            };
            Arc::new(layer(options).await) as Arc<dyn Layer>
        })
        .await;
    }
    let unknown = RedisHost::sentinel(RedisSentinelOptions {
        sentinels: vec![sentinel.clone()],
        master_name: "nobody".to_string(),
        ..Default::default()
    })
    .unwrap();
    let lost = layer(RedisPubSubOptions {
        clients: vec![unknown],
        subscribe_timeout: Duration::from_millis(500),
        ..Default::default()
    })
    .await;
    let sent = lost.send("asgispecific.x", message(json!({"type": "x"}))).await;
    assert!(matches!(sent, Err(LayerError::Backend(_))), "{sent:?}");
}

/// What other implementations see on the wire, and what they put on it.
#[tokio::test]
async fn wire_format() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let prefix = unique_prefix();
    let layer = layer(RedisPubSubOptions {
        hosts: hosts.clone(),
        prefix: prefix.clone(),
        ..Default::default()
    })
    .await;
    let channel = layer.new_channel("specific.").await.unwrap();
    let suffix = channel
        .strip_prefix(&format!("{prefix}specific."))
        .expect("the prefix");
    assert_eq!(suffix.len(), 32);
    assert!(suffix.bytes().all(|b| b.is_ascii_hexdigit()));

    // A group message is a PUBLISH on "{prefix}__group__{group}" of the shard the ring picks.
    let group = format!("{prefix}__group__room.lobby");
    let shard = &hosts[consistent_hash(&group, hosts.len())];
    let mut raw = redis::Client::open(shard.as_str())
        .unwrap()
        .get_async_pubsub()
        .await
        .unwrap();
    raw.subscribe(&group).await.unwrap();
    let sent = message(json!({"type": "chat", "n": 4, "f": 2.0}));
    layer.group_send("room.lobby", sent.clone()).await.unwrap();
    let seen = timeout(WAIT, raw.on_message().next()).await.unwrap().unwrap();
    assert_eq!(seen.get_payload_bytes(), MsgPackFormat.marshal(&sent).unwrap());

    // Bytes Python published reach a local channel through its shard.
    let shard = &hosts[consistent_hash(&channel, hosts.len())];
    let mut publisher = admin(shard).await.unwrap();
    for case in vectors::load("msgpack.json").as_array().unwrap() {
        let data = {
            use base64::Engine;
            base64::engine::general_purpose::STANDARD
                .decode(case["msgpack"].as_str().unwrap())
                .unwrap()
        };
        redis::cmd("PUBLISH")
            .arg(&channel)
            .arg(data)
            .exec_async(&mut publisher)
            .await
            .unwrap();
        let want = message(vectors::value(&case["value"]));
        assert_eq!(receive(&layer, &channel).await, want);
    }
    layer.close().await.unwrap();
}

/// Two layers sharing Redis act as two processes.
#[tokio::test]
async fn across_processes() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let options = RedisPubSubOptions {
        hosts,
        prefix: unique_prefix(),
        ..Default::default()
    };
    let a = layer(options.clone()).await;
    let b = layer(options.clone()).await;
    let channel = b.new_channel("specific.").await.unwrap();
    b.group_add("room", &channel).await.unwrap();
    a.group_send("room", message(json!({"type": "hi", "n": 1})))
        .await
        .unwrap();
    assert_eq!(receive(&b, &channel).await["type"], "hi");
    a.send(&channel, message(json!({"type": "direct"})))
        .await
        .unwrap();
    assert_eq!(receive(&b, &channel).await["type"], "direct");

    // A key mismatch is a decode error on the receiver, not a crash.
    let c = layer(RedisPubSubOptions {
        symmetric_encryption_keys: vec!["other".to_string()],
        ..options
    })
    .await;
    c.group_send("room", message(json!({"type": "secret"})))
        .await
        .unwrap();
    let quiet = timeout(Duration::from_millis(200), b.receive(&channel)).await;
    assert!(quiet.is_err(), "undecodable message delivered: {quiet:?}");
    a.send(&channel, message(json!({"type": "still alive"})))
        .await
        .unwrap();
    assert_eq!(receive(&b, &channel).await["type"], "still alive");
}

#[tokio::test]
async fn overflow() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let dropped = Arc::new(AtomicUsize::new(0));
    let layer = layer(RedisPubSubOptions {
        hosts,
        buffer_size: 2,
        on_overflow: Some(Arc::new({
            let dropped = dropped.clone();
            move |_| {
                dropped.fetch_add(1, Ordering::SeqCst);
            }
        })),
        ..Default::default()
    })
    .await;
    let channel = layer.new_channel("specific.").await.unwrap();
    for n in 0..5 {
        layer
            .send(&channel, message(json!({"type": "n", "n": n})))
            .await
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while dropped.load(Ordering::SeqCst) < 3 && Instant::now() < deadline {
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(dropped.load(Ordering::SeqCst), 3);
    // The first two are still there, in order.
    for n in 0..2 {
        assert_eq!(receive(&layer, &channel).await["n"], n);
    }
}

#[tokio::test]
async fn not_local() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let layer = Arc::new(
        layer(RedisPubSubOptions {
            hosts,
            ..Default::default()
        })
        .await,
    );
    let foreign = "asgispecific.nope";
    assert!(matches!(
        layer.receive(foreign).await,
        Err(LayerError::NotLocal(_))
    ));
    assert!(matches!(
        layer.group_add("g", foreign).await,
        Err(LayerError::NotLocal(_))
    ));

    // Deleting a channel ends its pending receive.
    let channel = layer.new_channel("specific.").await.unwrap();
    let pending = tokio::spawn({
        let (layer, channel) = (layer.clone(), channel.clone());
        async move { layer.receive(&channel).await }
    });
    sleep(Duration::from_millis(20)).await;
    layer.delete_channel(&channel).await.unwrap();
    assert!(matches!(pending.await.unwrap(), Err(LayerError::NotLocal(_))));

    // Closing ends the others.
    let channel = layer.new_channel("specific.").await.unwrap();
    let pending = tokio::spawn({
        let (layer, channel) = (layer.clone(), channel.clone());
        async move { layer.receive(&channel).await }
    });
    sleep(Duration::from_millis(20)).await;
    layer.close().await.unwrap();
    layer.close().await.unwrap();
    assert!(matches!(pending.await.unwrap(), Err(LayerError::Closed)));
    assert!(matches!(layer.receive(&channel).await, Err(LayerError::Closed)));
    assert!(matches!(
        layer.new_channel("specific.").await,
        Err(LayerError::Closed)
    ));
    let sent = layer.send(&channel, message(json!({"type": "x"}))).await;
    assert!(matches!(sent, Err(LayerError::Closed)));
}

/// A group_add after close fails without starting a new receive loop, and a
/// failed group_add leaves no member behind.
#[tokio::test]
async fn group_add_failures() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let layer = layer(RedisPubSubOptions {
        hosts,
        ..Default::default()
    })
    .await;
    let channel = layer.new_channel("specific.").await.unwrap();
    layer.close().await.unwrap();
    assert!(matches!(
        layer.group_add("g", &channel).await,
        Err(LayerError::Closed)
    ));
    assert!(lock(&layer.inner.state).groups.is_empty());
    for shard in &layer.inner.shards {
        assert!(!shard.running(), "a receive loop is running after close");
    }
}

/// Nothing answers on the port: the subscription fails after its timeout and
/// leaves nothing behind.
#[tokio::test]
async fn unreachable() {
    let layer = RedisPubSubLayer::new(RedisPubSubOptions {
        hosts: vec!["redis://127.0.0.1:1".to_string()],
        subscribe_timeout: Duration::from_millis(300),
        ..Default::default()
    })
    .await
    .unwrap();
    let failed = layer.new_channel("specific.").await;
    assert!(matches!(failed, Err(LayerError::Backend(_))), "{failed:?}");
    assert!(lock(&layer.inner.state).channels.is_empty());
    let sent = layer.send("asgispecific.x", message(json!({"type": "x"}))).await;
    assert!(matches!(sent, Err(LayerError::Backend(_))), "{sent:?}");
}

/// The last member leaving while another joins must not leave the newcomer
/// subscribed in the layer but unsubscribed in Redis.
#[tokio::test(flavor = "multi_thread")]
async fn join_while_last_member_leaves() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let layer = Arc::new(
        layer(RedisPubSubOptions {
            hosts,
            ..Default::default()
        })
        .await,
    );
    let mut rounds = JoinSet::new();
    for i in 0..200 {
        let layer = layer.clone();
        rounds.spawn(async move {
            let group = format!("race{i}");
            let a = layer.new_channel("specific.").await.unwrap();
            let b = layer.new_channel("specific.").await.unwrap();
            layer.group_add(&group, &a).await.unwrap();
            let leave = tokio::spawn({
                let (layer, group) = (layer.clone(), group.clone());
                async move { layer.group_discard(&group, &a).await }
            });
            let join = tokio::spawn({
                let (layer, group, b) = (layer.clone(), group.clone(), b.clone());
                async move { layer.group_add(&group, &b).await }
            });
            leave.await.unwrap().unwrap();
            join.await.unwrap().unwrap();
            layer
                .group_send(&group, message(json!({"type": "x"})))
                .await
                .unwrap();
            timeout(Duration::from_secs(2), layer.receive(&b)).await.is_ok()
        });
    }
    let mut lost = 0;
    while let Some(received) = rounds.join_next().await {
        if !received.unwrap() {
            lost += 1;
        }
    }
    assert_eq!(lost, 0, "of 200 members that joined while the last one left");
}

async fn pubsub_clients(connection: &mut redis::aio::MultiplexedConnection) -> HashSet<String> {
    let list: String = redis::cmd("CLIENT")
        .arg("LIST")
        .arg("TYPE")
        .arg("pubsub")
        .query_async(connection)
        .await
        .unwrap();
    list.lines()
        .filter_map(|line| line.split(' ').find_map(|field| field.strip_prefix("id=")))
        .map(str::to_string)
        .collect()
}

/// When Redis drops the subscription connection, the layer reconnects,
/// resubscribes, reports it, and delivers again.
#[tokio::test]
async fn reconnect() {
    reconnects(false).await;
}

#[tokio::test]
async fn reconnect_sharded() {
    reconnects(true).await;
}

async fn reconnects(sharded: bool) {
    // Exclusive, so the connection that appears below is this layer's.
    let _guard = REDIS.write().await;
    let Some(hosts) = hosts().await else {
        return;
    };
    let mut admin = admin(&hosts[0]).await.unwrap();
    let before = pubsub_clients(&mut admin).await;

    let reconnects = Arc::new(AtomicUsize::new(0));
    let layer = layer(RedisPubSubOptions {
        hosts: hosts[..1].to_vec(),
        sharded,
        on_reconnect: Some(Arc::new({
            let reconnects = reconnects.clone();
            move |_| {
                reconnects.fetch_add(1, Ordering::SeqCst);
            }
        })),
        ..Default::default()
    })
    .await;
    let channel = layer.new_channel("specific.").await.unwrap();
    layer.group_add("survivors", &channel).await.unwrap();

    let ours: Vec<String> = pubsub_clients(&mut admin)
        .await
        .difference(&before)
        .cloned()
        .collect();
    assert!(
        !ours.is_empty(),
        "the layer's subscription connection is not listed"
    );
    for id in ours {
        redis::cmd("CLIENT")
            .arg("KILL")
            .arg("ID")
            .arg(id)
            .exec_async(&mut admin)
            .await
            .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    while reconnects.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "no reconnect after the subscription connection was killed"
        );
        sleep(Duration::from_millis(20)).await;
    }
    // Resubscribed: group and direct messages arrive again.
    layer
        .group_send("survivors", message(json!({"type": "group"})))
        .await
        .unwrap();
    assert_eq!(receive(&layer, &channel).await["type"], "group");
    layer
        .send(&channel, message(json!({"type": "direct"})))
        .await
        .unwrap();
    assert_eq!(receive(&layer, &channel).await["type"], "direct");
    // New subscriptions work on the new connection.
    let other = layer.new_channel("specific.").await.unwrap();
    layer.group_add("survivors", &other).await.unwrap();
    layer
        .group_send("survivors", message(json!({"type": "both"})))
        .await
        .unwrap();
    assert_eq!(receive(&layer, &channel).await["type"], "both");
    assert_eq!(receive(&layer, &other).await["type"], "both");
}

/// A server that stops answering without closing the connection is noticed
/// by the keepalive, and the layer delivers again once it is back.
#[tokio::test]
async fn frozen_server() {
    freezes(false).await;
}

#[tokio::test]
async fn frozen_server_sharded() {
    freezes(true).await;
}

async fn freezes(sharded: bool) {
    let _guard = REDIS.write().await;
    let Some(hosts) = hosts().await else {
        return;
    };
    let mut admin = admin(&hosts[0]).await.unwrap();
    let reconnects = Arc::new(AtomicUsize::new(0));
    let layer = layer(RedisPubSubOptions {
        hosts: hosts[..1].to_vec(),
        sharded,
        on_reconnect: Some(Arc::new({
            let reconnects = reconnects.clone();
            move |_| {
                reconnects.fetch_add(1, Ordering::SeqCst);
            }
        })),
        ..Default::default()
    })
    .await;
    let channel = layer.new_channel("specific.").await.unwrap();
    layer.group_add("thawed", &channel).await.unwrap();

    redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(6000)
        .exec_async(&mut admin)
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while reconnects.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the frozen subscription connection was never replaced"
        );
        sleep(Duration::from_millis(20)).await;
    }
    layer
        .group_send("thawed", message(json!({"type": "group"})))
        .await
        .unwrap();
    assert_eq!(receive(&layer, &channel).await["type"], "group");
}

/// Joins wait for Redis side by side: while it does not answer, each fails
/// after its own timeout and not after those before it.
#[tokio::test]
async fn joins_do_not_queue_behind_each_other() {
    let _guard = REDIS.write().await;
    let Some(hosts) = hosts().await else {
        return;
    };
    let mut admin = admin(&hosts[0]).await.unwrap();
    let layer = layer(RedisPubSubOptions {
        hosts: hosts[..1].to_vec(),
        subscribe_timeout: Duration::from_secs(1),
        ..Default::default()
    })
    .await;
    let channel = layer.new_channel("specific.").await.unwrap();
    redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(4000)
        .exec_async(&mut admin)
        .await
        .unwrap();
    let started = Instant::now();
    let joins = ["one", "two", "three", "four"].map(|group| layer.group_add(group, &channel));
    for joined in futures_util::future::join_all(joins).await {
        assert!(matches!(joined, Err(LayerError::Backend(_))), "{joined:?}");
    }
    assert!(
        started.elapsed() < Duration::from_millis(2500),
        "four joins took {:?}",
        started.elapsed()
    );
    sleep(Duration::from_secs(4)).await;
}
