use std::time::Instant;

use redis::aio::MultiplexedConnection;
use serde_json::json;
use tokio::time::timeout;

use super::*;
use crate::int;
use crate::redis::tests::{admin, message, shared, unique_prefix};
use crate::serializer::Format;

const WAIT: Duration = Duration::from_secs(3);

async fn layer(options: RedisQueueOptions) -> RedisQueueLayer {
    let prefix = if options.prefix == "asgi" {
        unique_prefix()
    } else {
        options.prefix
    };
    RedisQueueLayer::new(RedisQueueOptions { prefix, ..options })
        .await
        .unwrap()
}

async fn receive(layer: &RedisQueueLayer, channel: &str) -> Message {
    timeout(WAIT, layer.receive(channel))
        .await
        .expect("a message in time")
        .unwrap()
}

/// A channel of a process that does not exist: what is sent to it stays in Redis.
fn foreign(name: &str) -> String {
    format!("specific.{}!{name}", random_suffix())
}

async fn members(connection: &mut MultiplexedConnection, key: &str) -> Vec<(Vec<u8>, f64)> {
    redis::cmd("ZRANGE")
        .arg(key)
        .arg(0)
        .arg(-1)
        .arg("WITHSCORES")
        .query_async(connection)
        .await
        .unwrap()
}

async fn add(connection: &mut MultiplexedConnection, key: &str, score: f64, member: &[u8]) {
    redis::cmd("ZADD")
        .arg(key)
        .arg(score)
        .arg(member)
        .exec_async(connection)
        .await
        .unwrap();
}

/// What Python puts in a sorted set: 12 random bytes, then msgpack.
fn payload(value: serde_json::Value) -> Vec<u8> {
    let mut data = rand::random::<[u8; 12]>().to_vec();
    data.extend(MsgPackFormat.marshal(&message(value)).unwrap());
    data
}

#[test]
fn globs() {
    for (pattern, name, want) in [
        ("*", "", true),
        ("*", "anything", true),
        ("http.request", "http.request", true),
        ("http.request", "http.requests", false),
        ("http.*", "http.request", true),
        ("http.*", "websocket.send", false),
        ("*.send!*", "websocket.send!abc", true),
        ("a?c", "abc", true),
        ("a?c", "ac", false),
        ("[ab]x", "bx", true),
        ("[ab]x", "cx", false),
        ("[!ab]x", "cx", true),
        ("[!ab]x", "ax", false),
        ("[a-c]1", "b1", true),
        ("[a-c]1", "d1", false),
        ("[]]", "]", true),
        ("[x", "[x", true),
        ("[x", "x", false),
    ] {
        assert_eq!(
            glob(pattern.as_bytes(), name.as_bytes()),
            want,
            "glob({pattern:?}, {name:?})"
        );
    }
}

#[tokio::test]
async fn options() {
    let empty = RedisQueueOptions {
        hosts: Vec::new(),
        prefix: String::new(),
        expiry: Duration::ZERO,
        group_expiry: Duration::ZERO,
        capacity: 0,
        serializer_format: String::new(),
        random_prefix_length: 0,
        channel_capacity: vec![("http.*".to_string(), 7), ("http.request".to_string(), 9)],
        ..Default::default()
    };
    let layer = RedisQueueLayer::new(empty).await.unwrap();
    let inner = &layer.inner;
    assert_eq!(
        (
            inner.prefix.as_str(),
            inner.expiry,
            inner.group_expiry,
            inner.capacity
        ),
        ("asgi", 60, 86400, 100)
    );
    assert_eq!(inner.group_key("room.lobby"), "asgi:group:room.lobby");
    assert_eq!(inner.capacity_of("http.request"), 7);
    assert_eq!(inner.capacity_of("specific.abc!def"), 100);
    assert_eq!(non_local_name("specific.abc!def"), "specific.abc!");
    assert_eq!(non_local_name("tasks"), "tasks");
    for (format, host) in [("xml", "redis://localhost:1"), ("json", "not a url")] {
        let bad = RedisQueueOptions {
            serializer_format: format.to_string(),
            hosts: vec![host.to_string()],
            ..Default::default()
        };
        assert!(matches!(
            RedisQueueLayer::new(bad).await,
            Err(LayerError::Backend(_))
        ));
    }
}

async fn suite(options: impl Fn(Vec<String>) -> RedisQueueOptions) {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    crate::testing::run(|| async { Arc::new(layer(options(hosts.clone())).await) as Arc<dyn Layer> }).await;
}

#[tokio::test]
async fn suite_msgpack_one_shard() {
    suite(|hosts| RedisQueueOptions {
        hosts: hosts[..1].to_vec(),
        ..Default::default()
    })
    .await;
}

#[tokio::test]
async fn suite_msgpack_two_shards() {
    suite(|hosts| RedisQueueOptions {
        hosts,
        ..Default::default()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn suite_json_fernet() {
    suite(|hosts| RedisQueueOptions {
        hosts,
        serializer_format: "json".to_string(),
        symmetric_encryption_keys: vec!["k1".to_string(), "k0".to_string()],
        ..Default::default()
    })
    .await;
}

#[tokio::test]
async fn suite_ready_clients() {
    suite(|hosts| RedisQueueOptions {
        hosts: vec!["redis://ignored.invalid:1".to_string()],
        clients: hosts
            .iter()
            .map(|host| redis::Client::open(host.as_str()).unwrap().into())
            .collect(),
        ..Default::default()
    })
    .await;
}

/// The keys, members and scores other implementations find in Redis, and what
/// they leave there for this one.
#[tokio::test]
async fn wire_format() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let prefix = unique_prefix();
    let layer = layer(RedisQueueOptions {
        hosts: hosts.clone(),
        prefix: prefix.clone(),
        expiry: Duration::from_secs(30),
        group_expiry: Duration::from_secs(600),
        ..Default::default()
    })
    .await;
    let channel = layer.new_channel("specific.").await.unwrap();
    let (shared_name, suffix) = channel.split_once('!').unwrap();
    assert_eq!(shared_name, format!("specific.{}", layer.inner.client_prefix));
    assert_eq!((layer.inner.client_prefix.len(), suffix.len()), (32, 32));

    // A message for a process-local channel waits in the key the whole process
    // shares, on the shard its non-local name hashes to, naming its channel.
    let target = foreign("one");
    let shared_key = format!("{prefix}{}", non_local_name(&target));
    let mut shard = admin(&hosts[consistent_hash(non_local_name(&target), hosts.len())])
        .await
        .unwrap();
    let sent = message(json!({"type": "chat", "n": 4, "f": 2.0}));
    let before = unix_now();
    layer.send(&target, sent.clone()).await.unwrap();
    let stored = members(&mut shard, &shared_key).await;
    assert_eq!(stored.len(), 1);
    let (data, score) = &stored[0];
    let mut want = sent.clone();
    want.insert(ASGI_CHANNEL.to_string(), json!(target));
    assert_eq!(data[12..], MsgPackFormat.marshal(&want).unwrap());
    assert!((before..=unix_now()).contains(score), "score {score}");
    let ttl: i64 = redis::cmd("TTL")
        .arg(&shared_key)
        .query_async(&mut shard)
        .await
        .unwrap();
    assert!((1..=30).contains(&ttl), "ttl {ttl}");

    // A group is a sorted set of its members, on the shard the group name hashes to.
    let other = foreign("two");
    let mut group_shard = admin(&hosts[consistent_hash("room.lobby", hosts.len())])
        .await
        .unwrap();
    for member in [&target, &other, &channel] {
        layer.group_add("room.lobby", member).await.unwrap();
    }
    let group_key = format!("{prefix}:group:room.lobby");
    let joined = members(&mut group_shard, &group_key).await;
    let names: Vec<&[u8]> = joined.iter().map(|(name, _)| name.as_slice()).collect();
    assert_eq!(names, [target.as_bytes(), other.as_bytes(), channel.as_bytes()]);
    let ttl: i64 = redis::cmd("TTL")
        .arg(&group_key)
        .query_async(&mut group_shard)
        .await
        .unwrap();
    assert!((1..=600).contains(&ttl), "ttl {ttl}");

    // A group message is stored once per process, naming every member there.
    layer.group_send("room.lobby", sent.clone()).await.unwrap();
    let other_key = format!("{prefix}{}", non_local_name(&other));
    let mut other_shard = admin(&hosts[consistent_hash(non_local_name(&other), hosts.len())])
        .await
        .unwrap();
    let stored = members(&mut other_shard, &other_key).await;
    assert_eq!(stored.len(), 1);
    want.insert(ASGI_CHANNEL.to_string(), json!([other]));
    assert_eq!(stored[0].0[12..], MsgPackFormat.marshal(&want).unwrap());
    assert_eq!(receive(&layer, &channel).await, sent);

    // Bytes Python stored reach the channels they name, from any shard: Python
    // picks the shard of a direct send by the full channel name.
    let key = format!("{prefix}{}", non_local_name(&channel));
    for host in &hosts {
        let mut connection = admin(host).await.unwrap();
        let direct = payload(json!({"type": "direct", ASGI_CHANNEL: channel}));
        add(&mut connection, &key, unix_now(), &direct).await;
        assert_eq!(
            receive(&layer, &channel).await,
            message(json!({"type": "direct"}))
        );
        let grouped = payload(json!({"type": "grouped", ASGI_CHANNEL: [channel, "specific.gone!x"]}));
        add(&mut connection, &key, unix_now(), &grouped).await;
        assert_eq!(
            receive(&layer, &channel).await,
            message(json!({"type": "grouped"}))
        );
    }
    layer.flush().await.unwrap();
    assert!(members(&mut group_shard, &group_key).await.is_empty());
    assert!(members(&mut shard, &shared_key).await.is_empty());
}

#[tokio::test]
async fn capacity() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let layer = layer(RedisQueueOptions {
        hosts: hosts[..1].to_vec(),
        capacity: 2,
        channel_capacity: vec![("roomy.*".to_string(), 4)],
        ..Default::default()
    })
    .await;
    let mut connection = admin(&hosts[0]).await.unwrap();
    let (small, roomy) = (foreign("a"), format!("roomy.{}!a", random_suffix()));
    for group in ["g", "g2"] {
        layer.group_add(group, &small).await.unwrap();
    }
    layer.group_add("g", &roomy).await.unwrap();
    let x = || message(json!({"type": "x"}));
    for _ in 0..2 {
        layer.send(&small, x()).await.unwrap();
    }
    assert!(matches!(
        layer.send(&small, x()).await,
        Err(LayerError::ChannelFull)
    ));
    // A group_send skips the full channel and reaches the others.
    for _ in 0..5 {
        layer.group_send("g", x()).await.unwrap();
    }
    let prefix = &layer.inner.prefix;
    let stored = |channel: &str| format!("{prefix}{}", non_local_name(channel));
    assert_eq!(members(&mut connection, &stored(&small)).await.len(), 2);
    assert_eq!(members(&mut connection, &stored(&roomy)).await.len(), 4);
    assert!(matches!(
        layer.send(&roomy, x()).await,
        Err(LayerError::ChannelFull)
    ));
    layer.flush().await.unwrap();
}

/// Messages older than `expiry` and members older than `group_expiry` are
/// dropped by the next send.
#[tokio::test]
async fn expiry() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let layer = layer(RedisQueueOptions {
        hosts: hosts[..1].to_vec(),
        expiry: Duration::from_secs(10),
        group_expiry: Duration::from_secs(100),
        ..Default::default()
    })
    .await;
    let mut connection = admin(&hosts[0]).await.unwrap();
    let prefix = &layer.inner.prefix;
    let (fresh, stale) = (foreign("fresh"), foreign("stale"));
    let key = format!("{prefix}{}", non_local_name(&fresh));
    add(&mut connection, &key, unix_now() - 12.0, b"old message").await;
    add(&mut connection, &key, unix_now() - 5.0, b"recent message").await;
    layer.send(&fresh, message(json!({"type": "x"}))).await.unwrap();
    let left = members(&mut connection, &key).await;
    assert_eq!(left.len(), 2);
    assert_eq!(left[0].0, b"recent message");

    let group_key = layer.inner.group_key("g");
    add(&mut connection, &group_key, unix_now() - 102.0, stale.as_bytes()).await;
    layer.group_add("g", &fresh).await.unwrap();
    layer
        .group_send("g", message(json!({"type": "x"})))
        .await
        .unwrap();
    let joined = members(&mut connection, &group_key).await;
    assert_eq!(joined.len(), 1);
    assert_eq!(joined[0].0, fresh.as_bytes());
    assert_eq!(members(&mut connection, &key).await.len(), 3);
    let stale_key = format!("{prefix}{}", non_local_name(&stale));
    assert!(members(&mut connection, &stale_key).await.is_empty());
    layer.flush().await.unwrap();
}

/// Two layers sharing Redis act as two processes.
#[tokio::test]
async fn across_processes() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let options = RedisQueueOptions {
        hosts,
        prefix: unique_prefix(),
        ..Default::default()
    };
    let a = layer(options.clone()).await;
    let b = layer(options.clone()).await;
    let (mine, theirs) = (
        a.new_channel("specific.").await.unwrap(),
        b.new_channel("specific.").await.unwrap(),
    );
    // The members are stored in Redis: a process can add a channel of another.
    a.group_add("room", &mine).await.unwrap();
    a.group_add("room", &theirs).await.unwrap();
    b.group_send("room", message(json!({"type": "hi", "n": 1})))
        .await
        .unwrap();
    assert_eq!(receive(&a, &mine).await["type"], "hi");
    assert_eq!(receive(&b, &theirs).await["type"], "hi");
    a.send(&theirs, message(json!({"type": "direct"}))).await.unwrap();
    assert_eq!(receive(&b, &theirs).await["type"], "direct");
    assert!(matches!(a.receive(&theirs).await, Err(LayerError::NotLocal(_))));

    // A message waits for a receiver that is away, unlike on pub/sub.
    for n in 0..3 {
        a.send(&theirs, message(json!({"type": "n", "n": n})))
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    for n in 0..3 {
        assert_eq!(int(&receive(&b, &theirs).await["n"]), Some(n));
    }

    // A key mismatch is a decode error on the receiver, not a crash.
    let c = layer(RedisQueueOptions {
        symmetric_encryption_keys: vec!["other".to_string()],
        ..options
    })
    .await;
    c.send(&theirs, message(json!({"type": "secret"}))).await.unwrap();
    let quiet = timeout(Duration::from_millis(200), b.receive(&theirs)).await;
    assert!(quiet.is_err(), "undecodable message delivered: {quiet:?}");
    a.send(&theirs, message(json!({"type": "still alive"})))
        .await
        .unwrap();
    assert_eq!(receive(&b, &theirs).await["type"], "still alive");
    a.flush().await.unwrap();
}

/// Receives dropped while messages arrive lose none of them.
#[tokio::test(flavor = "multi_thread")]
async fn receive_is_cancel_safe() {
    const MESSAGES: i64 = 60;
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let layer = Arc::new(
        layer(RedisQueueOptions {
            hosts,
            ..Default::default()
        })
        .await,
    );
    let general = format!("tasks.{}", random_suffix());
    for channel in [layer.new_channel("specific.").await.unwrap(), general] {
        let sender = tokio::spawn({
            let (layer, channel) = (layer.clone(), channel.clone());
            async move {
                for n in 0..MESSAGES {
                    layer
                        .send(&channel, message(json!({"type": "n", "n": n})))
                        .await
                        .unwrap();
                }
            }
        });
        let mut seen = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        while seen.len() < MESSAGES as usize {
            assert!(Instant::now() < deadline, "{channel}: got only {seen:?}");
            if let Ok(received) = timeout(Duration::from_micros(300), layer.receive(&channel)).await {
                seen.push(int(&received.unwrap()["n"]).unwrap());
            }
        }
        sender.await.unwrap();
        seen.sort_unstable();
        assert_eq!(seen, (0..MESSAGES).collect::<Vec<_>>(), "{channel}");
    }
    layer.flush().await.unwrap();
}

/// One `receive` takes one message, also when every shard holds one: the
/// others stay in Redis for the other processes.
#[tokio::test(flavor = "multi_thread")]
async fn a_receive_takes_one_message_from_all_shards() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    if hosts.len() < 2 {
        return;
    }
    let options = RedisQueueOptions {
        hosts,
        prefix: unique_prefix(),
        ..Default::default()
    };
    let sender = layer(options.clone()).await;
    let (first, second) = (layer(options.clone()).await, layer(options).await);
    for round in 0..40 {
        // Sends to a general channel cycle through the shards.
        for n in 0..2 {
            sender
                .send("jobs", message(json!({"type": "job", "round": round, "n": n})))
                .await
                .unwrap();
        }
        let one = receive(&first, "jobs").await;
        let other = receive(&second, "jobs").await;
        assert_eq!((&one["round"], &other["round"]), (&json!(round), &json!(round)));
        assert_ne!(one["n"], other["n"]);
    }
}

/// A channel without "!" is a queue shared by the processes receiving on it.
#[tokio::test(flavor = "multi_thread")]
async fn general_channels() {
    const MESSAGES: i64 = 20;
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let options = RedisQueueOptions {
        hosts: hosts.clone(),
        prefix: unique_prefix(),
        ..Default::default()
    };
    let sender = layer(options.clone()).await;
    let workers = [
        Arc::new(layer(options.clone()).await),
        Arc::new(layer(options.clone()).await),
    ];
    let key = format!("{}tasks", options.prefix);

    // What an interrupted Python receiver left in flight is delivered again.
    let mut connection = admin(&hosts[0]).await.unwrap();
    let left = payload(json!({"type": "in flight"}));
    add(&mut connection, &format!("{key}$inflight"), unix_now(), &left).await;
    assert_eq!(receive(&workers[0], "tasks").await["type"], "in flight");

    for n in 0..MESSAGES {
        sender
            .send("tasks", message(json!({"type": "task", "n": n})))
            .await
            .unwrap();
    }
    let mut receiving = tokio::task::JoinSet::new();
    for worker in &workers {
        let worker = worker.clone();
        receiving.spawn(async move {
            let mut got = Vec::new();
            while let Ok(Ok(task)) = timeout(Duration::from_millis(700), worker.receive("tasks")).await {
                got.push(int(&task["n"]).unwrap());
            }
            got
        });
    }
    let mut all: Vec<i64> = receiving.join_all().await.into_iter().flatten().collect();
    all.sort_unstable();
    assert_eq!(all, (0..MESSAGES).collect::<Vec<_>>());

    // A deleted general channel stops reading: the message stays for the others.
    for worker in &workers {
        worker.delete_channel("tasks").await.unwrap();
    }
    sender
        .send("tasks", message(json!({"type": "later"})))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stored = members(&mut connection, &key).await.len()
        + members(&mut admin(&hosts[hosts.len() - 1]).await.unwrap(), &key)
            .await
            .len();
    assert!(stored >= 1, "the message was taken by a deleted channel");
    assert_eq!(receive(&workers[1], "tasks").await["type"], "later");
    sender.flush().await.unwrap();
}

/// A local channel nobody reads keeps its newest messages.
#[tokio::test]
async fn overflow() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let dropped = Arc::new(AtomicUsize::new(0));
    let layer = layer(RedisQueueOptions {
        hosts,
        capacity: 2,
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
        // Lets the reader take it, so the key itself is never full.
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(dropped.load(Ordering::SeqCst), 3);
    for n in 3..5 {
        assert_eq!(int(&receive(&layer, &channel).await["n"]), Some(n));
    }
}

#[tokio::test]
async fn closed_and_deleted() {
    let Some((_guard, hosts)) = shared().await else {
        return;
    };
    let layer = Arc::new(
        layer(RedisQueueOptions {
            hosts,
            ..Default::default()
        })
        .await,
    );
    let reserved = message(json!({"type": "x", ASGI_CHANNEL: "specific.a!b"}));
    assert!(matches!(
        layer.send("tasks", reserved.clone()).await,
        Err(LayerError::Backend(_))
    ));
    assert!(matches!(
        layer.group_send("g", reserved).await,
        Err(LayerError::Backend(_))
    ));
    assert!(matches!(
        layer.receive("specific.other!channel").await,
        Err(LayerError::NotLocal(_))
    ));

    // Deleting a channel ends its pending receive and its memberships.
    let channel = layer.new_channel("specific.").await.unwrap();
    layer.group_add("g", &channel).await.unwrap();
    let pending = tokio::spawn({
        let (layer, channel) = (layer.clone(), channel.clone());
        async move { layer.receive(&channel).await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    layer.delete_channel(&channel).await.unwrap();
    assert!(matches!(pending.await.unwrap(), Err(LayerError::NotLocal(_))));
    let group_key = layer.inner.group_key("g");
    let mut connection = admin(&layer_host(&layer, "g").await).await.unwrap();
    assert!(members(&mut connection, &group_key).await.is_empty());

    // Closing ends the others.
    let channel = layer.new_channel("specific.").await.unwrap();
    let pending: Vec<_> = [channel.as_str(), "tasks"]
        .into_iter()
        .map(|channel| {
            let (layer, channel) = (layer.clone(), channel.to_string());
            tokio::spawn(async move { layer.receive(&channel).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(20)).await;
    layer.close().await.unwrap();
    layer.close().await.unwrap();
    for pending in pending {
        assert!(matches!(pending.await.unwrap(), Err(LayerError::Closed)));
    }
    assert!(lock(&layer.inner.state).readers.is_empty());
    for channel in [channel.as_str(), "tasks"] {
        assert!(matches!(layer.receive(channel).await, Err(LayerError::Closed)));
        let sent = layer.send(channel, message(json!({"type": "x"}))).await;
        assert!(matches!(sent, Err(LayerError::Closed)), "{sent:?}");
    }
    assert!(matches!(
        layer.new_channel("specific.").await,
        Err(LayerError::Closed)
    ));
    assert!(matches!(
        layer.group_add("g", &channel).await,
        Err(LayerError::Closed)
    ));
}

/// The host of the shard a group lives on.
async fn layer_host(layer: &RedisQueueLayer, group: &str) -> String {
    let (_guard, hosts) = shared().await.unwrap();
    hosts[consistent_hash(group, layer.inner.shards.len())].clone()
}

/// Nothing answers on the port: sends fail, and nothing blocks.
#[tokio::test]
async fn unreachable() {
    let layer = RedisQueueLayer::new(RedisQueueOptions {
        hosts: vec!["redis://127.0.0.1:1".to_string()],
        ..Default::default()
    })
    .await
    .unwrap();
    let channel = layer.new_channel("specific.").await.unwrap();
    let sent = layer.send(&channel, message(json!({"type": "x"}))).await;
    assert!(matches!(sent, Err(LayerError::Backend(_))), "{sent:?}");
    let joined = layer.group_add("g", &channel).await;
    assert!(matches!(joined, Err(LayerError::Backend(_))), "{joined:?}");
    let quiet = timeout(Duration::from_millis(100), layer.receive(&channel)).await;
    assert!(quiet.is_err(), "{quiet:?}");
    layer.close().await.unwrap();
}
