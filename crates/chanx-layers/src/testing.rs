//! The suite every channel layer backend passes, built-in or third-party:
//!
//! ```
//! # use std::sync::Arc;
//! # use chanx_layers::{InMemoryLayer, Layer};
//! # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
//! chanx_layers::testing::run(|| async { Arc::new(InMemoryLayer::new()) as Arc<dyn Layer> }).await;
//! # });
//! ```

use std::collections::HashSet;
use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

use crate::{Layer, LayerError, Message, Result, int, valid_channel_name};

/// Bounds every receive the suite waits on.
pub const TIMEOUT: Duration = Duration::from_secs(3);

const QUIET: Duration = Duration::from_millis(150);

/// Runs the conformance suite. `factory` returns a fresh, empty layer for each
/// case; the suite closes it. A failed check panics, naming its case.
pub async fn run<F, Fut>(factory: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = Arc<dyn Layer>>,
{
    macro_rules! cases {
        ($($case:ident),*) => {$(
            let suite = Suite { layer: factory().await, case: stringify!($case) };
            suite.$case().await;
            let closed = suite.layer.close().await;
            suite.ok("close", closed);
        )*};
    }
    cases!(
        new_channel,
        send_receive,
        order,
        receive_canceled,
        groups,
        group_discard,
        delete_channel,
        group_send_empty,
        values,
        isolation,
        invalid_names,
        concurrent,
        flush
    );
}

fn message(value: Value) -> Message {
    match value {
        Value::Object(map) => map,
        other => panic!("layer suite: {other} is not an object"),
    }
}

struct Suite {
    layer: Arc<dyn Layer>,
    case: &'static str,
}

impl Suite {
    fn fail(&self, reason: impl Display) -> ! {
        panic!("layer suite: {}: {reason}", self.case)
    }

    fn ok<T>(&self, what: impl Display, result: Result<T>) -> T {
        result.unwrap_or_else(|error| self.fail(format_args!("{what}: {error}")))
    }

    async fn channel(&self) -> String {
        match timeout(TIMEOUT, self.layer.new_channel("specific.")).await {
            Ok(result) => self.ok("new_channel", result),
            Err(_) => self.fail("new_channel timed out"),
        }
    }

    async fn receive(&self, channel: &str) -> Message {
        match timeout(TIMEOUT, self.layer.receive(channel)).await {
            Ok(result) => self.ok(format_args!("receive({channel})"), result),
            Err(_) => self.fail(format_args!(
                "receive({channel}) got nothing within {TIMEOUT:?}"
            )),
        }
    }

    async fn expect_nothing(&self, channel: &str) {
        if let Ok(Ok(got)) = timeout(QUIET, self.layer.receive(channel)).await {
            self.fail(format_args!(
                "receive({channel}) = {}, want nothing",
                Value::Object(got)
            ));
        }
    }

    async fn send(&self, channel: &str, value: Value) {
        self.ok("send", self.layer.send(channel, message(value)).await);
    }

    async fn group_add(&self, group: &str, channel: &str) {
        let added = self.layer.group_add(group, channel).await;
        self.ok(format_args!("group_add({group})"), added);
    }

    async fn group_send(&self, group: &str, value: Value) {
        let sent = self.layer.group_send(group, message(value)).await;
        self.ok(format_args!("group_send({group})"), sent);
    }

    fn expect(&self, got: &Message, key: &str, want: Value) {
        if got.get(key) != Some(&want) {
            self.fail(format_args!(
                "got {}, want {key} = {want}",
                Value::Object(got.clone())
            ));
        }
    }

    async fn new_channel(&self) {
        let (a, b) = (self.channel().await, self.channel().await);
        if a == b {
            self.fail(format_args!("two channels named {a:?}"));
        }
        for channel in [&a, &b] {
            if !channel.contains("specific.") {
                self.fail(format_args!(
                    "channel {channel:?} does not carry its prefix"
                ));
            }
            self.ok("channel name", valid_channel_name(channel));
        }
    }

    async fn send_receive(&self) {
        let channel = self.channel().await;
        self.send(&channel, json!({"type": "test.message", "text": "hi"}))
            .await;
        let got = self.receive(&channel).await;
        self.expect(&got, "type", json!("test.message"));
        self.expect(&got, "text", json!("hi"));
    }

    async fn order(&self) {
        let channel = self.channel().await;
        self.group_add("order", &channel).await;
        for n in 0..10 {
            self.group_send("order", json!({"type": "n", "n": n})).await;
        }
        for n in 0..10 {
            let got = self.receive(&channel).await;
            if got.get("n").and_then(int) != Some(n) {
                self.fail(format_args!("message {n}: got {}", Value::Object(got)));
            }
        }
    }

    async fn receive_canceled(&self) {
        let channel = self.channel().await;
        let waited = timeout(Duration::from_millis(50), self.layer.receive(&channel)).await;
        if let Ok(result) = waited {
            self.fail(format_args!(
                "receive on an empty channel returned {result:?}"
            ));
        }
        // The channel still works after a dropped receive.
        self.send(&channel, json!({"type": "after"})).await;
        let got = self.receive(&channel).await;
        self.expect(&got, "type", json!("after"));
    }

    async fn groups(&self) {
        let (a, b, c) = (
            self.channel().await,
            self.channel().await,
            self.channel().await,
        );
        for channel in [&a, &b] {
            self.group_add("room.lobby", channel).await;
        }
        self.group_add("room.other", &c).await;
        self.group_send("room.lobby", json!({"type": "chat", "text": "hi"}))
            .await;
        for channel in [&a, &b] {
            let got = self.receive(channel).await;
            self.expect(&got, "text", json!("hi"));
        }
        self.expect_nothing(&c).await;
    }

    async fn group_discard(&self) {
        let (a, b) = (self.channel().await, self.channel().await);
        for channel in [&a, &b] {
            self.group_add("g", channel).await;
        }
        // Discarding twice, or from a group never joined, is not an error.
        for group in ["g", "g", "never"] {
            let discarded = self.layer.group_discard(group, &a).await;
            self.ok(format_args!("group_discard({group})"), discarded);
        }
        self.group_send("g", json!({"type": "x"})).await;
        self.receive(&b).await;
        self.expect_nothing(&a).await;
    }

    async fn delete_channel(&self) {
        let (a, b) = (self.channel().await, self.channel().await);
        for group in ["g1", "g2"] {
            for channel in [&a, &b] {
                self.group_add(group, channel).await;
            }
        }
        self.ok("delete_channel", self.layer.delete_channel(&a).await);
        for group in ["g1", "g2"] {
            self.group_send(group, json!({"type": group})).await;
            let got = self.receive(&b).await;
            self.expect(&got, "type", json!(group));
        }
    }

    async fn group_send_empty(&self) {
        self.group_send("nobody.here", json!({"type": "x"})).await;
    }

    /// Pins the value types receivers see, the same for every backend, so
    /// code never relies on a type one backend cannot produce.
    async fn values(&self) {
        let channel = self.channel().await;
        let sent = json!({
            "type": "values",
            "int": 7,
            "big": 1u64 << 40,
            "neg": -3,
            "float": 2.0,
            "frac": 1.5,
            "str": "h\u{e9}llo \u{2713}",
            "bool": true,
            "none": null,
            "list": [1, "a", [2.5]],
            "nested": {"seq": 3, "inner": {"ok": false}},
            "empty": {},
            "strings": ["x", "y"],
        });
        self.send(&channel, sent.clone()).await;
        let got = Value::Object(self.receive(&channel).await);
        if let Some(difference) = compare("", &got, &sent) {
            self.fail(difference);
        }
    }

    async fn isolation(&self) {
        let (a, b) = (self.channel().await, self.channel().await);
        for channel in [&a, &b] {
            self.group_add("iso", channel).await;
        }
        self.group_send("iso", json!({"type": "x", "data": {"n": 1}}))
            .await;
        // A receiver mutating its copy.
        let mut first = self.receive(&a).await;
        first["data"]["n"] = json!(42);
        let second = self.receive(&b).await;
        if int(&second["data"]["n"]) != Some(1) {
            self.fail(format_args!(
                "receivers share state: got {}",
                Value::Object(second)
            ));
        }
    }

    async fn invalid_names(&self) {
        let channel = self.channel().await;
        let long = "g".repeat(100);
        for group in ["has space", "\u{e9}moji", long.as_str(), ""] {
            let added = self.layer.group_add(group, &channel).await;
            self.invalid(format_args!("group_add({group:?})"), added);
            let sent = self
                .layer
                .group_send(group, message(json!({"type": "x"})))
                .await;
            self.invalid(format_args!("group_send({group:?})"), sent);
        }
        let sent = self
            .layer
            .send("bad name", message(json!({"type": "x"})))
            .await;
        self.invalid("send to a bad name", sent);
    }

    fn invalid(&self, what: impl Display, result: Result<()>) {
        if !matches!(result, Err(LayerError::InvalidName(_))) {
            self.fail(format_args!("{what} = {result:?}, want InvalidName"));
        }
    }

    async fn concurrent(&self) {
        const MEMBERS: usize = 5;
        const MESSAGES: i64 = 20;
        let mut channels = Vec::new();
        for _ in 0..MEMBERS {
            let channel = self.channel().await;
            self.group_add("busy", &channel).await;
            channels.push(channel);
        }
        let mut senders = JoinSet::new();
        for n in 0..MESSAGES {
            let layer = self.layer.clone();
            senders.spawn(async move {
                layer
                    .group_send("busy", message(json!({"type": "n", "n": n})))
                    .await
            });
        }
        while let Some(sent) = senders.join_next().await {
            match sent {
                Ok(result) => self.ok("group_send(busy)", result),
                Err(error) => self.fail(format_args!("sender task: {error}")),
            }
        }
        for channel in &channels {
            let mut seen = HashSet::new();
            for _ in 0..MESSAGES {
                seen.insert(self.receive(channel).await.get("n").and_then(int));
            }
            if seen.len() != MESSAGES as usize {
                self.fail(format_args!(
                    "{channel} saw {} distinct messages, want {MESSAGES}",
                    seen.len()
                ));
            }
        }
    }

    /// Groups are gone and pending messages dropped; channels stay usable.
    async fn flush(&self) {
        let channel = self.channel().await;
        self.group_add("flushed", &channel).await;
        self.send(&channel, json!({"type": "pending"})).await;
        // Let a networked layer deliver it first.
        sleep(Duration::from_millis(50)).await;
        self.ok("flush", self.layer.flush().await);
        self.group_send("flushed", json!({"type": "after"})).await;
        self.expect_nothing(&channel).await;
        self.send(&channel, json!({"type": "direct"})).await;
        let got = self.receive(&channel).await;
        self.expect(&got, "type", json!("direct"));
    }
}

/// Compares decoded values keeping ints and floats distinct.
fn compare(path: &str, got: &Value, want: &Value) -> Option<String> {
    match (got, want) {
        (Value::Object(g), Value::Object(w)) => {
            if g.len() != w.len() {
                return Some(format!(
                    "{path}: got {} keys in {got}, want {}",
                    g.len(),
                    w.len()
                ));
            }
            w.iter().find_map(|(key, value)| {
                compare(
                    &format!("{path}.{key}"),
                    g.get(key).unwrap_or(&Value::Null),
                    value,
                )
            })
        }
        (Value::Array(g), Value::Array(w)) if g.len() == w.len() => g
            .iter()
            .zip(w)
            .enumerate()
            .find_map(|(i, (g, w))| compare(&format!("{path}[{i}]"), g, w)),
        _ if got == want => None,
        _ => Some(format!("{path}: got {got}, want {want}")),
    }
}
