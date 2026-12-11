//! A channel layer: named channels, groups and fan-out across processes, with
//! the operations of Django Channels' layers.
//!
//! The crate never depends on chanx, so it can be used on its own: fan-out
//! between replicas, or a worker pushing to the web tier. The Redis backends
//! (feature `redis`: a pub/sub layer and a queue layer) are wire-compatible
//! with channels_redis and fast-channels, the pub/sub one also with the Go and
//! Node layers, so processes in any language can share one Redis. The features
//! `redis-tls` and `redis-sentinel` add rediss:// hosts and Sentinel.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

pub mod inmemory;
#[cfg(feature = "redis")]
pub mod redis;
pub mod serializer;
#[cfg(feature = "testing")]
pub mod testing;
mod util;
#[cfg(test)]
mod vectors;

pub use inmemory::InMemoryLayer;

/// What travels through a layer: a JSON object.
pub type Message = serde_json::Map<String, serde_json::Value>;

/// Errors of every layer backend.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LayerError {
    #[error("layers: channel full")]
    ChannelFull,
    #[error("layers: invalid channel or group name: {0}")]
    InvalidName(String),
    #[error("layers: channel was not created by this layer: {0}")]
    NotLocal(String),
    #[error("layers: layer closed")]
    Closed,
    #[error("layers: no layer registered under {0:?}")]
    UnknownAlias(String),
    /// Redis, serializer and other backend failures.
    #[error("layers: {0}")]
    Backend(String),
}

pub type Result<T> = std::result::Result<T, LayerError>;

/// The channel layer interface every backend implements.
#[async_trait::async_trait]
pub trait Layer: Send + Sync + 'static {
    /// Creates a channel this process receives on. The name carries `prefix`,
    /// which conventionally ends in "." ("specific.").
    async fn new_channel(&self, prefix: &str) -> Result<String>;
    /// Waits for the next message on a channel created by `new_channel`.
    /// Cancel safe: dropping the future loses no message.
    async fn receive(&self, channel: &str) -> Result<Message>;
    /// Stops receiving on a channel and leaves every group it joined.
    async fn delete_channel(&self, channel: &str) -> Result<()>;
    async fn send(&self, channel: &str, message: Message) -> Result<()>;
    async fn group_add(&self, group: &str, channel: &str) -> Result<()>;
    async fn group_discard(&self, group: &str, channel: &str) -> Result<()>;
    async fn group_send(&self, group: &str, message: Message) -> Result<()>;
    /// Drops every channel and group the layer holds (tests).
    async fn flush(&self) -> Result<()>;
    /// Wakes every pending `receive` with [`LayerError::Closed`].
    async fn close(&self) -> Result<()>;
}

/// The alias of the layer used when none is named.
pub const DEFAULT_ALIAS: &str = "default";

/// Named layers.
#[derive(Clone, Default)]
pub struct Layers {
    layers: BTreeMap<String, Arc<dyn Layer>>,
}

impl Layers {
    pub fn new() -> Self {
        Self::default()
    }

    /// One [`InMemoryLayer`] under "default".
    pub fn in_memory() -> Self {
        Self::new().with(DEFAULT_ALIAS, Arc::new(InMemoryLayer::new()))
    }

    pub fn with(mut self, alias: impl Into<String>, layer: Arc<dyn Layer>) -> Self {
        self.insert(alias, layer);
        self
    }

    pub fn insert(&mut self, alias: impl Into<String>, layer: Arc<dyn Layer>) {
        self.layers.insert(alias.into(), layer);
    }

    /// Returns the layer under `alias`, "default" when it is empty.
    pub fn get(&self, alias: &str) -> Result<Arc<dyn Layer>> {
        let alias = if alias.is_empty() { DEFAULT_ALIAS } else { alias };
        self.layers
            .get(alias)
            .cloned()
            .ok_or_else(|| LayerError::UnknownAlias(alias.to_string()))
    }

    /// Aliases in sorted order.
    pub fn aliases(&self) -> Vec<String> {
        self.layers.keys().cloned().collect()
    }

    /// Closes every layer, reporting all failures.
    pub async fn close(&self) -> Result<()> {
        let mut errors = Vec::new();
        for layer in self.layers.values() {
            if let Err(error) = layer.close().await {
                errors.push(error);
            }
        }
        util::join_errors(errors)
    }
}

impl fmt::Debug for Layers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Layers").field(&self.aliases()).finish()
    }
}

/// Exclusive upper bound on the length of channel and group names.
pub const MAX_NAME_LENGTH: usize = 100;

fn name_chars(part: &str) -> bool {
    part.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Checks that `name` is a group name every backend accepts.
pub fn valid_group_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() >= MAX_NAME_LENGTH || !name_chars(name) {
        return Err(LayerError::InvalidName(format!(
            "group {name:?} must be ASCII letters, digits, '-', '_' or '.', shorter than {MAX_NAME_LENGTH}"
        )));
    }
    Ok(())
}

/// Checks that `name` is a channel name every backend accepts. A "!" marks a
/// process-local channel.
pub fn valid_channel_name(name: &str) -> Result<()> {
    let (head, tail) = name.split_once('!').unwrap_or((name, ""));
    if head.is_empty() || name.len() >= MAX_NAME_LENGTH || !name_chars(head) || !name_chars(tail) {
        return Err(LayerError::InvalidName(format!(
            "channel {name:?} must be ASCII letters, digits, '-', '_', '.' or a single '!', shorter than {MAX_NAME_LENGTH}"
        )));
    }
    Ok(())
}

/// Returns 32 random hex characters for channel names.
pub fn random_suffix() -> String {
    rand::random::<[u8; 16]>()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Reads an integer from a layer message whatever the serializer made of it:
/// an integer in the i64 range, or a float with no fractional part.
pub fn int(value: &serde_json::Value) -> Option<i64> {
    let number = value.as_number()?;
    if let Some(i) = number.as_i64() {
        return Some(i);
    }
    if number.is_u64() {
        return None;
    }
    let f = number.as_f64()?;
    (f == f.trunc() && f.abs() < 9_223_372_036_854_775_808.0).then_some(f as i64)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn int_reads_integers_and_integral_floats() {
        for (value, want) in [
            (json!(5), Some(5)),
            (json!(-2), Some(-2)),
            (json!(7u64), Some(7)),
            (json!(3.0), Some(3)),
            (json!(-4.0), Some(-4)),
            (json!(3.5), None),
            (json!("3"), None),
            (json!(null), None),
            (json!(true), None),
            (json!(1u64 << 63), None),
            (json!(9.3e18), None),
            (json!(i64::MIN), Some(i64::MIN)),
            (json!([1]), None),
        ] {
            assert_eq!(int(&value), want, "int({value})");
        }
    }

    #[test]
    fn names() {
        valid_group_name("room.lobby-1_x").unwrap();
        valid_channel_name("specific.abc!def").unwrap();
        valid_channel_name("specific.abc!").unwrap();
        valid_channel_name(&"x".repeat(99)).unwrap();
        let long = "x".repeat(100);
        for bad in ["", "a b", "a!b", "\u{e9}moji", long.as_str()] {
            assert!(
                matches!(valid_group_name(bad), Err(LayerError::InvalidName(_))),
                "group {bad:?} accepted"
            );
        }
        for bad in ["", "a b", "a!b!c", "!a", "a\n", long.as_str()] {
            assert!(
                matches!(valid_channel_name(bad), Err(LayerError::InvalidName(_))),
                "channel {bad:?} accepted"
            );
        }
    }

    #[test]
    fn random_suffix_is_32_hex_chars() {
        let (a, b) = (random_suffix(), random_suffix());
        assert_eq!(a.len(), 32);
        assert!(
            a.bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert_ne!(a, b);
    }

    #[tokio::test]
    async fn layers_set() {
        assert!(matches!(Layers::new().get(""), Err(LayerError::UnknownAlias(a)) if a == "default"));
        let layers = Layers::in_memory().with("other", Arc::new(InMemoryLayer::new()));
        assert_eq!(layers.aliases(), ["default", "other"]);
        let default = layers.get("").unwrap();
        assert!(Arc::ptr_eq(&default, &layers.get("default").unwrap()));
        assert!(matches!(layers.get("nope"), Err(LayerError::UnknownAlias(a)) if a == "nope"));
        layers.close().await.unwrap();
        assert!(matches!(
            default.new_channel("specific.").await,
            Err(LayerError::Closed)
        ));
    }
}
