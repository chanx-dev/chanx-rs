//! The Redis channel layers, wire-compatible with channels_redis and
//! fast-channels: same names, msgpack or JSON, optional Fernet encryption and
//! the same client-side shard ring, so processes in any language can share
//! one Redis. [`RedisPubSubLayer`] is fire and forget on pub/sub;
//! [`RedisQueueLayer`] keeps messages in Redis until they are read.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

use crate::serializer::{JsonFormat, MessageSerializer, MsgPackFormat, Serializer, SerializerOptions};
use crate::util::{Closed, Either, lock, race};
use crate::{Layer, LayerError, Message, Result, random_suffix, valid_channel_name, valid_group_name};

mod host;
mod queue;
mod shard;
#[cfg(all(test, feature = "testing"))]
mod tests;

/// The `redis` crate the layers are built on, to build a [`RedisHost`] from a
/// client of the same version.
pub use ::redis as driver;
pub use host::RedisHost;
#[cfg(feature = "redis-sentinel")]
pub use host::RedisSentinelOptions;
pub use queue::{RedisQueueLayer, RedisQueueOptions};
use shard::Shard;

/// Called with the local channel that dropped a message.
pub type OverflowHook = Arc<dyn Fn(&str) + Send + Sync>;

/// Called with the index of the shard whose connection came back.
pub type ReconnectHook = Arc<dyn Fn(usize) + Send + Sync>;

/// Configures the pub/sub layer. Empty and zero values mean the default.
#[derive(Clone)]
#[non_exhaustive]
pub struct RedisPubSubOptions {
    /// Redis URLs (redis://, unix://). Their order defines the shard ring and
    /// must match every process sharing it. Default redis://localhost:6379.
    pub hosts: Vec<String>,
    /// Replaces `hosts` when not empty: ready clients, Sentinel masters or
    /// URLs, in ring order.
    pub clients: Vec<RedisHost>,
    /// Starts every Redis channel name. Default "asgi".
    pub prefix: String,
    /// "msgpack" (default) or "json".
    pub serializer_format: String,
    /// Turns on Fernet: the first key encrypts, any key decrypts.
    pub symmetric_encryption_keys: Vec<String>,
    /// Replaces `serializer_format` and `symmetric_encryption_keys`.
    pub serializer: Option<Arc<dyn Serializer>>,
    /// Bounds each local channel's buffer: an overflow drops the message, logs
    /// it and calls `on_overflow`. Default 1024.
    pub buffer_size: usize,
    /// Bounds the wait for Redis to acknowledge a SUBSCRIBE. Default 5s.
    pub subscribe_timeout: Duration,
    /// Uses SSUBSCRIBE and SPUBLISH (sharded pub/sub, Redis 7). Only processes
    /// using this option read these messages.
    pub sharded: bool,
    pub on_overflow: Option<OverflowHook>,
    /// Runs once the shard has resubscribed. Messages published while its
    /// connection was down are lost.
    pub on_reconnect: Option<ReconnectHook>,
}

impl Default for RedisPubSubOptions {
    fn default() -> Self {
        Self {
            hosts: vec!["redis://localhost:6379".to_string()],
            clients: Vec::new(),
            prefix: "asgi".to_string(),
            serializer_format: "msgpack".to_string(),
            symmetric_encryption_keys: Vec::new(),
            serializer: None,
            buffer_size: 1024,
            subscribe_timeout: Duration::from_secs(5),
            sharded: false,
            on_overflow: None,
            on_reconnect: None,
        }
    }
}

impl RedisPubSubOptions {
    /// Sets [`hosts`](Self::hosts).
    pub fn hosts(mut self, hosts: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.hosts = hosts.into_iter().map(Into::into).collect();
        self
    }

    /// Sets [`clients`](Self::clients).
    pub fn clients(mut self, clients: impl IntoIterator<Item = RedisHost>) -> Self {
        self.clients = clients.into_iter().collect();
        self
    }

    /// Sets [`prefix`](Self::prefix).
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    /// Sets [`serializer_format`](Self::serializer_format).
    pub fn serializer_format(mut self, serializer_format: impl Into<String>) -> Self {
        self.serializer_format = serializer_format.into();
        self
    }

    /// Sets [`symmetric_encryption_keys`](Self::symmetric_encryption_keys).
    pub fn symmetric_encryption_keys(
        mut self,
        symmetric_encryption_keys: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.symmetric_encryption_keys = symmetric_encryption_keys.into_iter().map(Into::into).collect();
        self
    }

    /// Sets [`serializer`](Self::serializer).
    pub fn serializer(mut self, serializer: Arc<dyn Serializer>) -> Self {
        self.serializer = Some(serializer);
        self
    }

    /// Sets [`buffer_size`](Self::buffer_size).
    pub fn buffer_size(mut self, buffer_size: usize) -> Self {
        self.buffer_size = buffer_size;
        self
    }

    /// Sets [`subscribe_timeout`](Self::subscribe_timeout).
    pub fn subscribe_timeout(mut self, subscribe_timeout: Duration) -> Self {
        self.subscribe_timeout = subscribe_timeout;
        self
    }

    /// Sets [`sharded`](Self::sharded).
    pub fn sharded(mut self, sharded: bool) -> Self {
        self.sharded = sharded;
        self
    }

    /// Sets [`on_overflow`](Self::on_overflow).
    pub fn on_overflow(mut self, on_overflow: OverflowHook) -> Self {
        self.on_overflow = Some(on_overflow);
        self
    }

    /// Sets [`on_reconnect`](Self::on_reconnect).
    pub fn on_reconnect(mut self, on_reconnect: ReconnectHook) -> Self {
        self.on_reconnect = Some(on_reconnect);
        self
    }
}

impl fmt::Debug for RedisPubSubOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Hosts can carry passwords and the keys are secrets.
        f.debug_struct("RedisPubSubOptions")
            .field("hosts", &self.hosts.len())
            .field("clients", &self.clients.len())
            .field("prefix", &self.prefix)
            .field("serializer_format", &self.serializer_format)
            .field("encrypted", &!self.symmetric_encryption_keys.is_empty())
            .field("buffer_size", &self.buffer_size)
            .field("subscribe_timeout", &self.subscribe_timeout)
            .field("sharded", &self.sharded)
            .finish_non_exhaustive()
    }
}

/// Maps a name onto the shard ring: crc32 to 0..4095, scaled onto the hosts, as
/// channels_redis does.
pub fn consistent_hash(name: &str, ring_size: usize) -> usize {
    if ring_size == 1 {
        return 0;
    }
    let big = crc32fast::hash(name.as_bytes()) & 0xFFF;
    (f64::from(big) / (4096.0 / ring_size as f64)) as usize
}

fn backend(cause: impl fmt::Display) -> LayerError {
    LayerError::Backend(format!("redis layer: {cause}"))
}

/// A local channel's bounded buffer.
struct Buffer {
    state: Mutex<BufferState>,
    /// Holds one permit: a pending message or a deleted channel.
    wake: Notify,
    capacity: usize,
}

#[derive(Default)]
struct BufferState {
    items: VecDeque<Message>,
    deleted: bool,
}

impl Buffer {
    fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::default(),
            wake: Notify::new(),
            capacity,
        }
    }

    /// Returns false when the buffer is full.
    fn push(&self, message: Message) -> bool {
        let mut state = lock(&self.state);
        if state.items.len() >= self.capacity {
            return false;
        }
        state.items.push_back(message);
        self.wake.notify_one();
        true
    }

    /// Waits for a message. None once the channel is deleted.
    async fn pop(&self) -> Option<Message> {
        loop {
            {
                let mut state = lock(&self.state);
                if state.deleted {
                    self.wake.notify_one();
                    return None;
                }
                if let Some(message) = state.items.pop_front() {
                    if !state.items.is_empty() {
                        self.wake.notify_one();
                    }
                    return Some(message);
                }
            }
            self.wake.notified().await;
        }
    }

    /// Makes room by dropping the oldest message. Returns true when it did.
    fn push_evicting(&self, message: Message) -> bool {
        let mut state = lock(&self.state);
        let evicted = state.items.len() >= self.capacity && state.items.pop_front().is_some();
        state.items.push_back(message);
        self.wake.notify_one();
        evicted
    }

    fn len(&self) -> usize {
        lock(&self.state).items.len()
    }

    fn clear(&self) {
        lock(&self.state).items.clear();
    }

    fn delete(&self) {
        let mut state = lock(&self.state);
        state.deleted = true;
        state.items.clear();
        self.wake.notify_one();
    }
}

#[derive(Default)]
struct State {
    channels: HashMap<String, Arc<Buffer>>,
    /// Redis channel of a group -> local members
    groups: HashMap<String, HashSet<String>>,
}

struct Inner {
    prefix: String,
    buffer_size: usize,
    subscribe_timeout: Duration,
    serializer: Arc<dyn Serializer>,
    on_overflow: Option<OverflowHook>,
    on_reconnect: Option<ReconnectHook>,
    shards: Vec<Arc<Shard>>,
    /// Serializes group joins and leaves with their SUBSCRIBE and UNSUBSCRIBE,
    /// so a leave cannot unsubscribe a group another member just joined. Not a
    /// hot path: only connects, disconnects and topic changes.
    membership: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    closed: Closed,
}

impl Inner {
    fn shard_for(&self, name: &str) -> &Arc<Shard> {
        &self.shards[consistent_hash(name, self.shards.len())]
    }

    fn group_channel(&self, group: &str) -> String {
        format!("{}__group__{group}", self.prefix)
    }

    /// Hands a Redis message to the local channel or to every local member of
    /// the group, each getting its own copy.
    fn deliver(&self, name: &str, data: &[u8]) {
        let targets: Vec<(String, Arc<Buffer>)> = {
            let state = lock(&self.state);
            match state.channels.get(name) {
                Some(buffer) => vec![(name.to_string(), buffer.clone())],
                None => state
                    .groups
                    .get(name)
                    .into_iter()
                    .flatten()
                    .filter_map(|member| Some((member.clone(), state.channels.get(member)?.clone())))
                    .collect(),
            }
        };
        if targets.is_empty() {
            return;
        }
        let message = match self.serializer.deserialize(data) {
            Ok(message) => message,
            Err(error) => {
                tracing::error!(channel = name, %error, "redis layer: cannot decode message");
                return;
            }
        };
        for (channel, buffer) in targets {
            if !buffer.push(message.clone()) {
                tracing::warn!(
                    channel,
                    buffer = self.buffer_size,
                    "redis layer: channel buffer full, message dropped"
                );
                if let Some(on_overflow) = &self.on_overflow {
                    on_overflow(&channel);
                }
            }
        }
    }

    /// Returns false when it was shut down already.
    fn shutdown(&self) -> bool {
        if !self.closed.close() {
            return false;
        }
        for shard in &self.shards {
            shard.close();
        }
        true
    }
}

/// The Redis pub/sub channel layer: fire and forget, nothing persisted, group
/// membership local to each process.
pub struct RedisPubSubLayer {
    inner: Arc<Inner>,
}

impl RedisPubSubLayer {
    /// Builds the layer. It must be called inside a tokio runtime and does not
    /// connect until first used.
    pub async fn new(options: RedisPubSubOptions) -> Result<Self> {
        let defaults = RedisPubSubOptions::default();
        let serializer = match options.serializer {
            Some(serializer) => serializer,
            None => {
                let keys = options.symmetric_encryption_keys;
                let options = match options.serializer_format.as_str() {
                    "" | "msgpack" => SerializerOptions {
                        format: Arc::new(MsgPackFormat),
                        symmetric_encryption_keys: keys,
                        ..Default::default()
                    },
                    "json" => SerializerOptions {
                        format: Arc::new(JsonFormat),
                        symmetric_encryption_keys: keys,
                        ..Default::default()
                    },
                    other => return Err(backend(format!("unknown serializer format {other:?}"))),
                };
                Arc::new(MessageSerializer::new(options))
            }
        };
        let shards = host::sources(options.clients, options.hosts, defaults.hosts)?
            .into_iter()
            .enumerate()
            .map(|(index, source)| Arc::new(Shard::new(index, source, options.sharded)))
            .collect();
        let inner = Inner {
            prefix: if options.prefix.is_empty() {
                defaults.prefix
            } else {
                options.prefix
            },
            buffer_size: if options.buffer_size == 0 {
                defaults.buffer_size
            } else {
                options.buffer_size
            },
            subscribe_timeout: if options.subscribe_timeout.is_zero() {
                defaults.subscribe_timeout
            } else {
                options.subscribe_timeout
            },
            serializer,
            on_overflow: options.on_overflow,
            on_reconnect: options.on_reconnect,
            shards,
            membership: tokio::sync::Mutex::new(()),
            state: Mutex::default(),
            closed: Closed::new(),
        };
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    async fn subscribe(&self, name: &str) -> Result<()> {
        self.inner.shard_for(name).subscribe(&self.inner, name).await
    }

    fn unsubscribe(&self, name: &str) {
        self.inner.shard_for(name).unsubscribe(name);
    }

    async fn publish(&self, name: &str, message: &Message) -> Result<()> {
        let data = self.inner.serializer.serialize(message)?;
        self.inner.shard_for(name).publish(name, &data).await
    }
}

impl Drop for RedisPubSubLayer {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

/// Runs its closure when dropped, unless disarmed.
struct Rollback<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Rollback<F> {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl<F: FnOnce()> Drop for Rollback<F> {
    fn drop(&mut self) {
        if let Some(undo) = self.0.take() {
            undo();
        }
    }
}

#[async_trait::async_trait]
impl Layer for RedisPubSubLayer {
    /// Returns "{options.prefix}{prefix}{32 hex}" once Redis has acknowledged
    /// the subscription.
    async fn new_channel(&self, prefix: &str) -> Result<String> {
        let inner = &self.inner;
        if inner.closed.is_closed() {
            return Err(LayerError::Closed);
        }
        let name = format!("{}{prefix}{}", inner.prefix, random_suffix());
        let buffer = Arc::new(Buffer::new(inner.buffer_size));
        lock(&inner.state).channels.insert(name.clone(), buffer);
        // Also undoes a call dropped before the acknowledgement.
        let rollback = Rollback(Some(|| {
            lock(&inner.state).channels.remove(&name);
            self.unsubscribe(&name);
        }));
        self.subscribe(&name).await?;
        rollback.disarm();
        Ok(name)
    }

    async fn receive(&self, channel: &str) -> Result<Message> {
        let inner = &self.inner;
        let buffer = lock(&inner.state).channels.get(channel).cloned();
        let Some(buffer) = buffer else {
            if inner.closed.is_closed() {
                return Err(LayerError::Closed);
            }
            return Err(LayerError::NotLocal(channel.to_string()));
        };
        match race(inner.closed.wait(), buffer.pop()).await {
            Either::Left(()) => Err(LayerError::Closed),
            Either::Right(Some(message)) => Ok(message),
            Either::Right(None) => Err(LayerError::NotLocal(channel.to_string())),
        }
    }

    async fn delete_channel(&self, channel: &str) -> Result<()> {
        let inner = &self.inner;
        let _membership = inner.membership.lock().await;
        let mut emptied = Vec::new();
        let buffer = {
            let mut state = lock(&inner.state);
            state.groups.retain(|group, members| {
                if members.remove(channel) && members.is_empty() {
                    emptied.push(group.clone());
                }
                !members.is_empty()
            });
            state.channels.remove(channel)
        };
        if let Some(buffer) = buffer {
            buffer.delete();
            self.unsubscribe(channel);
        }
        for group in emptied {
            self.unsubscribe(&group);
        }
        Ok(())
    }

    async fn send(&self, channel: &str, message: Message) -> Result<()> {
        valid_channel_name(channel)?;
        self.publish(channel, &message).await
    }

    /// Subscribes the group's Redis channel on its first local member and
    /// returns once Redis acknowledged it, so "join, then publish" never loses
    /// the message.
    async fn group_add(&self, group: &str, channel: &str) -> Result<()> {
        valid_group_name(group)?;
        let inner = &self.inner;
        let name = inner.group_channel(group);
        let _membership = inner.membership.lock().await;
        let member = {
            let mut state = lock(&inner.state);
            if !state.channels.contains_key(channel) {
                return Err(LayerError::NotLocal(format!("group_add({group:?}, {channel:?})")));
            }
            !state
                .groups
                .entry(name.clone())
                .or_default()
                .insert(channel.to_string())
        };
        let subscribed = self.subscribe(&name).await;
        if subscribed.is_err() && !member {
            let emptied = {
                let mut state = lock(&inner.state);
                let emptied = state.groups.get_mut(&name).is_some_and(|members| {
                    members.remove(channel);
                    members.is_empty()
                });
                if emptied {
                    state.groups.remove(&name);
                }
                emptied
            };
            if emptied {
                self.unsubscribe(&name);
            }
        }
        subscribed
    }

    /// Unsubscribes the group's Redis channel after its last local member.
    async fn group_discard(&self, group: &str, channel: &str) -> Result<()> {
        valid_group_name(group)?;
        let inner = &self.inner;
        let name = inner.group_channel(group);
        let _membership = inner.membership.lock().await;
        let emptied = {
            let mut state = lock(&inner.state);
            let emptied = state
                .groups
                .get_mut(&name)
                .is_some_and(|members| members.remove(channel) && members.is_empty());
            if emptied {
                state.groups.remove(&name);
            }
            emptied
        };
        if emptied {
            self.unsubscribe(&name);
        }
        Ok(())
    }

    async fn group_send(&self, group: &str, message: Message) -> Result<()> {
        valid_group_name(group)?;
        self.publish(&self.inner.group_channel(group), &message).await
    }

    /// Leaves every group and drops buffered messages. Channels stay usable.
    async fn flush(&self) -> Result<()> {
        let inner = &self.inner;
        let _membership = inner.membership.lock().await;
        let groups = {
            let mut state = lock(&inner.state);
            for buffer in state.channels.values() {
                buffer.clear();
            }
            std::mem::take(&mut state.groups)
        };
        for group in groups.keys() {
            self.unsubscribe(group);
        }
        Ok(())
    }

    /// Stops every receive loop, wakes pending `receive` calls with
    /// [`LayerError::Closed`] and drops the connections.
    async fn close(&self) -> Result<()> {
        self.inner.shutdown();
        Ok(())
    }
}
