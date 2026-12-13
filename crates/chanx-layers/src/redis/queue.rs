//! The Redis queue layer, byte compatible with `RedisChannelLayer` of
//! channels_redis and fast-channels: messages wait in sorted sets scored by
//! time, and group members are stored in Redis.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::sleep;

use super::host::{self, Connector, RESPONSE_TIMEOUT, Source};
use super::{Buffer, OverflowHook, RedisHost, backend, consistent_hash};
use crate::serializer::{JsonFormat, MessageSerializer, MsgPackFormat, Serializer, SerializerOptions};
use crate::util::{Closed, Either, join_errors, lock, race};
use crate::{Layer, LayerError, Message, Result, random_suffix, valid_channel_name, valid_group_name};

#[cfg(all(test, feature = "testing"))]
mod tests;

/// Carries the process-local channel, or the list of them, a message taken
/// from a shared key is for.
const ASGI_CHANNEL: &str = "__asgi_channel__";

/// How long one BZPOPMIN waits (Python's `brpop_timeout`).
const BRPOP_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_BACKOFF: Duration = Duration::from_millis(50);
const MAX_BACKOFF: Duration = Duration::from_secs(2);

// The scripts are those of channels_redis, character for character.

/// Puts messages a receiver took and never finished with back in the queue.
const CLEANUP_SCRIPT: &str = "
            local backed_up = redis.call('ZRANGE', ARGV[2], 0, -1, 'WITHSCORES')
            for i = #backed_up, 1, -2 do
                redis.call('ZADD', ARGV[1], backed_up[i], backed_up[i - 1])
            end
            redis.call('DEL', ARGV[2])
        ";

const DELETE_PREFIX_SCRIPT: &str = "
            local keys = redis.call('keys', ARGV[1])
            for i=1,#keys,5000 do
                redis.call('del', unpack(keys, i, math.min(i+4999, #keys)))
            end
        ";

/// Adds one message per key unless the key is at its capacity. ARGV holds the
/// messages, then the capacities, then the time and the expiry.
const GROUP_SEND_SCRIPT: &str = "
                local over_capacity = 0
                local current_time = ARGV[#ARGV - 1]
                local expiry = ARGV[#ARGV]
                for i=1,#KEYS do
                    if redis.call('ZCOUNT', KEYS[i], '-inf', '+inf') < tonumber(ARGV[i + #KEYS]) then
                        redis.call('ZADD', KEYS[i], current_time, ARGV[i])
                        redis.call('EXPIRE', KEYS[i], expiry)
                    else
                        over_capacity = over_capacity + 1
                    end
                end
                return over_capacity
            ";

/// Configures the queue layer. Empty and zero values mean the default.
#[derive(Clone)]
#[non_exhaustive]
pub struct RedisQueueOptions {
    /// Redis URLs. Their order defines the shard ring and must match every
    /// process sharing it. Default redis://localhost:6379.
    pub hosts: Vec<String>,
    /// Replaces `hosts` when not empty: ready clients, Sentinel masters or
    /// URLs, in ring order.
    pub clients: Vec<RedisHost>,
    /// Starts every Redis key. Default "asgi".
    pub prefix: String,
    /// How long an unread message is kept, in whole seconds. Default 60s.
    pub expiry: Duration,
    /// How long a channel stays in a group without joining again, in whole
    /// seconds. Default 86400s.
    pub group_expiry: Duration,
    /// How many unread messages a channel holds: `send` fails with
    /// [`LayerError::ChannelFull`] beyond it and `group_send` skips the
    /// channel. Default 100.
    pub capacity: usize,
    /// Capacities by channel name glob (`*`, `?`, `[abc]`), first match wins.
    pub channel_capacity: Vec<(String, usize)>,
    /// "msgpack" (default) or "json".
    pub serializer_format: String,
    /// Turns on Fernet: the first key encrypts, any key decrypts.
    pub symmetric_encryption_keys: Vec<String>,
    /// Random bytes before each payload, so equal messages are distinct
    /// members of a sorted set. Default 12.
    pub random_prefix_length: usize,
    /// Replaces the three fields above.
    pub serializer: Option<Arc<dyn Serializer>>,
    /// Called with the local channel whose oldest unread message was dropped
    /// to make room.
    pub on_overflow: Option<OverflowHook>,
}

impl Default for RedisQueueOptions {
    fn default() -> Self {
        Self {
            hosts: vec!["redis://localhost:6379".to_string()],
            clients: Vec::new(),
            prefix: "asgi".to_string(),
            expiry: Duration::from_secs(60),
            group_expiry: Duration::from_secs(86400),
            capacity: 100,
            channel_capacity: Vec::new(),
            serializer_format: "msgpack".to_string(),
            symmetric_encryption_keys: Vec::new(),
            random_prefix_length: 12,
            serializer: None,
            on_overflow: None,
        }
    }
}

impl RedisQueueOptions {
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

    /// Sets [`expiry`](Self::expiry).
    pub fn expiry(mut self, expiry: Duration) -> Self {
        self.expiry = expiry;
        self
    }

    /// Sets [`group_expiry`](Self::group_expiry).
    pub fn group_expiry(mut self, group_expiry: Duration) -> Self {
        self.group_expiry = group_expiry;
        self
    }

    /// Sets [`capacity`](Self::capacity).
    pub fn capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    /// Sets [`channel_capacity`](Self::channel_capacity).
    pub fn channel_capacity(
        mut self,
        channel_capacity: impl IntoIterator<Item = (impl Into<String>, usize)>,
    ) -> Self {
        self.channel_capacity = channel_capacity
            .into_iter()
            .map(|(pattern, capacity)| (pattern.into(), capacity))
            .collect();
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

    /// Sets [`random_prefix_length`](Self::random_prefix_length).
    pub fn random_prefix_length(mut self, random_prefix_length: usize) -> Self {
        self.random_prefix_length = random_prefix_length;
        self
    }

    /// Sets [`serializer`](Self::serializer).
    pub fn serializer(mut self, serializer: Arc<dyn Serializer>) -> Self {
        self.serializer = Some(serializer);
        self
    }

    /// Sets [`on_overflow`](Self::on_overflow).
    pub fn on_overflow(mut self, on_overflow: OverflowHook) -> Self {
        self.on_overflow = Some(on_overflow);
        self
    }
}

impl fmt::Debug for RedisQueueOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Hosts can carry passwords and the keys are secrets.
        f.debug_struct("RedisQueueOptions")
            .field("hosts", &self.hosts.len())
            .field("clients", &self.clients.len())
            .field("prefix", &self.prefix)
            .field("expiry", &self.expiry)
            .field("group_expiry", &self.group_expiry)
            .field("capacity", &self.capacity)
            .field("channel_capacity", &self.channel_capacity)
            .field("serializer_format", &self.serializer_format)
            .field("encrypted", &!self.symmetric_encryption_keys.is_empty())
            .finish_non_exhaustive()
    }
}

/// Matches a name against a glob as Python's `fnmatch` does.
fn glob(pattern: &[u8], name: &[u8]) -> bool {
    let Some((&first, rest)) = pattern.split_first() else {
        return name.is_empty();
    };
    match (first, name.split_first()) {
        (b'*', _) => (0..=name.len()).any(|skipped| glob(rest, &name[skipped..])),
        (b'?', Some((_, tail))) => glob(rest, tail),
        (b'[', Some((&byte, tail))) => match class(rest) {
            Some((negated, members, rest)) => (member(members, byte) != negated) && glob(rest, tail),
            None => byte == b'[' && glob(rest, tail),
        },
        (_, Some((&byte, tail))) => byte == first && glob(rest, tail),
        (_, None) => false,
    }
}

/// Splits what follows a "[" into negation, members and the rest of the
/// pattern. None when the bracket is never closed, which makes it literal.
fn class(pattern: &[u8]) -> Option<(bool, &[u8], &[u8])> {
    let negated = pattern.first() == Some(&b'!');
    let start = usize::from(negated);
    // A "]" right after the opening is a member.
    let end = start + 1 + pattern.get(start + 1..)?.iter().position(|&b| b == b']')?;
    Some((negated, &pattern[start..end], &pattern[end + 1..]))
}

fn member(mut members: &[u8], byte: u8) -> bool {
    while let Some((&low, rest)) = members.split_first() {
        match rest {
            [b'-', high, rest @ ..] => {
                if (low..=*high).contains(&byte) {
                    return true;
                }
                members = rest;
            }
            _ => {
                if low == byte {
                    return true;
                }
                members = rest;
            }
        }
    }
    false
}

/// The part of a channel name shared by a whole process: up to and including
/// the "!", or the full name of a channel that has none.
fn non_local_name(channel: &str) -> &str {
    channel.find('!').map_or(channel, |at| &channel[..=at])
}

fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64())
}

fn reserved(message: &Message) -> Result<()> {
    if message.contains_key(ASGI_CHANNEL) {
        return Err(backend(format!(
            "a message cannot carry the reserved key {ASGI_CHANNEL}"
        )));
    }
    Ok(())
}

/// A channel every process can receive on, read from Redis only while a
/// `receive` waits for it.
struct General {
    buffer: Arc<Buffer>,
    waiting: AtomicUsize,
    /// Wakes the readers when a `receive` arrives or the channel is deleted.
    demand: Notify,
    deleted: AtomicBool,
    /// Held while a reader decides whether its message is still wanted and
    /// buffers it: the readers of several shards pop for the same `receive`.
    delivering: Mutex<()>,
}

impl General {
    /// Whether a `receive` waits for a message the buffer does not hold yet.
    fn wanted(&self) -> bool {
        self.buffer
            .with_len(|buffered| self.waiting.load(Ordering::SeqCst) > buffered)
    }
}

/// Counts a pending `receive` on a general channel until it ends.
struct Waiting<'a> {
    general: &'a General,
    served: AtomicBool,
}

impl<'a> Waiting<'a> {
    fn new(general: &'a General) -> Self {
        general.waiting.fetch_add(1, Ordering::SeqCst);
        general.demand.notify_waiters();
        Self {
            general,
            served: AtomicBool::new(false),
        }
    }

    /// Waits for a message, and stops counting in one step with taking it:
    /// a reader never sees this `receive` as still waiting for a second one.
    async fn pop(&self) -> Option<Message> {
        let served = || {
            if !self.served.swap(true, Ordering::SeqCst) {
                self.general.waiting.fetch_sub(1, Ordering::SeqCst);
            }
        };
        self.general.buffer.pop_then(served).await
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if !self.served.swap(true, Ordering::SeqCst) {
            self.general.waiting.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

#[derive(Default)]
struct State {
    /// Process-local channels.
    channels: HashMap<String, Arc<Buffer>>,
    /// Local channel -> groups it joined through this layer.
    memberships: HashMap<String, HashSet<String>>,
    general: HashMap<String, Arc<General>>,
    /// Non-local names of the local channels that have their readers.
    reading: HashSet<String>,
    readers: Vec<JoinHandle<()>>,
}

struct Shard {
    source: Source,
    commands: Connector,
}

struct Inner {
    prefix: String,
    expiry: u64,
    group_expiry: u64,
    capacity: usize,
    channel_capacity: Vec<(String, usize)>,
    /// Makes the names of this instance's channels unique among processes.
    client_prefix: String,
    serializer: Arc<dyn Serializer>,
    on_overflow: Option<OverflowHook>,
    shards: Vec<Shard>,
    /// General channels have no home shard: sends cycle through the ring.
    next_send: AtomicUsize,
    state: Mutex<State>,
    closed: Closed,
}

impl Inner {
    fn capacity_of(&self, channel: &str) -> usize {
        self.channel_capacity
            .iter()
            .find(|(pattern, _)| glob(pattern.as_bytes(), channel.as_bytes()))
            .map_or(self.capacity, |(_, capacity)| *capacity)
    }

    fn shard_for(&self, name: &str) -> &Shard {
        &self.shards[consistent_hash(name, self.shards.len())]
    }

    fn group_key(&self, group: &str) -> String {
        format!("{}:group:{group}", self.prefix)
    }

    fn expired_before(&self, now: f64, expiry: u64) -> i64 {
        now as i64 - expiry as i64
    }

    /// Starts one reader per shard for a non-local name. Python sends to a
    /// process-local channel through the shard its full name hashes to, and
    /// reads the shard its non-local name hashes to: reading every shard
    /// receives both.
    fn start_readers(self: &Arc<Self>, state: &mut State, name: &str, general: Option<&Arc<General>>) {
        for shard in 0..self.shards.len() {
            let reader = self.clone().read(shard, name.to_string(), general.cloned());
            state.readers.push(tokio::spawn(reader));
        }
    }

    /// Moves the messages of one Redis key on one shard into local buffers.
    /// `receive` only ever waits on a buffer, so dropping it loses nothing.
    async fn read(self: Arc<Self>, shard: usize, name: String, general: Option<Arc<General>>) {
        let key = format!("{}{name}", self.prefix);
        let blocking = Connector::new(
            self.shards[shard].source.clone(),
            BRPOP_TIMEOUT + RESPONSE_TIMEOUT,
        );
        let mut failing = false;
        let mut backoff = MIN_BACKOFF;
        loop {
            if let Some(general) = &general {
                let demand = general.demand.notified();
                if general.deleted.load(Ordering::SeqCst) {
                    return;
                }
                if !general.wanted() {
                    demand.await;
                    continue;
                }
            }
            match self.pop(shard, &blocking, &key, general.as_deref()).await {
                Ok(()) => {
                    if failing {
                        failing = false;
                        backoff = MIN_BACKOFF;
                        tracing::info!(shard, "redis queue layer: reconnected");
                    }
                }
                Err(LayerError::Closed) => return,
                Err(error) => {
                    if !failing {
                        failing = true;
                        tracing::warn!(shard, %error, "redis queue layer: cannot receive, retrying");
                    }
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    /// Waits for one message of `key` and delivers it.
    ///
    /// Python holds a message in "{key}$inflight" while a receiver that may be
    /// cancelled works on it, and every receive first puts what it finds
    /// there back in the queue. A general channel can be shared with Python
    /// receivers, so their leftovers are restored here too. Nothing is added
    /// to that key: no cancellation reaches this reader between the pop and
    /// the buffer, and a message held there would be delivered a second time
    /// by the next receiver's restore.
    async fn pop(
        &self,
        shard: usize,
        blocking: &Connector,
        key: &str,
        general: Option<&General>,
    ) -> Result<()> {
        let commands = &self.shards[shard].commands;
        if general.is_some() {
            let mut cleanup = redis::cmd("EVAL");
            cleanup
                .arg(CLEANUP_SCRIPT)
                .arg(0)
                .arg(key)
                .arg(format!("{key}$inflight"));
            commands.query::<()>(&cleanup).await?;
        }
        let mut pop = redis::cmd("BZPOPMIN");
        pop.arg(key).arg(BRPOP_TIMEOUT.as_secs());
        let popped: Option<(Vec<u8>, Vec<u8>, String)> = blocking.query(&pop).await?;
        let Some((_, data, score)) = popped else {
            return Ok(());
        };
        let Some(general) = general else {
            self.deliver(&data, None);
            return Ok(());
        };
        let wanted = {
            let _delivering = lock(&general.delivering);
            let wanted = !general.deleted.load(Ordering::SeqCst) && general.wanted();
            if wanted {
                self.deliver(&data, Some(&general.buffer));
            }
            wanted
        };
        if wanted {
            return Ok(());
        }
        // Popped for a `receive` the reader of another shard served first, or for
        // a channel deleted meanwhile: back, at its place, to the other receivers.
        let mut requeue = redis::cmd("ZADD");
        requeue.arg(key).arg(score).arg(data);
        commands.query(&requeue).await
    }

    /// Hands a message to the local channels named in it, or to `default`.
    fn deliver(&self, data: &[u8], default: Option<&Arc<Buffer>>) {
        let mut message = match self.serializer.deserialize(data) {
            Ok(message) => message,
            Err(error) => {
                tracing::error!(%error, "redis queue layer: cannot decode message");
                return;
            }
        };
        let names: Vec<String> = match message.remove(ASGI_CHANNEL) {
            Some(Value::String(name)) => vec![name],
            Some(Value::Array(names)) => names
                .into_iter()
                .filter_map(|name| name.as_str().map(str::to_string))
                .collect(),
            _ => Vec::new(),
        };
        let mut targets: Vec<(Option<String>, Arc<Buffer>)> = {
            let state = lock(&self.state);
            names
                .into_iter()
                .filter_map(|name| {
                    let buffer = match state.channels.get(&name) {
                        Some(buffer) => buffer.clone(),
                        None => state.general.get(&name)?.buffer.clone(),
                    };
                    Some((Some(name), buffer))
                })
                .collect()
        };
        if targets.is_empty() {
            targets.extend(default.map(|buffer| (None, buffer.clone())));
        }
        let Some((last, others)) = targets.split_last() else {
            return;
        };
        for (name, buffer) in others {
            self.push(name.as_deref(), buffer, message.clone());
        }
        self.push(last.0.as_deref(), &last.1, message);
    }

    fn push(&self, channel: Option<&str>, buffer: &Buffer, message: Message) {
        if !buffer.push_evicting(message) {
            return;
        }
        let channel = channel.unwrap_or_default();
        tracing::warn!(
            channel,
            "redis queue layer: channel buffer full, oldest message dropped"
        );
        if let Some(on_overflow) = &self.on_overflow {
            on_overflow(channel);
        }
    }

    /// Returns false when it was shut down already.
    fn shutdown(&self) -> bool {
        if !self.closed.close() {
            return false;
        }
        for reader in lock(&self.state).readers.drain(..) {
            reader.abort();
        }
        for shard in &self.shards {
            shard.commands.close();
        }
        true
    }
}

/// The Redis queue layer (`RedisChannelLayer` in Python): messages wait in
/// Redis until their channel reads them or they expire, channels have a
/// capacity, and groups are stored in Redis.
pub struct RedisQueueLayer {
    inner: Arc<Inner>,
}

impl RedisQueueLayer {
    /// Builds the layer. It must be called inside a tokio runtime and does not
    /// connect until first used.
    pub async fn new(options: RedisQueueOptions) -> Result<Self> {
        let defaults = RedisQueueOptions::default();
        let or_default = |value: usize, default: usize| if value == 0 { default } else { value };
        let seconds = |value: Duration, default: Duration| {
            if value.is_zero() {
                default.as_secs()
            } else {
                value.as_secs().max(1)
            }
        };
        let expiry = seconds(options.expiry, defaults.expiry);
        let serializer = match options.serializer {
            Some(serializer) => serializer,
            None => {
                let options = SerializerOptions {
                    format: match options.serializer_format.as_str() {
                        "" | "msgpack" => Arc::new(MsgPackFormat),
                        "json" => Arc::new(JsonFormat),
                        other => return Err(backend(format!("unknown serializer format {other:?}"))),
                    },
                    symmetric_encryption_keys: options.symmetric_encryption_keys,
                    random_prefix_length: or_default(
                        options.random_prefix_length,
                        defaults.random_prefix_length,
                    ),
                    expiry: Duration::from_secs(expiry),
                };
                Arc::new(MessageSerializer::new(options))
            }
        };
        let shards = host::sources(options.clients, options.hosts, defaults.hosts)?
            .into_iter()
            .map(|source| Shard {
                commands: Connector::new(source.clone(), RESPONSE_TIMEOUT),
                source,
            })
            .collect();
        let inner = Inner {
            prefix: if options.prefix.is_empty() {
                defaults.prefix
            } else {
                options.prefix
            },
            expiry,
            group_expiry: seconds(options.group_expiry, defaults.group_expiry),
            capacity: or_default(options.capacity, defaults.capacity),
            channel_capacity: options.channel_capacity,
            client_prefix: random_suffix(),
            serializer,
            on_overflow: options.on_overflow,
            shards,
            next_send: AtomicUsize::new(0),
            state: Mutex::default(),
            closed: Closed::new(),
        };
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// The buffer of a general channel, created with its readers on first use.
    fn general(&self, channel: &str) -> Result<Arc<General>> {
        let inner = &self.inner;
        let mut state = lock(&inner.state);
        if inner.closed.is_closed() {
            return Err(LayerError::Closed);
        }
        if let Some(general) = state.general.get(channel) {
            return Ok(general.clone());
        }
        let general = Arc::new(General {
            buffer: Arc::new(Buffer::new(inner.capacity)),
            waiting: AtomicUsize::new(0),
            demand: Notify::new(),
            deleted: AtomicBool::new(false),
            delivering: Mutex::default(),
        });
        state.general.insert(channel.to_string(), general.clone());
        inner.start_readers(&mut state, channel, Some(&general));
        Ok(general)
    }
}

impl Drop for RedisQueueLayer {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

#[async_trait::async_trait]
impl Layer for RedisQueueLayer {
    /// Returns "{prefix}{client prefix}!{32 hex}", a channel only this layer
    /// instance receives on. Nothing is written to Redis.
    async fn new_channel(&self, prefix: &str) -> Result<String> {
        let inner = &self.inner;
        let name = format!("{prefix}{}!{}", inner.client_prefix, random_suffix());
        valid_channel_name(&name)?;
        let mut state = lock(&inner.state);
        // Checked under the lock: close cannot run between this and the readers' start.
        if inner.closed.is_closed() {
            return Err(LayerError::Closed);
        }
        let buffer = Arc::new(Buffer::new(inner.capacity));
        state.channels.insert(name.clone(), buffer);
        let shared = non_local_name(&name);
        if state.reading.insert(shared.to_string()) {
            inner.start_readers(&mut state, shared, None);
        }
        Ok(name)
    }

    /// Also receives on a name without "!", a general channel any process can
    /// read: each message goes to one of the receivers.
    async fn receive(&self, channel: &str) -> Result<Message> {
        let inner = &self.inner;
        let not_local = || LayerError::NotLocal(channel.to_string());
        if channel.contains('!') {
            let buffer = lock(&inner.state).channels.get(channel).cloned();
            let Some(buffer) = buffer else {
                if inner.closed.is_closed() {
                    return Err(LayerError::Closed);
                }
                return Err(not_local());
            };
            return match race(inner.closed.wait(), buffer.pop()).await {
                Either::Left(()) => Err(LayerError::Closed),
                Either::Right(message) => message.ok_or_else(not_local),
            };
        }
        valid_channel_name(channel)?;
        let general = self.general(channel)?;
        let waiting = Waiting::new(&general);
        match race(inner.closed.wait(), waiting.pop()).await {
            Either::Left(()) => Err(LayerError::Closed),
            Either::Right(message) => message.ok_or_else(not_local),
        }
    }

    /// Stops receiving on a channel and takes it out of the groups it joined
    /// through this layer.
    async fn delete_channel(&self, channel: &str) -> Result<()> {
        let inner = &self.inner;
        let groups = {
            let mut state = lock(&inner.state);
            if let Some(buffer) = state.channels.remove(channel) {
                buffer.delete();
            }
            if let Some(general) = state.general.remove(channel) {
                general.deleted.store(true, Ordering::SeqCst);
                general.demand.notify_waiters();
                general.buffer.delete();
            }
            state.memberships.remove(channel).unwrap_or_default()
        };
        let mut errors = Vec::new();
        for group in groups {
            let mut leave = redis::cmd("ZREM");
            leave.arg(inner.group_key(&group)).arg(channel);
            if let Err(error) = inner.shard_for(&group).commands.query::<()>(&leave).await {
                errors.push(error);
            }
        }
        join_errors(errors)
    }

    /// Fails with [`LayerError::ChannelFull`] when the channel holds its
    /// capacity of unread messages.
    async fn send(&self, channel: &str, mut message: Message) -> Result<()> {
        valid_channel_name(channel)?;
        reserved(&message)?;
        let inner = &self.inner;
        let shared = non_local_name(channel);
        let shard = if channel.contains('!') {
            message.insert(ASGI_CHANNEL.to_string(), Value::String(channel.to_string()));
            inner.shard_for(shared)
        } else {
            &inner.shards[inner.next_send.fetch_add(1, Ordering::Relaxed) % inner.shards.len()]
        };
        let key = format!("{}{shared}", inner.prefix);
        let data = inner.serializer.serialize(&message)?;
        let now = unix_now();

        let mut count = redis::pipe();
        count
            .cmd("ZREMRANGEBYSCORE")
            .arg(&key)
            .arg(0)
            .arg(inner.expired_before(now, inner.expiry))
            .ignore()
            .cmd("ZCOUNT")
            .arg(&key)
            .arg("-inf")
            .arg("+inf");
        let (pending,): (usize,) = shard.commands.query(&count).await?;
        if pending >= inner.capacity_of(channel) {
            return Err(LayerError::ChannelFull);
        }
        let mut add = redis::pipe();
        add.cmd("ZADD")
            .arg(&key)
            .arg(now)
            .arg(data)
            .ignore()
            .cmd("EXPIRE")
            .arg(&key)
            .arg(inner.expiry)
            .ignore();
        shard.commands.query(&add).await
    }

    /// Accepts any channel, also one of another process.
    async fn group_add(&self, group: &str, channel: &str) -> Result<()> {
        valid_group_name(group)?;
        valid_channel_name(channel)?;
        let inner = &self.inner;
        let key = inner.group_key(group);
        let mut join = redis::pipe();
        join.cmd("ZADD")
            .arg(&key)
            .arg(unix_now())
            .arg(channel)
            .ignore()
            .cmd("EXPIRE")
            .arg(&key)
            .arg(inner.group_expiry)
            .ignore();
        inner.shard_for(group).commands.query::<()>(&join).await?;
        let mut state = lock(&inner.state);
        if state.channels.contains_key(channel) || state.general.contains_key(channel) {
            state
                .memberships
                .entry(channel.to_string())
                .or_default()
                .insert(group.to_string());
        }
        Ok(())
    }

    async fn group_discard(&self, group: &str, channel: &str) -> Result<()> {
        valid_group_name(group)?;
        valid_channel_name(channel)?;
        let inner = &self.inner;
        if let Some(groups) = lock(&inner.state).memberships.get_mut(channel) {
            groups.remove(group);
        }
        let mut leave = redis::cmd("ZREM");
        leave.arg(inner.group_key(group)).arg(channel);
        inner.shard_for(group).commands.query(&leave).await
    }

    /// Adds the message to the key of every member, one script call per
    /// shard. A member at its capacity is skipped and logged.
    async fn group_send(&self, group: &str, message: Message) -> Result<()> {
        valid_group_name(group)?;
        reserved(&message)?;
        let inner = &self.inner;
        let key = inner.group_key(group);
        let now = unix_now();
        let mut members = redis::pipe();
        members
            .cmd("ZREMRANGEBYSCORE")
            .arg(&key)
            .arg(0)
            .arg(inner.expired_before(now, inner.group_expiry))
            .ignore()
            .cmd("ZRANGE")
            .arg(&key)
            .arg(0)
            .arg(-1);
        let (channels,): (Vec<String>,) = inner.shard_for(group).commands.query(&members).await?;

        // The members of one process share a key: one copy of the message for
        // them all, naming each of them.
        let mut keys: Vec<(String, Vec<Value>, usize)> = Vec::new();
        let mut key_index: HashMap<&str, usize> = HashMap::new();
        for channel in &channels {
            let shared = non_local_name(channel);
            let index = *key_index.entry(shared).or_insert_with(|| {
                keys.push((shared.to_string(), Vec::new(), inner.capacity_of(channel)));
                keys.len() - 1
            });
            keys[index].1.push(Value::String(channel.clone()));
        }
        let mut by_shard: Vec<Vec<(String, Vec<u8>, usize)>> = vec![Vec::new(); inner.shards.len()];
        for (shared, targets, capacity) in keys {
            let mut copy = message.clone();
            copy.insert(ASGI_CHANNEL.to_string(), Value::Array(targets));
            let data = inner.serializer.serialize(&copy)?;
            let shard = consistent_hash(&shared, inner.shards.len());
            by_shard[shard].push((format!("{}{shared}", inner.prefix), data, capacity));
        }

        let mut errors = Vec::new();
        for (shard, batch) in inner.shards.iter().zip(by_shard) {
            if batch.is_empty() {
                continue;
            }
            let mut send = redis::pipe();
            for (key, _, _) in &batch {
                send.cmd("ZREMRANGEBYSCORE")
                    .arg(key)
                    .arg(0)
                    .arg(inner.expired_before(now, inner.expiry))
                    .ignore();
            }
            let script = send.cmd("EVAL").arg(GROUP_SEND_SCRIPT).arg(batch.len());
            for (key, _, _) in &batch {
                script.arg(key);
            }
            for (_, data, _) in &batch {
                script.arg(data);
            }
            for (_, _, capacity) in &batch {
                script.arg(capacity);
            }
            script.arg(unix_now()).arg(inner.expiry);
            match shard.commands.query::<(usize,)>(&send).await {
                Ok((0,)) => {}
                Ok((over_capacity,)) => tracing::info!(
                    group,
                    over_capacity,
                    members = channels.len(),
                    "redis queue layer: channels over capacity"
                ),
                Err(error) => errors.push(error),
            }
        }
        join_errors(errors)
    }

    /// Deletes every key under the prefix on every shard, those of other
    /// processes included, and drops what local channels have buffered.
    async fn flush(&self) -> Result<()> {
        let inner = &self.inner;
        let mut errors = Vec::new();
        for shard in &inner.shards {
            let mut delete = redis::cmd("EVAL");
            delete
                .arg(DELETE_PREFIX_SCRIPT)
                .arg(0)
                .arg(format!("{}*", inner.prefix));
            if let Err(error) = shard.commands.query::<()>(&delete).await {
                errors.push(error);
            }
        }
        let mut state = lock(&inner.state);
        state.memberships.clear();
        for buffer in state.channels.values() {
            buffer.clear();
        }
        for general in state.general.values() {
            general.buffer.clear();
        }
        join_errors(errors)
    }

    /// Stops the readers, wakes pending `receive` calls with
    /// [`LayerError::Closed`] and drops the connections.
    async fn close(&self) -> Result<()> {
        self.inner.shutdown();
        Ok(())
    }
}
