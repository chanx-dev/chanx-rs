//! A channel layer held in process memory, the counterpart of channels'
//! `InMemoryChannelLayer`: bounded per-channel queues, message and group expiry,
//! `ChannelFull` on send, and full members skipped by `group_send`.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::Rng;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::util::{Closed, Either, lock, race};
use crate::{Layer, LayerError, Message, Result, valid_channel_name, valid_group_name};

/// The capacity of channels whose name matches a glob pattern ("*" and "?").
#[derive(Clone, Debug)]
pub struct ChannelCapacity {
    pub pattern: String,
    pub capacity: usize,
}

impl ChannelCapacity {
    pub fn new(pattern: impl Into<String>, capacity: usize) -> Self {
        Self {
            pattern: pattern.into(),
            capacity,
        }
    }
}

/// Mirrors `InMemoryChannelLayer`'s constructor. Zero values mean the default.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct InMemoryOptions {
    /// Messages a channel holds before `send` fails. Default 100.
    pub capacity: usize,
    /// How long an unread message lives. Default 60s.
    pub expiry: Duration,
    /// How long a group membership lives. Default 24h.
    pub group_expiry: Duration,
    /// Per-pattern capacities, the first match winning.
    pub channel_capacity: Vec<ChannelCapacity>,
}

impl Default for InMemoryOptions {
    fn default() -> Self {
        Self {
            capacity: 100,
            expiry: Duration::from_secs(60),
            group_expiry: Duration::from_secs(24 * 60 * 60),
            channel_capacity: Vec::new(),
        }
    }
}

impl InMemoryOptions {
    /// Sets [`capacity`](Self::capacity).
    pub fn capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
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

    /// Sets [`channel_capacity`](Self::channel_capacity).
    pub fn channel_capacity(mut self, channel_capacity: impl IntoIterator<Item = ChannelCapacity>) -> Self {
        self.channel_capacity = channel_capacity.into_iter().collect();
        self
    }
}

struct Entry {
    expires: Instant,
    message: Message,
}

struct Queue {
    items: VecDeque<Entry>,
    capacity: usize,
    /// Holds one permit: a pending message.
    wake: Arc<Notify>,
    /// Created by `new_channel`, kept until `delete_channel`.
    local: bool,
}

#[derive(Default)]
struct State {
    channels: HashMap<String, Queue>,
    /// group -> channel -> joined at
    groups: HashMap<String, HashMap<String, Instant>>,
    /// When the next sweep of every channel and group is due.
    next_sweep: Option<Instant>,
}

/// The longest a sweep is put off. Sweeping on every call made a broadcast cost the
/// square of its group's size.
const SWEEP_EVERY: Duration = Duration::from_secs(1);

/// The in-memory channel layer.
pub struct InMemoryLayer {
    capacity: usize,
    expiry: Duration,
    group_expiry: Duration,
    capacities: Vec<(Vec<char>, usize)>,
    state: Mutex<State>,
    closed: Closed,
}

impl Default for InMemoryLayer {
    fn default() -> Self {
        Self::new()
    }
}

const LETTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

impl InMemoryLayer {
    pub fn new() -> Self {
        Self::with_options(InMemoryOptions::default())
    }

    pub fn with_options(options: InMemoryOptions) -> Self {
        let defaults = InMemoryOptions::default();
        let or = |value: Duration, default: Duration| if value.is_zero() { default } else { value };
        Self {
            capacity: if options.capacity == 0 {
                defaults.capacity
            } else {
                options.capacity
            },
            expiry: or(options.expiry, defaults.expiry),
            group_expiry: or(options.group_expiry, defaults.group_expiry),
            capacities: options
                .channel_capacity
                .iter()
                .map(|c| (c.pattern.chars().collect(), c.capacity))
                .collect(),
            state: Mutex::new(State::default()),
            closed: Closed::new(),
        }
    }

    fn capacity_of(&self, channel: &str) -> usize {
        let name: Vec<char> = channel.chars().collect();
        self.capacities
            .iter()
            .find(|(pattern, _)| glob_match(pattern, &name))
            .map_or(self.capacity, |(_, capacity)| *capacity)
    }
}

fn glob_match(pattern: &[char], name: &[char]) -> bool {
    match pattern.split_first() {
        None => name.is_empty(),
        Some(('*', rest)) => (0..=name.len()).any(|skip| glob_match(rest, &name[skip..])),
        Some((&c, rest)) => name
            .split_first()
            .is_some_and(|(&first, tail)| (c == '?' || c == first) && glob_match(rest, tail)),
    }
}

impl State {
    /// Returns the channel's queue, creating it: a message can wait for a
    /// receiver that has not asked yet.
    fn queue(&mut self, channel: &str, capacity: usize) -> &mut Queue {
        self.channels.entry(channel.to_string()).or_insert_with(|| Queue {
            items: VecDeque::new(),
            capacity,
            wake: Arc::new(Notify::new()),
            local: false,
        })
    }

    fn push(&mut self, channel: &str, capacity: usize, entry: Entry) -> Result<()> {
        let queue = self.queue(channel, capacity);
        if queue.items.len() >= queue.capacity {
            return Err(LayerError::ChannelFull);
        }
        queue.items.push_back(entry);
        queue.wake.notify_one();
        Ok(())
    }

    fn remove_from_groups(&mut self, channel: &str) {
        self.groups.retain(|_, members| {
            members.remove(channel);
            !members.is_empty()
        });
    }

    /// Drops expired messages and memberships. A channel with an expired
    /// message is taken out of every group: nobody is reading it.
    fn clean_expired(&mut self, now: Instant, group_expiry: Duration) {
        if self.next_sweep.is_some_and(|due| now < due) {
            return;
        }
        self.next_sweep = Some(now + SWEEP_EVERY);
        let mut expired = Vec::new();
        for (name, queue) in &mut self.channels {
            let before = queue.items.len();
            while queue.items.front().is_some_and(|e| e.expires < now) {
                queue.items.pop_front();
            }
            if queue.items.len() != before {
                expired.push(name.clone());
            }
        }
        for name in expired {
            self.remove_from_groups(&name);
            if self
                .channels
                .get(&name)
                .is_some_and(|q| q.items.is_empty() && !q.local)
            {
                self.channels.remove(&name);
            }
        }
        self.groups.retain(|_, members| {
            members.retain(|_, joined| now.saturating_duration_since(*joined) <= group_expiry);
            !members.is_empty()
        });
    }
}

#[async_trait::async_trait]
impl Layer for InMemoryLayer {
    /// Returns "{prefix}.inmemory!{12 letters}".
    async fn new_channel(&self, prefix: &str) -> Result<String> {
        let prefix = if prefix.is_empty() { "specific." } else { prefix };
        let mut rng = rand::rng();
        let suffix: String = (0..12)
            .map(|_| LETTERS[rng.random_range(0..LETTERS.len())] as char)
            .collect();
        let name = format!("{prefix}.inmemory!{suffix}");
        let capacity = self.capacity_of(&name);
        let mut state = lock(&self.state);
        if self.closed.is_closed() {
            return Err(LayerError::Closed);
        }
        state.queue(&name, capacity).local = true;
        Ok(name)
    }

    async fn receive(&self, channel: &str) -> Result<Message> {
        valid_channel_name(channel)?;
        let capacity = self.capacity_of(channel);
        loop {
            let wake;
            let woken;
            {
                let mut state = lock(&self.state);
                if self.closed.is_closed() {
                    return Err(LayerError::Closed);
                }
                let now = Instant::now();
                // An expired message is never delivered, and it costs its channel its groups.
                if state
                    .queue(channel, capacity)
                    .items
                    .front()
                    .is_some_and(|e| e.expires < now)
                {
                    state.next_sweep = None;
                }
                state.clean_expired(now, self.group_expiry);
                let queue = state.queue(channel, capacity);
                if let Some(entry) = queue.items.pop_front() {
                    if !queue.items.is_empty() {
                        // Let the next receiver in.
                        queue.wake.notify_one();
                    }
                    return Ok(entry.message);
                }
                wake = queue.wake.clone();
                // Created under the lock, so a delete_channel right after it is not missed.
                woken = wake.notified();
            }
            if let Either::Left(()) = race(self.closed.wait(), woken).await {
                return Err(LayerError::Closed);
            }
        }
    }

    async fn delete_channel(&self, channel: &str) -> Result<()> {
        let mut state = lock(&self.state);
        if let Some(queue) = state.channels.remove(channel) {
            // A pending receive moves on to the queue the next send creates.
            queue.wake.notify_waiters();
        }
        state.remove_from_groups(channel);
        Ok(())
    }

    async fn send(&self, channel: &str, message: Message) -> Result<()> {
        valid_channel_name(channel)?;
        let capacity = self.capacity_of(channel);
        let mut state = lock(&self.state);
        if self.closed.is_closed() {
            return Err(LayerError::Closed);
        }
        let expires = Instant::now() + self.expiry;
        state.push(channel, capacity, Entry { expires, message })
    }

    async fn group_add(&self, group: &str, channel: &str) -> Result<()> {
        valid_group_name(group)?;
        valid_channel_name(channel)?;
        lock(&self.state)
            .groups
            .entry(group.to_string())
            .or_default()
            .insert(channel.to_string(), Instant::now());
        Ok(())
    }

    async fn group_discard(&self, group: &str, channel: &str) -> Result<()> {
        valid_group_name(group)?;
        valid_channel_name(channel)?;
        let mut state = lock(&self.state);
        if let Some(members) = state.groups.get_mut(group) {
            members.remove(channel);
            if members.is_empty() {
                state.groups.remove(group);
            }
        }
        Ok(())
    }

    async fn group_send(&self, group: &str, message: Message) -> Result<()> {
        valid_group_name(group)?;
        let mut state = lock(&self.state);
        if self.closed.is_closed() {
            return Err(LayerError::Closed);
        }
        let now = Instant::now();
        state.clean_expired(now, self.group_expiry);
        let members: Vec<String> = state
            .groups
            .get(group)
            .map(|members| members.keys().cloned().collect())
            .unwrap_or_default();
        for channel in members {
            let capacity = self.capacity_of(&channel);
            // Each member gets its own copy; a full member is skipped.
            let entry = Entry {
                expires: now + self.expiry,
                message: message.clone(),
            };
            if state.push(&channel, capacity, entry).is_err() {
                tracing::warn!(
                    channel,
                    capacity,
                    "in-memory layer: channel full, message dropped"
                );
            }
        }
        Ok(())
    }

    /// Channels created by `new_channel` stay usable, empty.
    async fn flush(&self) -> Result<()> {
        let mut state = lock(&self.state);
        state.channels.retain(|_, queue| {
            queue.items.clear();
            if !queue.local {
                queue.wake.notify_waiters();
            }
            queue.local
        });
        state.groups.clear();
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        self.closed.close();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn message(kind: &str) -> Message {
        Message::from_iter([("type".to_string(), json!(kind))])
    }

    #[cfg(feature = "testing")]
    #[tokio::test]
    async fn suite() {
        crate::testing::run(|| async { Arc::new(InMemoryLayer::new()) as Arc<dyn Layer> }).await;
    }

    #[test]
    fn globs() {
        let matches = |pattern: &str, name: &str| {
            glob_match(
                &pattern.chars().collect::<Vec<_>>(),
                &name.chars().collect::<Vec<_>>(),
            )
        };
        assert!(matches("big.*", "big.one"));
        assert!(matches("big.*", "big."));
        assert!(!matches("big.*", "bigone"));
        assert!(matches("a?c*", "abcdef"));
        assert!(!matches("a?c", "ac"));
        assert!(matches("*", ""));
        assert!(!matches("", "x"));
    }

    #[tokio::test]
    async fn capacity() {
        let layer = InMemoryLayer::with_options(InMemoryOptions {
            capacity: 2,
            channel_capacity: vec![ChannelCapacity::new("big.*", 3)],
            ..Default::default()
        });
        for (channel, fits) in [("small", 2), ("big.one", 3)] {
            for _ in 0..fits {
                layer.send(channel, message("x")).await.unwrap();
            }
            assert!(matches!(
                layer.send(channel, message("x")).await,
                Err(LayerError::ChannelFull)
            ));
        }
        // group_send skips a full member instead of failing.
        layer.group_add("g", "small").await.unwrap();
        layer.group_send("g", message("x")).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn expiry() {
        let layer = InMemoryLayer::with_options(InMemoryOptions {
            expiry: Duration::from_secs(60),
            group_expiry: Duration::from_secs(3600),
            ..Default::default()
        });
        let channel = layer.new_channel("specific.").await.unwrap();
        let other = layer.new_channel("specific.").await.unwrap();
        layer.group_add("g", &channel).await.unwrap();
        layer.group_add("g", &other).await.unwrap();
        layer.send(&channel, message("old")).await.unwrap();
        tokio::time::sleep(Duration::from_secs(120)).await;

        // The expired message is gone, and its channel left every group.
        layer.group_send("g", message("new")).await.unwrap();
        let second = Duration::from_secs(1);
        assert!(
            tokio::time::timeout(second, layer.receive(&channel))
                .await
                .is_err()
        );
        assert_eq!(layer.receive(&other).await.unwrap()["type"], "new");

        // Memberships older than group_expiry are dropped.
        tokio::time::sleep(Duration::from_secs(7200)).await;
        layer.group_send("g", message("late")).await.unwrap();
        assert!(tokio::time::timeout(second, layer.receive(&other)).await.is_err());
    }

    #[tokio::test]
    async fn close_wakes_receivers() {
        let layer = Arc::new(InMemoryLayer::new());
        let channel = layer.new_channel("specific.").await.unwrap();
        let receiver = tokio::spawn({
            let layer = layer.clone();
            async move { layer.receive(&channel).await }
        });
        tokio::task::yield_now().await;
        layer.close().await.unwrap();
        assert!(matches!(receiver.await.unwrap(), Err(LayerError::Closed)));
        assert!(matches!(
            layer.send("x", message("x")).await,
            Err(LayerError::Closed)
        ));
    }

    #[tokio::test]
    async fn a_receive_survives_its_channel_being_dropped() {
        let layer = Arc::new(InMemoryLayer::new());
        for drop_channel in [true, false] {
            let receiver = tokio::spawn({
                let layer = layer.clone();
                async move { layer.receive("jobs").await }
            });
            tokio::task::yield_now().await;
            if drop_channel {
                layer.delete_channel("jobs").await.unwrap();
            } else {
                layer.flush().await.unwrap();
            }
            layer.send("jobs", message("late")).await.unwrap();
            let received = tokio::time::timeout(Duration::from_secs(1), receiver).await;
            assert_eq!(received.unwrap().unwrap().unwrap()["type"], "late");
        }
    }

    #[tokio::test]
    async fn channel_name() {
        let channel = InMemoryLayer::new().new_channel("specific.").await.unwrap();
        assert_eq!(channel.len(), "specific..inmemory!".len() + 12);
        assert!(channel.starts_with("specific..inmemory!"));
        valid_channel_name(&channel).unwrap();
    }

    #[tokio::test]
    async fn dropped_receive_loses_nothing() {
        let layer = InMemoryLayer::new();
        let channel = layer.new_channel("specific.").await.unwrap();
        for _ in 0..3 {
            let waited = tokio::time::timeout(Duration::from_millis(5), layer.receive(&channel));
            assert!(waited.await.is_err());
        }
        layer.send(&channel, message("one")).await.unwrap();
        layer.send(&channel, message("two")).await.unwrap();
        assert_eq!(layer.receive(&channel).await.unwrap()["type"], "one");
        assert_eq!(layer.receive(&channel).await.unwrap()["type"], "two");
    }
}
