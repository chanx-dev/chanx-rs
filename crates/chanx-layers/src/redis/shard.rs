use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::StreamExt;
use redis::aio::{ConnectionLike, MultiplexedConnection, PubSubSink, PubSubStream};
use redis::{AsyncConnectionConfig, Client, ProtocolVersion, PushInfo, PushKind, RedisResult, Value};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use super::host::{CONNECT_TIMEOUT, Connector, RESPONSE_TIMEOUT, Source, lost_connection};
use super::{Inner, backend};
use crate::util::{Either, lock, race};
use crate::{LayerError, Result};

const MIN_BACKOFF: Duration = Duration::from_millis(50);
const MAX_BACKOFF: Duration = Duration::from_secs(2);
/// How long the subscription connection stays silent before it is pinged.
const KEEPALIVE: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 15 });

type Ack = std::result::Result<(), String>;

/// A subscription Redis has not acknowledged yet.
pub(super) struct Pending(oneshot::Receiver<Ack>);

struct Subscription {
    /// Tells this subscription from an earlier one of the same name.
    id: u64,
    acked: bool,
    waiters: Vec<oneshot::Sender<Ack>>,
}

impl Subscription {
    fn ack(&mut self) {
        self.acked = true;
        self.settle(Ok(()));
    }

    fn settle(&mut self, ack: Ack) {
        for waiter in self.waiters.drain(..) {
            let _ = waiter.send(ack.clone());
        }
    }
}

#[derive(Default)]
struct State {
    subs: HashMap<String, Subscription>,
    next_id: u64,
    /// The live subscription connection, None while it is down.
    sink: Option<Sink>,
    /// Bumped whenever the subscription connection changes.
    generation: u64,
    task: Option<JoinHandle<()>>,
}

/// The sending half of the subscription connection.
#[derive(Clone)]
enum Sink {
    Channels(PubSubSink),
    /// Sharded pub/sub: the redis crate has no connection type for it outside
    /// a cluster, so the commands go raw over RESP3, whose confirmations and
    /// messages arrive as pushes.
    ShardChannels(MultiplexedConnection),
}

impl Sink {
    async fn subscribe(mut self, names: Vec<String>) -> RedisResult<()> {
        match &mut self {
            Self::Channels(sink) => sink.subscribe(&names).await,
            Self::ShardChannels(connection) => {
                // One name per command: a raw command is completed by its first confirmation.
                let mut commands = redis::pipe();
                for name in &names {
                    commands.cmd("SSUBSCRIBE").arg(name);
                }
                commands.exec_async(connection).await
            }
        }
    }

    async fn unsubscribe(mut self, name: String) -> RedisResult<()> {
        match &mut self {
            Self::Channels(sink) => sink.unsubscribe(&name).await,
            Self::ShardChannels(connection) => {
                // redis 1.8 hands the confirmation of a raw SUNSUBSCRIBE to the push
                // receiver only and leaves the command unanswered (redis-rs issue 2533),
                // so a PING rides along and answers for both.
                let mut commands = redis::pipe();
                commands.cmd("SUNSUBSCRIBE").arg(&name).cmd("PING");
                connection.req_packed_commands(&commands, 0, 1).await.map(drop)
            }
        }
    }

    /// Pings until the server stops answering. A peer that vanished without
    /// closing the connection (a dropped route, a frozen server) never ends
    /// the stream of messages, so nothing else would notice.
    async fn unanswered(mut self) -> String {
        loop {
            sleep(KEEPALIVE).await;
            let ping = async {
                match &mut self {
                    Self::Channels(sink) => sink.ping::<Value>().await,
                    Self::ShardChannels(connection) => redis::cmd("PING").query_async(connection).await,
                }
            };
            match timeout(RESPONSE_TIMEOUT, ping).await {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => return error.to_string(),
                Err(_) => return format!("no answer to PING within {RESPONSE_TIMEOUT:?}"),
            }
        }
    }
}

/// The receiving half of the subscription connection.
enum Incoming {
    Channels(PubSubStream),
    ShardChannels(UnboundedReceiver<PushInfo>),
}

impl Incoming {
    /// Hands messages to the layer until the connection ends.
    async fn deliver(&mut self, inner: &Inner) {
        match self {
            Self::Channels(stream) => {
                while let Some(message) = stream.next().await {
                    inner.deliver(message.get_channel_name(), message.get_payload_bytes());
                }
            }
            Self::ShardChannels(pushes) => {
                while let Some(push) = pushes.recv().await {
                    match (push.kind, push.data.as_slice()) {
                        (PushKind::SMessage, [Value::BulkString(name), Value::BulkString(data)]) => {
                            inner.deliver(&String::from_utf8_lossy(name), data);
                        }
                        (PushKind::Disconnection, _) => return,
                        _ => {}
                    }
                }
            }
        }
    }
}

/// One Redis host: a connection that publishes and a connection that owns the
/// host's subscriptions, with its receive loop.
pub(super) struct Shard {
    index: usize,
    source: Source,
    /// SSUBSCRIBE and SPUBLISH instead of SUBSCRIBE and PUBLISH.
    sharded: bool,
    publisher: Connector,
    state: Mutex<State>,
}

/// Polls a future once, so that the command it sends on its first poll is
/// queued before the caller releases its lock: commands reach Redis in the
/// order the subscriptions changed.
fn start<F>(future: F) -> impl Future<Output = F::Output>
where
    F: Future,
{
    let mut future = Box::pin(future);
    let first = match future.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    };
    async move {
        match first {
            Some(output) => output,
            None => future.await,
        }
    }
}

impl Shard {
    pub(super) fn new(index: usize, source: Source, sharded: bool) -> Self {
        Self {
            index,
            publisher: Connector::new(source.clone(), RESPONSE_TIMEOUT),
            source,
            sharded,
            state: Mutex::default(),
        }
    }

    pub(super) async fn publish(&self, channel: &str, data: &[u8]) -> Result<()> {
        let mut publish = redis::cmd(if self.sharded { "SPUBLISH" } else { "PUBLISH" });
        publish.arg(channel).arg(data);
        self.publisher.query(&publish).await
    }

    async fn connect(&self) -> RedisResult<(Sink, Incoming)> {
        let client = self.source.client().await?;
        if !self.sharded {
            let (sink, stream) = client.get_async_pubsub().await?.split();
            return Ok((Sink::Channels(sink), Incoming::Channels(stream)));
        }
        let info = client.get_connection_info().clone();
        let settings = info.redis_settings().clone().set_protocol(ProtocolVersion::RESP3);
        let (sender, pushes) = unbounded_channel();
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(CONNECT_TIMEOUT))
            .set_response_timeout(Some(RESPONSE_TIMEOUT))
            .set_push_sender(sender);
        let connection = Client::open(info.set_redis_settings(settings))?
            .get_multiplexed_async_connection_with_config(&config)
            .await?;
        Ok((Sink::ShardChannels(connection), Incoming::ShardChannels(pushes)))
    }

    /// Registers the subscription and returns what [`acknowledged`] waits on,
    /// None when Redis acknowledged it already. It never waits, so the layer
    /// calls it under its own lock, in one step with the membership change.
    ///
    /// [`acknowledged`]: Self::acknowledged
    pub(super) fn subscribe(self: &Arc<Self>, inner: &Arc<Inner>, name: &str) -> Result<Option<Pending>> {
        let mut state = lock(&self.state);
        // Checked under the lock: close cannot run between this and the loop's start.
        if inner.closed.is_closed() {
            return Err(LayerError::Closed);
        }
        if state.subs.get(name).is_some_and(|sub| sub.acked) {
            return Ok(None);
        }
        let (waiter, acked) = oneshot::channel();
        if let Some(sub) = state.subs.get_mut(name) {
            sub.waiters.push(waiter);
        } else {
            let id = state.next_id;
            state.next_id += 1;
            let sub = Subscription {
                id,
                acked: false,
                waiters: vec![waiter],
            };
            state.subs.insert(name.to_string(), sub);
            // Without a connection, the loop subscribes when it has one.
            if let Some(sink) = state.sink.clone() {
                let (shard, generation, name) = (self.clone(), state.generation, name.to_string());
                let command = start(sink.subscribe(vec![name.clone()]));
                tokio::spawn(async move {
                    let result = command.await;
                    shard.confirm(&name, id, generation, result);
                });
            }
        }
        if state.task.is_none() {
            state.task = Some(tokio::spawn(self.clone().run(inner.clone())));
        }
        Ok(Some(Pending(acked)))
    }

    /// Returns once Redis acknowledged the subscription.
    pub(super) async fn acknowledged(inner: &Inner, name: &str, pending: Option<Pending>) -> Result<()> {
        let Some(Pending(acked)) = pending else {
            return Ok(());
        };
        let wait = inner.subscribe_timeout;
        match timeout(wait, race(inner.closed.wait(), acked)).await {
            Ok(Either::Right(Ok(Ok(())))) => Ok(()),
            Ok(Either::Right(Ok(Err(reason)))) => Err(backend(reason)),
            Ok(Either::Left(())) | Ok(Either::Right(Err(_))) => Err(LayerError::Closed),
            Err(_) => Err(backend(format!(
                "no SUBSCRIBE acknowledgement for {name} within {wait:?}"
            ))),
        }
    }

    /// Settles a SUBSCRIBE sent outside the loop.
    fn confirm(&self, name: &str, id: u64, generation: u64, result: RedisResult<()>) {
        let mut state = lock(&self.state);
        if state.generation != generation || state.subs.get(name).is_none_or(|sub| sub.id != id) {
            return;
        }
        match result {
            Ok(()) => {
                if let Some(sub) = state.subs.get_mut(name) {
                    sub.ack();
                }
            }
            // The loop resubscribes once it has reconnected.
            Err(error) if lost_connection(&error) => {}
            Err(error) => {
                if let Some(mut sub) = state.subs.remove(name) {
                    sub.settle(Err(format!("SUBSCRIBE {name}: {error}")));
                }
            }
        }
    }

    /// Forgets the subscription and tells Redis, without waiting for its answer.
    pub(super) fn unsubscribe(&self, name: &str) {
        let mut state = lock(&self.state);
        let Some(mut sub) = state.subs.remove(name) else {
            return;
        };
        sub.settle(Ok(()));
        if let Some(sink) = state.sink.clone() {
            let command = start(sink.unsubscribe(name.to_string()));
            // A multiplexed connection does not send a command nobody waits for.
            if self.sharded {
                tokio::spawn(command);
            }
        }
    }

    #[cfg(all(test, feature = "testing"))]
    pub(super) fn running(&self) -> bool {
        lock(&self.state).task.is_some()
    }

    pub(super) fn close(&self) {
        let mut state = lock(&self.state);
        if let Some(task) = state.task.take() {
            task.abort();
        }
        state.sink = None;
        self.publisher.close();
        state.subs.clear();
        state.generation += 1;
    }

    /// The receive loop: connects, subscribes to everything registered, hands
    /// messages to the layer, and starts over with a backoff when the
    /// connection drops.
    async fn run(self: Arc<Self>, inner: Arc<Inner>) {
        let mut failing = false;
        let mut backoff = MIN_BACKOFF;
        loop {
            let error = match timeout(CONNECT_TIMEOUT, self.connect()).await {
                Ok(Ok((sink, mut incoming))) => {
                    let error = match self.resubscribe(sink.clone()).await {
                        Ok(()) => {
                            if failing {
                                failing = false;
                                backoff = MIN_BACKOFF;
                                tracing::info!(shard = self.index, "redis layer: reconnected");
                                if let Some(on_reconnect) = &inner.on_reconnect {
                                    on_reconnect(self.index);
                                }
                            }
                            match race(incoming.deliver(&inner), sink.unanswered()).await {
                                Either::Left(()) => "connection closed".to_string(),
                                Either::Right(error) => error,
                            }
                        }
                        Err(error) => error.to_string(),
                    };
                    self.disconnected();
                    error
                }
                Ok(Err(error)) => error.to_string(),
                Err(_) => format!("no connection within {CONNECT_TIMEOUT:?}"),
            };
            if !failing {
                failing = true;
                tracing::warn!(
                    shard = self.index,
                    error,
                    "redis layer: connection lost, reconnecting"
                );
            }
            sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    /// Adopts a fresh connection and subscribes it to every registered name.
    async fn resubscribe(&self, sink: Sink) -> RedisResult<()> {
        let (generation, names, command) = {
            let mut state = lock(&self.state);
            state.generation += 1;
            state.sink = Some(sink.clone());
            let names: Vec<(String, u64)> = state
                .subs
                .iter()
                .map(|(name, sub)| (name.clone(), sub.id))
                .collect();
            let command = (!names.is_empty())
                .then(|| start(sink.subscribe(names.iter().map(|(name, _)| name.clone()).collect())));
            (state.generation, names, command)
        };
        if let Some(command) = command {
            command.await?;
        }
        let mut state = lock(&self.state);
        if state.generation == generation {
            for (name, id) in names {
                if let Some(sub) = state.subs.get_mut(&name).filter(|sub| sub.id == id) {
                    sub.ack();
                }
            }
        }
        Ok(())
    }

    fn disconnected(&self) {
        let mut state = lock(&self.state);
        state.sink = None;
        state.generation += 1;
        for sub in state.subs.values_mut() {
            sub.acked = false;
        }
    }
}
