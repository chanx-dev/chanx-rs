use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::StreamExt;
use redis::aio::{ConnectionManager, ConnectionManagerConfig, PubSubSink};
use redis::{Client, RedisError};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use super::{Inner, backend};
use crate::util::{Either, lock, race};
use crate::{LayerError, Result};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(3);
const MIN_BACKOFF: Duration = Duration::from_millis(50);
const MAX_BACKOFF: Duration = Duration::from_secs(2);

type Ack = std::result::Result<(), String>;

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
    sink: Option<PubSubSink>,
    /// Bumped whenever the subscription connection changes.
    generation: u64,
    task: Option<JoinHandle<()>>,
    publisher: Option<ConnectionManager>,
}

/// One Redis host: a connection that publishes and a connection that owns the
/// host's subscriptions, with its receive loop.
pub(super) struct Shard {
    index: usize,
    client: Client,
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
    let first = match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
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
    pub(super) fn new(index: usize, host: &str) -> Result<Self> {
        let client = Client::open(host).map_err(|e| backend(format!("host {index}: {e}")))?;
        let config = ConnectionManagerConfig::new()
            .set_number_of_retries(3)
            .set_max_delay(Duration::from_millis(500))
            .set_connection_timeout(Some(CONNECT_TIMEOUT))
            .set_response_timeout(Some(RESPONSE_TIMEOUT));
        let publisher = ConnectionManager::new_lazy_with_config(client.clone(), config)
            .map_err(|e| backend(format!("host {index}: {e}")))?;
        let state = State {
            publisher: Some(publisher),
            ..Default::default()
        };
        Ok(Self {
            index,
            client,
            state: Mutex::new(state),
        })
    }

    pub(super) async fn publish(&self, channel: &str, data: &[u8]) -> Result<()> {
        let publisher = lock(&self.state).publisher.clone();
        let mut publisher = publisher.ok_or(LayerError::Closed)?;
        redis::cmd("PUBLISH")
            .arg(channel)
            .arg(data)
            .exec_async(&mut publisher)
            .await
            .map_err(backend)
    }

    /// Returns once Redis acknowledged the subscription.
    pub(super) async fn subscribe(self: &Arc<Self>, inner: &Arc<Inner>, name: &str) -> Result<()> {
        let acked = {
            let mut state = lock(&self.state);
            // Checked under the lock: close cannot run between this and the loop's start.
            if inner.closed.is_closed() {
                return Err(LayerError::Closed);
            }
            if state.subs.get(name).is_some_and(|sub| sub.acked) {
                return Ok(());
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
                if let Some(mut sink) = state.sink.clone() {
                    let (shard, generation, name) =
                        (self.clone(), state.generation, name.to_string());
                    let command = start({
                        let name = name.clone();
                        async move { sink.subscribe(&name).await }
                    });
                    tokio::spawn(async move {
                        let result = command.await;
                        shard.confirm(&name, id, generation, result);
                    });
                }
            }
            if state.task.is_none() {
                state.task = Some(tokio::spawn(self.clone().run(inner.clone())));
            }
            acked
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
    fn confirm(&self, name: &str, id: u64, generation: u64, result: redis::RedisResult<()>) {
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
        if let Some(mut sink) = state.sink.clone() {
            let name = name.to_string();
            drop(start(async move { sink.unsubscribe(&name).await }));
        }
    }

    #[cfg(test)]
    pub(super) fn running(&self) -> bool {
        lock(&self.state).task.is_some()
    }

    pub(super) fn close(&self) {
        let mut state = lock(&self.state);
        if let Some(task) = state.task.take() {
            task.abort();
        }
        state.sink = None;
        state.publisher = None;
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
            let error = match timeout(CONNECT_TIMEOUT, self.client.get_async_pubsub()).await {
                Ok(Ok(pubsub)) => {
                    let (sink, mut stream) = pubsub.split();
                    let error = match self.resubscribe(sink).await {
                        Ok(()) => {
                            if failing {
                                failing = false;
                                backoff = MIN_BACKOFF;
                                tracing::info!(shard = self.index, "redis layer: reconnected");
                                if let Some(on_reconnect) = &inner.on_reconnect {
                                    on_reconnect(self.index);
                                }
                            }
                            while let Some(message) = stream.next().await {
                                inner.deliver(
                                    message.get_channel_name(),
                                    message.get_payload_bytes(),
                                );
                            }
                            "connection closed".to_string()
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
    async fn resubscribe(&self, sink: PubSubSink) -> redis::RedisResult<()> {
        let (generation, names, command) = {
            let mut state = lock(&self.state);
            state.generation += 1;
            state.sink = Some(sink.clone());
            let names: Vec<(String, u64)> = state
                .subs
                .iter()
                .map(|(name, sub)| (name.clone(), sub.id))
                .collect();
            let command = (!names.is_empty()).then(|| {
                let channels: Vec<String> = names.iter().map(|(name, _)| name.clone()).collect();
                let mut sink = sink;
                start(async move { sink.subscribe(&channels).await })
            });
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

fn lost_connection(error: &RedisError) -> bool {
    error.is_io_error() || error.is_connection_dropped() || error.is_unrecoverable_error()
}
