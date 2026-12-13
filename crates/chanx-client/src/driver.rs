use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chanx::Outgoing;
use chanx_protocol::{ACTION_ERROR, ACTION_SUBSCRIBE, ACTION_UNSUBSCRIBE, close};
use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{self, Message as WsMessage};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::error::Closed;
use crate::frame::{Frame, encode};
use crate::reconnect::{ConnectionState, Reconnect, random};

pub(crate) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
pub(crate) type Inbox = Arc<AsyncMutex<mpsc::UnboundedReceiver<Frame>>>;

/// How long a close waits for the server to finish the closing handshake.
const CLOSE_GRACE: Duration = Duration::from_secs(5);

pub(crate) enum Command {
    /// A request carries the epoch it was made in: one whose connection was
    /// lost before it was written has already failed and is not sent.
    Frame {
        text: String,
        epoch: Option<u64>,
    },
    Close(u16, String),
}

pub(crate) struct Waiter {
    pub reply: oneshot::Sender<Result<Frame, Closed>>,
    /// The topic a confirmation subscribes.
    pub subscribes: Option<String>,
}

pub(crate) struct TopicRoute {
    pub frames: mpsc::UnboundedSender<Frame>,
    pub inbox: Inbox,
    /// Subscribe again after a reconnect.
    pub subscribed: bool,
}

/// Where the reader delivers frames. Every sender is dropped when the
/// connection ends for good, which is how waiting calls learn about it.
#[derive(Default)]
pub(crate) struct Routes {
    pub pending: HashMap<String, Waiter>,
    /// The refs of the frames the client sent by itself (a subscribe after a
    /// reconnect, the unsubscribe of a dropped topic), to their topics. Nobody
    /// waits for their confirmations.
    pub unattended: HashMap<String, String>,
    pub topics: HashMap<String, TopicRoute>,
    pub inbox: Option<mpsc::UnboundedSender<Frame>>,
    pub last_ref: u64,
    /// Counts the connections lost so far.
    pub epoch: u64,
    pub closed: bool,
}

impl Routes {
    pub fn next_ref(&mut self) -> String {
        self.last_ref += 1;
        self.last_ref.to_string()
    }

    fn deliver(&mut self, mut frame: Frame) {
        if let Some(reference) = frame.reference() {
            if let Some(topic) = self.unattended.remove(reference) {
                if frame.action() != ACTION_ERROR {
                    return;
                }
                // Nobody waits for this refusal: the topic's handle reads it.
                if let Some(route) = self.topics.get_mut(&topic) {
                    route.subscribed = false;
                    let _ = route.frames.send(frame);
                }
                return;
            }
            if let Some(waiter) = self.pending.remove(reference) {
                let confirmed = frame.action() != ACTION_ERROR;
                match waiter.reply.send(Ok(frame)) {
                    Ok(()) => {
                        let subscribed = waiter.subscribes.filter(|_| confirmed);
                        if let Some(route) = subscribed.and_then(|topic| self.topics.get_mut(&topic)) {
                            route.subscribed = true;
                        }
                        return;
                    }
                    // The request was cancelled as its reply arrived.
                    Err(unclaimed) => frame = unclaimed.expect("sent as Ok"),
                }
            }
        }
        let inbox = match frame.topic().and_then(|topic| self.topics.get(topic)) {
            Some(route) => Some(&route.frames),
            None => self.inbox.as_ref(),
        };
        if let Some(inbox) = inbox {
            let _ = inbox.send(frame);
        }
    }

    /// Fails what waited on the lost connection.
    fn interrupt(&mut self, lost: &Closed) {
        self.epoch += 1;
        self.unattended.clear();
        for (_, waiter) in self.pending.drain() {
            let _ = waiter.reply.send(Err(lost.clone()));
        }
    }

    /// Forgets a topic whose last handle is gone. Returns the unsubscribe to
    /// send when the server still counts the subscription.
    pub fn release(&mut self, topic: &str) -> Option<String> {
        let route = self.topics.remove(topic)?;
        if !route.subscribed {
            return None;
        }
        let reference = self.next_ref();
        let unsubscribe = Outgoing::new(ACTION_UNSUBSCRIBE, Value::Null);
        let text = encode(&unsubscribe, Some(topic), Some(&reference));
        self.unattended.insert(reference, topic.to_string());
        Some(text)
    }

    /// The subscribes that restore the topics on a new connection.
    fn resubscribe(&mut self) -> Vec<String> {
        let subscribe = Outgoing::new(ACTION_SUBSCRIBE, Value::Null);
        let mut topics: Vec<String> = self
            .topics
            .iter()
            .filter(|(_, route)| route.subscribed)
            .map(|(name, _)| name.clone())
            .collect();
        topics.sort();
        topics
            .into_iter()
            .map(|topic| {
                let reference = self.next_ref();
                let text = encode(&subscribe, Some(&topic), Some(&reference));
                self.unattended.insert(reference, topic);
                text
            })
            .collect()
    }
}

pub(crate) fn lock(routes: &Mutex<Routes>) -> MutexGuard<'_, Routes> {
    routes.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) fn dropped() -> Closed {
    Closed {
        code: None,
        reason: String::new(),
    }
}

/// Runs when the driver stops, however it stops: publishes how the connection
/// ended, then releases everything waiting on it.
pub(crate) struct End {
    pub routes: Arc<Mutex<Routes>>,
    pub closed: watch::Sender<Option<Closed>>,
    pub state: watch::Sender<ConnectionState>,
    pub how: Option<Closed>,
}

impl Drop for End {
    fn drop(&mut self) {
        self.closed
            .send_replace(Some(self.how.take().unwrap_or_else(dropped)));
        self.state.send_replace(ConnectionState::Closed);
        let mut routes = lock(&self.routes);
        routes.closed = true;
        routes.inbox = None;
        routes.pending.clear();
        routes.unattended.clear();
        routes.topics.clear();
    }
}

/// The task behind a client: it owns the socket, and replaces it when the
/// client reconnects.
pub(crate) struct Driver {
    // Dropped first, so a sender that finds the outbox gone can read why.
    pub end: End,
    pub outbox: mpsc::Receiver<Command>,
    /// True once a close was asked for; an error once every handle is gone.
    pub closing: watch::Receiver<bool>,
    pub request: Request,
    pub reconnect: Option<Reconnect>,
}

/// Close codes 4400 to 4499 are a refused authentication (4000 + the HTTP
/// status), which trying again cannot change.
fn refused(lost: &Closed) -> bool {
    lost.code.is_some_and(|code| (4400..4500).contains(&code))
}

impl Driver {
    pub async fn run(mut self, mut socket: Socket) {
        let mut epoch = 0;
        let mut greeting = Vec::new();
        loop {
            let (lost, deliberate) = self.serve(socket, epoch, greeting).await;
            let retry = !deliberate && self.reconnect.is_some() && !refused(&lost) && !self.stopping();
            if retry {
                // Before the requests fail, so their callers find the state changed.
                self.announce(ConnectionState::Reconnecting { attempt: 1 });
                lock(&self.end.routes).interrupt(&lost);
                epoch += 1;
            }
            self.end.how = Some(lost);
            if !retry {
                return;
            }
            let Some(next) = self.redial().await else {
                return;
            };
            socket = next;
            greeting = lock(&self.end.routes).resubscribe();
        }
    }

    fn announce(&self, next: ConnectionState) {
        self.end.state.send_if_modified(|state| {
            let changed = *state != next;
            *state = next;
            changed
        });
    }

    fn stopping(&self) -> bool {
        *self.closing.borrow() || self.closing.has_changed().is_err()
    }

    /// Moves frames until the connection ends; true when this side ended it.
    async fn serve(&mut self, socket: Socket, epoch: u64, greeting: Vec<String>) -> (Closed, bool) {
        let (mut sink, stream) = socket.split();
        let reading = read(stream, &self.end.routes);
        tokio::pin!(reading);
        // A peer that stopped reading can block a write for good. Once a close is
        // asked for, or every handle is gone, the write gets the grace and no more.
        let mut closing = self.closing.clone();
        let overdue = async move {
            let _ = closing.wait_for(|closing| *closing).await;
            tokio::time::sleep(CLOSE_GRACE).await;
        };
        tokio::pin!(overdue);
        let mut greeting = greeting.into_iter();
        let mut announced = false;
        let close = loop {
            let text = match greeting.next() {
                Some(text) => text,
                None => {
                    if !announced {
                        announced = true;
                        self.announce(ConnectionState::Open);
                    }
                    tokio::select! {
                        how = &mut reading => return (how, false),
                        command = self.outbox.recv() => match command {
                            Some(Command::Frame { text, epoch: made }) => {
                                if made.is_some_and(|made| made != epoch) {
                                    continue;
                                }
                                text
                            }
                            Some(Command::Close(code, reason)) => break Some((code, reason)),
                            // Every handle was dropped.
                            None => break Some((close::NORMAL, String::new())),
                        },
                    }
                }
            };
            tokio::select! {
                how = &mut reading => return (how, false),
                sent = sink.send(WsMessage::Text(text.into())) => if sent.is_err() {
                    break None;
                },
                _ = &mut overdue => return (dropped(), true),
            }
        };
        let deliberate = close.is_some();
        let finish = async {
            if let Some((code, reason)) = close {
                let frame = CloseFrame {
                    code: code.into(),
                    reason: reason.into(),
                };
                tokio::select! {
                    how = &mut reading => return how,
                    _ = sink.send(WsMessage::Close(Some(frame))) => {}
                }
            }
            reading.await
        };
        let how = tokio::time::timeout(CLOSE_GRACE, finish)
            .await
            .unwrap_or_else(|_| dropped());
        (how, deliberate)
    }

    /// Dials until a handshake succeeds; `None` once the attempts run out or
    /// the client is closed.
    async fn redial(&mut self) -> Option<Socket> {
        let policy = self.reconnect.clone()?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            if !policy.allows(attempt) {
                return None;
            }
            self.announce(ConnectionState::Reconnecting { attempt });
            let request = &self.request;
            let dial = async {
                tokio::time::sleep(policy.delay(attempt, random())).await;
                connect_async(request.clone()).await
            };
            tokio::select! {
                _ = self.closing.wait_for(|closing| *closing) => return None,
                dialed = dial => if let Ok((socket, _)) = dialed {
                    return Some(socket);
                },
            }
        }
    }
}

/// Delivers frames until the connection ends and reports how it ended.
async fn read(mut stream: SplitStream<Socket>, routes: &Mutex<Routes>) -> Closed {
    let mut how = None;
    loop {
        match stream.next().await {
            Some(Ok(WsMessage::Text(text))) => {
                if let Some(frame) = Frame::parse(text.as_str()) {
                    lock(routes).deliver(frame);
                }
            }
            Some(Ok(WsMessage::Close(frame))) => {
                how = Some(match frame {
                    Some(frame) => Closed {
                        code: Some(frame.code.into()),
                        reason: frame.reason.to_string(),
                    },
                    None => dropped(),
                });
            }
            Some(Ok(_)) => {}
            Some(Err(tungstenite::Error::ConnectionClosed)) | None => break,
            Some(Err(err)) => {
                how.get_or_insert_with(|| Closed {
                    code: None,
                    reason: err.to_string(),
                });
                break;
            }
        }
    }
    how.unwrap_or_else(dropped)
}
