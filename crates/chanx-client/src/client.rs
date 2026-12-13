use std::sync::{Arc, Mutex};
use std::time::Duration;

use chanx::{IntoOutgoing, Outgoing};
use chanx_protocol::{ACTION_ERROR, close};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};

use crate::driver::{Command, Driver, End, Inbox, Routes, TopicRoute, Waiter, dropped, lock};
use crate::error::{Closed, Error, RequestError, Result};
use crate::frame::{Decode, Frame, encode};
use crate::reconnect::{ConnectionState, Reconnect};
use crate::topic::Topic;
use crate::url;

/// Frames a client holds for the writer, among them the ones sent while it
/// reconnects.
const OUTBOX: usize = 64;

/// Configures a connection; start with [`Client::builder`].
#[derive(Debug, Clone)]
#[must_use = "a builder does nothing until connect"]
pub struct ClientBuilder {
    url: String,
    path: Option<String>,
    params: Vec<(String, String)>,
    query: Vec<(String, String)>,
    headers: Vec<(String, String)>,
    request_timeout: Option<Duration>,
    reconnect: Option<Reconnect>,
}

impl ClientBuilder {
    /// Appends a route address to the base URL: `/ws/chat/{room}`.
    pub fn path(mut self, address: impl Into<String>) -> Self {
        self.path = Some(address.into());
        self
    }

    /// Fills a `{name}` placeholder of the address.
    pub fn param(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.params.push((name.into(), value.into()));
        self
    }

    /// Adds a URL query parameter.
    pub fn query(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.query.push((name.into(), value.into()));
        self
    }

    /// Adds a handshake header.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Sends `Authorization: Bearer <token>` with the handshake.
    pub fn bearer(self, token: impl AsRef<str>) -> Self {
        self.header("Authorization", format!("Bearer {}", token.as_ref()))
    }

    /// Fails a request, subscribe or unsubscribe not answered within `limit`
    /// with [`Error::Timeout`]. Without it they wait as long as the
    /// connection lasts.
    pub fn request_timeout(mut self, limit: Duration) -> Self {
        self.request_timeout = Some(limit);
        self
    }

    /// Reconnects after an unexpected close, as the policy says. Without it
    /// the first close is final.
    pub fn reconnect(mut self, policy: Reconnect) -> Self {
        self.reconnect = Some(policy);
        self
    }

    /// The URL [`ClientBuilder::connect`] dials.
    pub fn url(&self) -> Result<String> {
        url::build(&self.url, self.path.as_deref(), &self.params, &self.query)
    }

    pub async fn connect(self) -> Result<Client> {
        let url = self.url()?;
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|err| Error::Config(format!("invalid URL {url:?}: {err}")))?;
        for (name, value) in &self.headers {
            let header: HeaderName = name
                .parse()
                .map_err(|_| Error::Config(format!("invalid header name {name:?}")))?;
            let value: HeaderValue = value
                .parse()
                .map_err(|_| Error::Config(format!("invalid value for header {name:?}")))?;
            request.headers_mut().append(header, value);
        }
        let (socket, _) = connect_async(request.clone())
            .await
            .map_err(|err| Error::Connect(err.into()))?;
        let (commands, outbox) = mpsc::channel(OUTBOX);
        let (inbox_tx, inbox_rx) = mpsc::unbounded_channel();
        let (closed_tx, closed) = watch::channel(None);
        let (state_tx, state) = watch::channel(ConnectionState::Open);
        let (closing, closing_rx) = watch::channel(false);
        let routes = Arc::new(Mutex::new(Routes {
            inbox: Some(inbox_tx),
            ..Routes::default()
        }));
        let driver = Driver {
            end: End {
                routes: routes.clone(),
                closed: closed_tx,
                state: state_tx,
                how: None,
            },
            outbox,
            closing: closing_rx,
            request,
            reconnect: self.reconnect,
        };
        tokio::spawn(driver.run(socket));
        let shared = Shared {
            commands,
            routes,
            inbox: Arc::new(AsyncMutex::new(inbox_rx)),
            closed,
            state,
            closing,
            request_timeout: self.request_timeout,
        };
        Ok(Client {
            shared: Arc::new(shared),
        })
    }
}

/// What a request does to its topic's subscription.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Plain,
    Subscribe,
    Unsubscribe,
}

/// A connection to one chanx route. Clones share the connection, which closes
/// when the last one is dropped.
#[derive(Clone)]
pub struct Client {
    shared: Arc<Shared>,
}

struct Shared {
    commands: mpsc::Sender<Command>,
    routes: Arc<Mutex<Routes>>,
    inbox: Inbox,
    closed: watch::Receiver<Option<Closed>>,
    state: watch::Receiver<ConnectionState>,
    closing: watch::Sender<bool>,
    request_timeout: Option<Duration>,
}

impl Client {
    /// Connects to a full URL: `ws://host/ws/chat/lobby`.
    pub async fn connect(url: impl Into<String>) -> Result<Self> {
        Self::builder(url).connect().await
    }

    /// Starts from a base URL (ws, wss, http, https or a bare host) to add a
    /// path, parameters and headers to.
    pub fn builder(url: impl Into<String>) -> ClientBuilder {
        ClientBuilder {
            url: url.into(),
            path: None,
            params: Vec::new(),
            query: Vec::new(),
            headers: Vec::new(),
            request_timeout: None,
            reconnect: None,
        }
    }

    /// Sends a message without waiting for an answer.
    pub async fn send(&self, message: impl IntoOutgoing) -> Result<()> {
        self.write(None, message).await
    }

    /// Sends a message with a fresh `ref` and returns the frame echoing it,
    /// decoded as `R`: a message type, an enum of the possible replies, or
    /// [`Frame`] to keep the envelope. An `error` reply is
    /// [`Error::Request`].
    pub async fn request<R: Decode>(&self, message: impl IntoOutgoing) -> Result<R> {
        Ok(R::decode(
            self.request_frame(None, message, Kind::Plain, None).await?,
        )?)
    }

    /// [`Client::request`] that fails with [`Error::Timeout`] when no reply
    /// came within `limit`, whatever the builder's timeout. A reply that
    /// comes later is an ordinary pushed frame.
    pub async fn request_timeout<R: Decode>(&self, message: impl IntoOutgoing, limit: Duration) -> Result<R> {
        let reply = self.request_frame(None, message, Kind::Plain, Some(limit));
        Ok(R::decode(reply.await?)?)
    }

    /// Returns the next frame not taken by a request or a topic handle. After
    /// the connection ends it drains what was received, then fails with
    /// [`Error::Closed`].
    pub async fn receive(&self) -> Result<Frame> {
        self.receive_from(&self.shared.inbox).await
    }

    /// A handle on a topic multiplexed over this connection. Handles for the
    /// same name share one inbox. Dropping the last one unsubscribes.
    pub fn topic(&self, name: impl Into<String>) -> Topic {
        let name = name.into();
        let mut routes = lock(&self.shared.routes);
        let inbox = match routes.topics.get(&name) {
            Some(route) => route.inbox.clone(),
            None => {
                let (frames, rx) = mpsc::unbounded_channel();
                let inbox = Arc::new(AsyncMutex::new(rx));
                if !routes.closed {
                    let route = TopicRoute {
                        frames,
                        inbox: inbox.clone(),
                        subscribed: false,
                    };
                    routes.topics.insert(name.clone(), route);
                }
                inbox
            }
        };
        drop(routes);
        Topic::new(self.clone(), name, inbox)
    }

    /// Called as a topic handle is dropped: the last one takes the topic's
    /// route with it and, when subscribed, unsubscribes.
    pub(crate) fn release_topic(&self, name: &str, inbox: &Inbox) {
        let mut routes = lock(&self.shared.routes);
        let last = routes
            .topics
            .get(name)
            // The route holds the only other reference.
            .is_some_and(|route| Arc::ptr_eq(&route.inbox, inbox) && Arc::strong_count(inbox) == 2);
        if last && let Some(text) = routes.release(name) {
            // Not waited for: a full outbox leaves the subscription to the server.
            let _ = self
                .shared
                .commands
                .try_send(Command::Frame { text, epoch: None });
        }
    }

    /// Closes with code 1000 and waits for the connection to end.
    pub async fn close(&self) -> Closed {
        self.close_with(close::NORMAL, "").await
    }

    /// Closes with a code and reason and waits for the connection to end.
    /// While reconnecting there is nothing to close: the attempts stop.
    pub async fn close_with(&self, code: u16, reason: impl Into<String>) -> Closed {
        self.shared.closing.send_replace(true);
        // A failed send means the writer is gone, so the end is already near.
        let _ = self
            .shared
            .commands
            .send(Command::Close(code, reason.into()))
            .await;
        self.closed().await
    }

    /// Waits for the connection to end and reports how.
    pub async fn closed(&self) -> Closed {
        let mut closed = self.shared.closed.clone();
        match closed.wait_for(Option::is_some).await {
            Ok(how) => how.clone().unwrap_or_else(dropped),
            Err(_) => dropped(),
        }
    }

    /// How the connection ended, `None` while it is open or reconnecting.
    pub fn close_status(&self) -> Option<Closed> {
        self.shared.closed.borrow().clone()
    }

    pub fn state(&self) -> ConnectionState {
        *self.shared.state.borrow()
    }

    /// Follows [`Client::state`]. A watch keeps the latest state only, so
    /// one that lasted an instant can go unseen.
    pub fn watch_state(&self) -> watch::Receiver<ConnectionState> {
        self.shared.state.clone()
    }

    pub(crate) async fn write(&self, topic: Option<&str>, message: impl IntoOutgoing) -> Result<()> {
        let message: Outgoing = message.into_outgoing().map_err(Error::Encode)?;
        self.enqueue(encode(&message, topic, None), None).await
    }

    async fn enqueue(&self, text: String, epoch: Option<u64>) -> Result<()> {
        if let Some(closed) = self.close_status() {
            return Err(closed.into());
        }
        self.shared
            .commands
            .send(Command::Frame { text, epoch })
            .await
            .map_err(|_| self.closed_error())
    }

    pub(crate) async fn request_frame(
        &self,
        topic: Option<&str>,
        message: impl IntoOutgoing,
        kind: Kind,
        limit: Option<Duration>,
    ) -> Result<Frame> {
        let exchange = self.exchange(topic, message, kind);
        match limit.or(self.shared.request_timeout) {
            Some(limit) => tokio::time::timeout(limit, exchange)
                .await
                .unwrap_or(Err(Error::Timeout(limit))),
            None => exchange.await,
        }
    }

    async fn exchange(&self, topic: Option<&str>, message: impl IntoOutgoing, kind: Kind) -> Result<Frame> {
        let message: Outgoing = message.into_outgoing().map_err(Error::Encode)?;
        let (reply, answered) = oneshot::channel();
        let (reference, epoch) = {
            let mut routes = lock(&self.shared.routes);
            if routes.closed {
                return Err(self.closed_error());
            }
            if kind == Kind::Unsubscribe
                && let Some(route) = topic.and_then(|topic| routes.topics.get_mut(topic))
            {
                route.subscribed = false;
            }
            let subscribes = topic.filter(|_| kind == Kind::Subscribe).map(str::to_string);
            let reference = routes.next_ref();
            routes
                .pending
                .insert(reference.clone(), Waiter { reply, subscribes });
            (reference, routes.epoch)
        };
        // Forgets the ref when the caller gives up.
        let _pending = Pending {
            routes: &self.shared.routes,
            reference: &reference,
        };
        self.enqueue(encode(&message, topic, Some(&reference)), Some(epoch))
            .await?;
        let frame = match answered.await {
            Ok(answer) => answer?,
            Err(_) => return Err(self.closed_error()),
        };
        if frame.action() == ACTION_ERROR {
            return Err(RequestError {
                payload: frame.payload().clone(),
            }
            .into());
        }
        Ok(frame)
    }

    pub(crate) async fn receive_from(&self, inbox: &Inbox) -> Result<Frame> {
        inbox.lock().await.recv().await.ok_or_else(|| self.closed_error())
    }

    fn closed_error(&self) -> Error {
        self.close_status().unwrap_or_else(dropped).into()
    }
}

struct Pending<'a> {
    routes: &'a Mutex<Routes>,
    reference: &'a str,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        lock(self.routes).pending.remove(self.reference);
    }
}
