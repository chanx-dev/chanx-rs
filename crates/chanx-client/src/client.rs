use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use chanx::{IntoOutgoing, Outgoing};
use chanx_protocol::{ACTION_ERROR, close};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{self, Message as WsMessage};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::error::{Closed, Error, RequestError, Result};
use crate::frame::{Decode, Frame, encode};
use crate::topic::Topic;
use crate::url;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
pub(crate) type Inbox = Arc<AsyncMutex<mpsc::UnboundedReceiver<Frame>>>;

/// How long a close waits for the server to finish the closing handshake.
const CLOSE_GRACE: Duration = Duration::from_secs(5);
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
        let (socket, _) = connect_async(request)
            .await
            .map_err(|err| Error::Connect(Box::new(err)))?;
        Ok(Client::start(socket))
    }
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
    next_ref: AtomicU64,
    closed: watch::Receiver<Option<Closed>>,
}

enum Command {
    Text(String),
    Close(u16, String),
}

/// Where the reader delivers frames. It drops every sender when the
/// connection ends, which is how waiting calls learn about it.
#[derive(Default)]
struct Routes {
    pending: HashMap<String, oneshot::Sender<Frame>>,
    topics: HashMap<String, (mpsc::UnboundedSender<Frame>, Inbox)>,
    inbox: Option<mpsc::UnboundedSender<Frame>>,
    closed: bool,
}

fn lock(routes: &Mutex<Routes>) -> MutexGuard<'_, Routes> {
    routes.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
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
        }
    }

    fn start(socket: Socket) -> Self {
        let (sink, stream) = socket.split();
        let (commands, outbox) = mpsc::channel(OUTBOX);
        let (inbox_tx, inbox_rx) = mpsc::unbounded_channel();
        let (closed_tx, closed) = watch::channel(None);
        let routes = Arc::new(Mutex::new(Routes {
            inbox: Some(inbox_tx),
            ..Routes::default()
        }));
        let end = End {
            routes: routes.clone(),
            closed: closed_tx,
            how: None,
        };
        let reader = tokio::spawn(read(stream, end));
        tokio::spawn(write(sink, outbox, closed.clone(), reader));
        let shared = Shared {
            commands,
            routes,
            inbox: Arc::new(AsyncMutex::new(inbox_rx)),
            next_ref: AtomicU64::new(0),
            closed,
        };
        Self {
            shared: Arc::new(shared),
        }
    }

    /// Sends a message without waiting for an answer.
    pub async fn send(&self, message: impl IntoOutgoing) -> Result<()> {
        self.write(None, None, message).await
    }

    /// Sends a message with a fresh `ref` and returns the frame echoing it,
    /// decoded as `R`: a message type, an enum of the possible replies, or
    /// [`Frame`] to keep the envelope. An `error` reply is
    /// [`Error::Request`].
    pub async fn request<R: Decode>(&self, message: impl IntoOutgoing) -> Result<R> {
        Ok(R::decode(self.request_frame(None, message).await?)?)
    }

    /// Returns the next frame not taken by a request or a topic handle. After
    /// the connection ends it drains what was received, then fails with
    /// [`Error::Closed`].
    pub async fn receive(&self) -> Result<Frame> {
        self.receive_from(&self.shared.inbox).await
    }

    /// A handle on a topic multiplexed over this connection. Handles for the
    /// same name share one inbox.
    pub fn topic(&self, name: impl Into<String>) -> Topic {
        let name = name.into();
        let mut routes = lock(&self.shared.routes);
        let inbox = match routes.topics.get(&name) {
            Some((_, inbox)) => inbox.clone(),
            None => {
                let (tx, rx) = mpsc::unbounded_channel();
                let inbox = Arc::new(AsyncMutex::new(rx));
                if !routes.closed {
                    routes.topics.insert(name.clone(), (tx, inbox.clone()));
                }
                inbox
            }
        };
        drop(routes);
        Topic::new(self.clone(), name, inbox)
    }

    /// Closes with code 1000 and waits for the connection to end.
    pub async fn close(&self) -> Closed {
        self.close_with(close::NORMAL, "").await
    }

    /// Closes with a code and reason and waits for the connection to end.
    pub async fn close_with(&self, code: u16, reason: impl Into<String>) -> Closed {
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

    /// How the connection ended, `None` while it is open.
    pub fn close_status(&self) -> Option<Closed> {
        self.shared.closed.borrow().clone()
    }

    pub(crate) async fn write(
        &self,
        topic: Option<&str>,
        reference: Option<&str>,
        message: impl IntoOutgoing,
    ) -> Result<()> {
        let message: Outgoing = message.into_outgoing().map_err(Error::Encode)?;
        if let Some(closed) = self.close_status() {
            return Err(closed.into());
        }
        let text = encode(&message, topic, reference);
        self.shared
            .commands
            .send(Command::Text(text))
            .await
            .map_err(|_| self.closed_error())
    }

    pub(crate) async fn request_frame(
        &self,
        topic: Option<&str>,
        message: impl IntoOutgoing,
    ) -> Result<Frame> {
        let reference = (self.shared.next_ref.fetch_add(1, Ordering::Relaxed) + 1).to_string();
        let (tx, rx) = oneshot::channel();
        {
            let mut routes = lock(&self.shared.routes);
            if routes.closed {
                return Err(self.closed_error());
            }
            routes.pending.insert(reference.clone(), tx);
        }
        // Forgets the ref when the caller gives up.
        let _pending = Pending {
            routes: &self.shared.routes,
            reference: &reference,
        };
        self.write(topic, Some(&reference), message).await?;
        let frame = rx.await.map_err(|_| self.closed_error())?;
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

fn dropped() -> Closed {
    Closed {
        code: None,
        reason: String::new(),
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

/// Runs when the reader stops, however it stops: publishes how the connection
/// ended, then releases everything waiting on it.
struct End {
    routes: Arc<Mutex<Routes>>,
    closed: watch::Sender<Option<Closed>>,
    how: Option<Closed>,
}

impl Drop for End {
    fn drop(&mut self) {
        self.closed
            .send_replace(Some(self.how.take().unwrap_or_else(dropped)));
        let mut routes = lock(&self.routes);
        routes.closed = true;
        routes.inbox = None;
        routes.pending.clear();
        routes.topics.clear();
    }
}

async fn read(mut stream: SplitStream<Socket>, mut end: End) {
    loop {
        match stream.next().await {
            Some(Ok(WsMessage::Text(text))) => {
                if let Some(frame) = Frame::parse(text.as_str()) {
                    deliver(&end.routes, frame);
                }
            }
            Some(Ok(WsMessage::Close(frame))) => {
                end.how = Some(match frame {
                    Some(frame) => Closed {
                        code: Some(frame.code.into()),
                        reason: frame.reason.to_string(),
                    },
                    None => dropped(),
                });
            }
            Some(Ok(_)) => {}
            Some(Err(tungstenite::Error::ConnectionClosed)) | None => return,
            Some(Err(err)) => {
                end.how.get_or_insert_with(|| Closed {
                    code: None,
                    reason: err.to_string(),
                });
                return;
            }
        }
    }
}

fn deliver(routes: &Mutex<Routes>, mut frame: Frame) {
    let mut routes = lock(routes);
    if let Some(reply) = frame
        .reference()
        .and_then(|reference| routes.pending.remove(reference))
    {
        match reply.send(frame) {
            Ok(()) => return,
            // The request was cancelled as its reply arrived.
            Err(unclaimed) => frame = unclaimed,
        }
    }
    let inbox = match frame.topic().and_then(|topic| routes.topics.get(topic)) {
        Some((topic, _)) => Some(topic),
        None => routes.inbox.as_ref(),
    };
    if let Some(inbox) = inbox {
        let _ = inbox.send(frame);
    }
}

async fn ended(closed: &mut watch::Receiver<Option<Closed>>) {
    let _ = closed.wait_for(Option::is_some).await;
}

async fn write(
    mut sink: SplitSink<Socket, WsMessage>,
    mut outbox: mpsc::Receiver<Command>,
    mut closed: watch::Receiver<Option<Closed>>,
    reader: tokio::task::JoinHandle<()>,
) {
    let close = loop {
        tokio::select! {
            command = outbox.recv() => match command {
                Some(Command::Text(text)) => {
                    if sink.send(WsMessage::Text(text.into())).await.is_err() {
                        break None;
                    }
                }
                Some(Command::Close(code, reason)) => break Some((code, reason)),
                // Every handle was dropped.
                None => break Some((close::NORMAL, String::new())),
            },
            () = ended(&mut closed) => return,
        }
    };
    if let Some((code, reason)) = close {
        let frame = CloseFrame {
            code: code.into(),
            reason: reason.into(),
        };
        let _ = sink.send(WsMessage::Close(Some(frame))).await;
    }
    if tokio::time::timeout(CLOSE_GRACE, ended(&mut closed))
        .await
        .is_err()
    {
        reader.abort();
    }
}
