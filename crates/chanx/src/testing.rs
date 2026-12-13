//! Test a consumer in process: a client on an in-memory socket, and a layer
//! spy. No network involved.
//!
//! ```
//! use chanx::testing::TestClient;
//! use chanx::{Context, Engine, PingMessage, PongMessage};
//!
//! struct PingConsumer;
//!
//! #[chanx::consumer]
//! impl PingConsumer {
//!     #[ws_handler]
//!     async fn ping(&self, _ctx: &Context, _m: PingMessage) -> chanx::Result<PongMessage> {
//!         Ok(PongMessage)
//!     }
//! }
//!
//! # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
//! let engine = Engine::new();
//! engine.route("/ws/ping", PingConsumer).unwrap();
//! let mut client = TestClient::connect(&engine, "/ws/ping").await;
//! let reply = client.request(PingMessage).await;
//! assert_eq!(reply.action(), "pong");
//! # });
//! ```

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chanx_layers::{Layer, Message as LayerMessage};
use chanx_protocol::{EVENT_CHANNEL, EVENT_GROUP, EVENT_TOPIC, ProblemDetails};
use http::header::{HeaderName, HeaderValue};
use serde_json::{Map, Value, json};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::auth::AuthError;
use crate::engine::{Engine, Route};
use crate::message::{IntoOutgoing, Message};
use crate::request::{Query, Request};
use crate::transport::{PipeClient, PipeEvent, pipe};

/// A frame the server sent.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame(pub Value);

impl Frame {
    pub fn action(&self) -> &str {
        self.0["action"].as_str().unwrap_or_default()
    }

    pub fn ref_id(&self) -> Option<&str> {
        self.0["ref"].as_str()
    }

    pub fn topic(&self) -> Option<&str> {
        self.0["topic"].as_str()
    }

    pub fn seq(&self) -> Option<i64> {
        self.0["seq"].as_i64()
    }

    pub fn payload(&self) -> &Value {
        &self.0["payload"]
    }

    /// Decodes the frame as message `M`, failing on another action.
    pub fn decode<M: Message>(&self) -> crate::Result<M> {
        if self.action() != M::ACTION {
            return Err(crate::Error::msg(format!(
                "frame is {:?}, not {:?}",
                self.action(),
                M::ACTION
            )));
        }
        let payload = self.0.get("payload").cloned();
        Ok(M::from_payload(payload)?)
    }

    /// The payload of an error frame in the standard format.
    pub fn problem(&self) -> Option<ProblemDetails> {
        ProblemDetails::parse(self.payload())
    }
}

impl fmt::Display for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl PartialEq<Value> for Frame {
    fn eq(&self, other: &Value) -> bool {
        self.0 == *other
    }
}

/// Configures a test connection.
pub struct ConnectBuilder {
    engine: Engine,
    path: String,
    request: Request,
    strict: bool,
    timeout: Duration,
}

impl ConnectBuilder {
    /// Adds a handshake header, panicking on a name or value HTTP does not allow.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        let name: HeaderName = name.parse().expect("test client: a valid header name");
        let value: HeaderValue = value.parse().expect("test client: a valid header value");
        self.request.headers.append(name, value);
        self
    }

    pub fn query(mut self, name: &str, value: &str) -> Self {
        self.request.query.push(name, value);
        self
    }

    pub fn cookie(self, name: &str, value: &str) -> Self {
        self.header("cookie", &format!("{name}={value}"))
    }

    /// A value framework middleware would have stored on the request.
    pub fn extension<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
        self.request.extensions.insert(value);
        self
    }

    pub fn client_ip(mut self, ip: &str) -> Self {
        self.request.client_ip = Some(ip.to_string());
        self
    }

    /// Accepts frames the route never declared. By default the client panics
    /// on one, which catches a handler output missing from the documentation.
    pub fn lenient(mut self) -> Self {
        self.strict = false;
        self
    }

    /// How long a receive waits before failing the test. One second by default.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Connects, panicking when no route serves the path or the handshake is
    /// refused.
    pub async fn connect(self) -> TestClient {
        match self.try_connect().await {
            Ok(client) => client,
            Err(err) => panic!("test client: handshake refused: {err}"),
        }
    }

    /// Connects, returning the refusal of a route that rejects before the
    /// upgrade.
    pub async fn try_connect(self) -> Result<TestClient, AuthError> {
        let Some((route, params)) = self.engine.lookup(&self.path) else {
            panic!("test client: no route serves {:?}", self.path);
        };
        let (ready, is_ready) = oneshot::channel();
        let request = Arc::new(self.request.with_params(params).on_ready(move || {
            let _ = ready.send(());
        }));
        if route.rejects_before_upgrade() {
            self.engine.preflight(&route, &request).await?;
        }
        let (transport, client) = pipe();
        let engine = self.engine.clone();
        let served = route.clone();
        let task = tokio::spawn(async move { engine.serve(&served, transport, request).await });
        let _ = is_ready.await;
        Ok(TestClient {
            client,
            task,
            declared: self.strict.then(|| route.declared_actions()),
            route,
            timeout: self.timeout,
            next_ref: 0,
            stash: VecDeque::new(),
            closed: None,
        })
    }
}

/// A client connected to an engine over an in-memory socket. Receives panic on
/// a timeout or an unexpected close, so a test reads as a script.
pub struct TestClient {
    client: PipeClient,
    task: JoinHandle<()>,
    route: Arc<Route>,
    declared: Option<Vec<String>>,
    timeout: Duration,
    next_ref: u64,
    /// Frames read while looking for another one.
    stash: VecDeque<Frame>,
    closed: Option<u16>,
}

impl TestClient {
    /// Connects to path, which may carry a query string: "/ws/chat/lobby?token=x".
    pub async fn connect(engine: &Engine, path: &str) -> Self {
        Self::builder(engine, path).connect().await
    }

    pub fn builder(engine: &Engine, path: &str) -> ConnectBuilder {
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        ConnectBuilder {
            engine: engine.clone(),
            path: path.to_string(),
            request: Request::new(path).with_query(Query::parse(query)),
            strict: true,
            timeout: Duration::from_secs(1),
        }
    }

    /// The route the client is connected to.
    pub fn route(&self) -> &Arc<Route> {
        &self.route
    }

    fn frame_of(message: impl IntoOutgoing) -> Map<String, Value> {
        let out = message.into_outgoing().expect("test client: message encodes");
        let mut frame = Map::new();
        frame.insert("action".into(), out.action.into());
        if !out.payload.is_null() {
            frame.insert("payload".into(), out.payload);
        }
        frame
    }

    pub fn send(&self, message: impl IntoOutgoing) {
        self.send_json(Value::Object(Self::frame_of(message)));
    }

    /// Sends with a correlation id, which the reply echoes.
    pub fn send_ref(&self, message: impl IntoOutgoing, ref_id: &str) {
        let mut frame = Self::frame_of(message);
        frame.insert("ref".into(), ref_id.into());
        self.send_json(Value::Object(frame));
    }

    /// Sends inside a topic.
    pub fn send_to_topic(&self, topic: &str, message: impl IntoOutgoing) {
        let mut frame = Self::frame_of(message);
        frame.insert("topic".into(), topic.into());
        self.send_json(Value::Object(frame));
    }

    pub fn send_json(&self, frame: Value) {
        self.client.send_text(frame.to_string());
    }

    pub fn send_text(&self, text: &str) {
        self.client.send_text(text);
    }

    pub fn send_binary(&self, data: &[u8]) {
        self.client.send_binary(data);
    }

    async fn read(&mut self, limit: Duration) -> Option<Frame> {
        if self.closed.is_some() {
            return None;
        }
        match tokio::time::timeout(limit, self.client.recv()).await {
            Ok(Some(PipeEvent::Text(text))) => {
                let frame = Frame(serde_json::from_str(&text).expect("test client: server sent JSON"));
                if let Some(declared) = &self.declared
                    && !declared.iter().any(|a| a == frame.action())
                {
                    panic!(
                        "test client: {} sent undeclared action {:?}; declare it with `replies(...)` or `emits(...)`, or connect with `.lenient()`",
                        self.route.path(),
                        frame.action()
                    );
                }
                Some(frame)
            }
            Ok(Some(PipeEvent::Closed { code, .. })) => {
                self.closed = Some(code);
                None
            }
            Ok(None) => {
                self.closed = Some(1006);
                None
            }
            Err(_) => None,
        }
    }

    /// The next frame, or `None` after limit or once the socket closed.
    pub async fn try_receive(&mut self, limit: Duration) -> Option<Frame> {
        match self.stash.pop_front() {
            Some(frame) => Some(frame),
            None => self.read(limit).await,
        }
    }

    /// The next frame.
    pub async fn receive(&mut self) -> Frame {
        match self.try_receive(self.timeout).await {
            Some(frame) => frame,
            None => match self.closed {
                Some(code) => panic!("test client: connection closed with {code} while waiting for a frame"),
                None => panic!("test client: no frame within {:?}", self.timeout),
            },
        }
    }

    /// Every frame until the socket has been quiet for a moment.
    pub async fn receive_all(&mut self) -> Vec<Frame> {
        let mut frames = Vec::new();
        while let Some(frame) = self.try_receive(Duration::from_millis(100)).await {
            frames.push(frame);
        }
        frames
    }

    /// The next frame matching pick; frames before it stay queued for later
    /// receives.
    async fn find(&mut self, what: &str, pick: impl Fn(&Frame) -> bool) -> Frame {
        if let Some(at) = self.stash.iter().position(&pick) {
            return self.stash.remove(at).expect("stashed frame");
        }
        loop {
            match self.read(self.timeout).await {
                Some(frame) if pick(&frame) => return frame,
                Some(frame) => self.stash.push_back(frame),
                None => panic!(
                    "test client: no {what} (closed: {:?}, queued: {:?})",
                    self.closed, self.stash
                ),
            }
        }
    }

    /// Frames up to and including the first one with action.
    pub async fn receive_until(&mut self, action: &str) -> Vec<Frame> {
        let mut frames = Vec::new();
        loop {
            let frame = self.receive().await;
            let done = frame.action() == action;
            frames.push(frame);
            if done {
                return frames;
            }
        }
    }

    /// The next frame, which must have action.
    pub async fn expect(&mut self, action: &str) -> Frame {
        let frame = self.receive().await;
        assert_eq!(frame.action(), action, "test client: unexpected frame {frame}");
        frame
    }

    /// The next frame decoded as `M`.
    pub async fn expect_message<M: Message>(&mut self) -> M {
        let frame = self.expect(M::ACTION).await;
        frame.decode().expect("test client: frame decodes")
    }

    /// Fails when a frame arrives within limit.
    pub async fn expect_nothing(&mut self, limit: Duration) {
        if let Some(frame) = self.try_receive(limit).await {
            panic!("test client: unexpected frame {frame}");
        }
    }

    /// Sends with a fresh ref and returns the reply carrying it.
    pub async fn request(&mut self, message: impl IntoOutgoing) -> Frame {
        self.next_ref += 1;
        let ref_id = format!("test-{}", self.next_ref);
        self.send_ref(message, &ref_id);
        self.find("reply", |f| f.ref_id() == Some(&ref_id)).await
    }

    /// Like [`request`](Self::request), inside a topic.
    pub async fn request_in_topic(&mut self, topic: &str, message: impl IntoOutgoing) -> Frame {
        self.next_ref += 1;
        let ref_id = format!("test-{}", self.next_ref);
        let mut frame = Self::frame_of(message);
        frame.insert("topic".into(), topic.into());
        frame.insert("ref".into(), ref_id.as_str().into());
        self.send_json(Value::Object(frame));
        self.find("reply", |f| f.ref_id() == Some(&ref_id)).await
    }

    /// Subscribes to topic and returns the answer: `subscribed`, or an error
    /// frame.
    pub async fn subscribe(&mut self, topic: &str) -> Frame {
        self.next_ref += 1;
        let ref_id = format!("test-{}", self.next_ref);
        self.send_json(json!({"action": "subscribe", "topic": topic, "ref": ref_id}));
        self.find("answer to subscribe", |f| f.ref_id() == Some(&ref_id))
            .await
    }

    pub async fn unsubscribe(&mut self, topic: &str) -> Frame {
        self.next_ref += 1;
        let ref_id = format!("test-{}", self.next_ref);
        self.send_json(json!({"action": "unsubscribe", "topic": topic, "ref": ref_id}));
        self.find("answer to unsubscribe", |f| f.ref_id() == Some(&ref_id))
            .await
    }

    /// The next frame pushed on topic.
    pub async fn receive_topic(&mut self, topic: &str) -> Frame {
        self.find("topic frame", |f| f.topic() == Some(topic)).await
    }

    /// Closes from the client side and waits for the server's cleanup.
    pub async fn close(mut self) {
        self.client.close(1000, "");
        let _ = tokio::time::timeout(Duration::from_secs(5), &mut self.task).await;
    }

    /// Waits for the server to close the socket and returns the close code.
    pub async fn wait_closed(&mut self) -> u16 {
        loop {
            if let Some(code) = self.closed {
                return code;
            }
            if self.read(self.timeout).await.is_none() && self.closed.is_none() {
                panic!("test client: connection still open after {:?}", self.timeout);
            }
        }
    }
}

impl Drop for TestClient {
    fn drop(&mut self) {
        self.client.close(1001, "");
    }
}

/// Where a spied message went.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Channel(String),
    Group(String),
}

/// One message a [`SpyLayer`] saw.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Sent {
    pub target: Target,
    pub message: LayerMessage,
}

/// A layer that records what is sent through it (Python's
/// `capture_broadcast_events`). Wrap the engine's layer with it:
///
/// ```ignore
/// let spy = SpyLayer::new(Arc::new(InMemoryLayer::new()));
/// let engine = Engine::builder().layer(spy.clone()).build();
/// ```
pub struct SpyLayer {
    inner: Arc<dyn Layer>,
    sent: Mutex<Vec<Sent>>,
    suppress: bool,
}

impl SpyLayer {
    pub fn new(inner: Arc<dyn Layer>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            sent: Mutex::new(Vec::new()),
            suppress: false,
        })
    }

    /// A spy that records without delivering, to assert on what a handler
    /// publishes without anyone receiving it.
    pub fn suppressing(inner: Arc<dyn Layer>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            sent: Mutex::new(Vec::new()),
            suppress: true,
        })
    }

    fn record(&self, target: Target, message: &LayerMessage) {
        let sent = Sent {
            target,
            message: message.clone(),
        };
        self.sent.lock().unwrap_or_else(|p| p.into_inner()).push(sent);
    }

    pub fn all(&self) -> Vec<Sent> {
        self.sent.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub fn reset(&self) {
        self.sent.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    fn of_type(&self, kind: &str) -> Vec<Sent> {
        self.all()
            .into_iter()
            .filter(|s| s.message.get("type").and_then(Value::as_str) == Some(kind))
            .collect()
    }

    /// Channel events: `broadcast_event` and `send_event`.
    pub fn events(&self) -> Vec<Sent> {
        self.of_type(EVENT_CHANNEL)
    }

    /// Group messages: `broadcast` and `broadcast_message`.
    pub fn group_messages(&self) -> Vec<Sent> {
        self.of_type(EVENT_GROUP)
    }

    /// Topic broadcasts.
    pub fn topic_events(&self) -> Vec<Sent> {
        self.of_type(EVENT_TOPIC)
    }

    /// The channel events carrying message `M`, with where each went.
    pub fn broadcast_events<M: Message>(&self) -> Vec<(Target, M)> {
        decode_all(self.events(), "event_data")
    }

    /// The topic broadcasts carrying message `M`: topic, seq and event.
    pub fn topic_broadcasts<M: Message>(&self) -> Vec<(String, Option<i64>, M)> {
        self.topic_events()
            .into_iter()
            .filter_map(|sent| {
                let topic = sent.message.get("topic")?.as_str()?.to_string();
                let seq = sent.message.get("seq").and_then(chanx_layers::int);
                let event = decode_one::<M>(sent.message.get("event_data")?)?;
                Some((topic, seq, event))
            })
            .collect()
    }

    /// The group messages carrying message `M`.
    pub fn broadcast_messages<M: Message>(&self) -> Vec<(Target, M)> {
        decode_all(self.group_messages(), "message")
    }
}

fn decode_one<M: Message>(data: &Value) -> Option<M> {
    (data.get("action")?.as_str()? == M::ACTION)
        .then(|| M::from_payload(data.get("payload").cloned()).ok())
        .flatten()
}

fn decode_all<M: Message>(sent: Vec<Sent>, key: &str) -> Vec<(Target, M)> {
    sent.into_iter()
        .filter_map(|s| {
            let message = decode_one::<M>(s.message.get(key)?)?;
            Some((s.target, message))
        })
        .collect()
}

#[async_trait]
impl Layer for SpyLayer {
    async fn new_channel(&self, prefix: &str) -> chanx_layers::Result<String> {
        self.inner.new_channel(prefix).await
    }

    async fn receive(&self, channel: &str) -> chanx_layers::Result<LayerMessage> {
        self.inner.receive(channel).await
    }

    async fn delete_channel(&self, channel: &str) -> chanx_layers::Result<()> {
        self.inner.delete_channel(channel).await
    }

    async fn send(&self, channel: &str, message: LayerMessage) -> chanx_layers::Result<()> {
        self.record(Target::Channel(channel.to_string()), &message);
        if self.suppress {
            return Ok(());
        }
        self.inner.send(channel, message).await
    }

    async fn group_add(&self, group: &str, channel: &str) -> chanx_layers::Result<()> {
        self.inner.group_add(group, channel).await
    }

    async fn group_discard(&self, group: &str, channel: &str) -> chanx_layers::Result<()> {
        self.inner.group_discard(group, channel).await
    }

    async fn group_send(&self, group: &str, message: LayerMessage) -> chanx_layers::Result<()> {
        self.record(Target::Group(group.to_string()), &message);
        if self.suppress {
            return Ok(());
        }
        self.inner.group_send(group, message).await
    }

    async fn flush(&self) -> chanx_layers::Result<()> {
        self.inner.flush().await
    }

    async fn close(&self) -> chanx_layers::Result<()> {
        self.inner.close().await
    }
}
