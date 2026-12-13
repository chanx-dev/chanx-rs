use std::any::{Any, TypeId};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use chanx_layers::Layer;
use chanx_protocol::close;
use futures_util::FutureExt;
use http::HeaderMap;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::auth::{AuthError, User};
use crate::consumer::{AuthFn, TopicDef};
use crate::context::{Context, Envelope};
use crate::engine::{Engine, Route};
use crate::error::{BoxError, BoxFuture, Error, Result};
use crate::frame::{Stamp, encode_frame};
use crate::message::{AuthenticationMessage, AuthenticationPayload, Outgoing};
use crate::request::{Params, Query, Request};
use crate::transport::{Incoming, Transport, TransportError};

pub(crate) enum OutItem {
    Frame(String),
    Close { code: u16, reason: String },
}

pub(crate) struct Subscription {
    pub def: Arc<TopicDef>,
    pub params: Params,
}

#[derive(Default)]
pub(crate) struct ConnState {
    pub groups: Vec<String>,
    pub subs: HashMap<String, Arc<Subscription>>,
    pub default_topic: Option<String>,
    /// Teardown started: no more groups or subscriptions.
    pub torn: bool,
    values: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

struct ConnInner {
    id: String,
    channel: OnceLock<String>,
    request: Arc<Request>,
    engine: Engine,
    route: Arc<Route>,
    outbox: mpsc::Sender<OutItem>,
    closed: AtomicBool,
    cancel: CancellationToken,
    /// The close code to send when the connection is cut without a queued close.
    forced: Mutex<Option<(u16, String)>>,
    user: RwLock<Option<User>>,
    state: Mutex<ConnState>,
}

/// One WebSocket connection. A consumer value serves every connection, so
/// per-connection state lives here ([`set_state`](Conn::set_state)), not on the
/// consumer. Cheap to clone.
#[derive(Clone)]
pub struct Conn(Arc<ConnInner>);

pub(crate) fn new_id(bytes: usize) -> String {
    (0..bytes)
        .map(|_| format!("{:02x}", rand::random::<u8>()))
        .collect()
}

/// Runs a hook, turning a panic into an error.
pub(crate) async fn guard<T>(
    fut: impl Future<Output = std::result::Result<T, BoxError>>,
) -> std::result::Result<T, BoxError> {
    match AssertUnwindSafe(fut).catch_unwind().await {
        Ok(result) => result,
        Err(panic) => Err(format!("panic: {}", panic_text(&panic)).into()),
    }
}

fn panic_text(panic: &Box<dyn Any + Send>) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".to_string())
}

/// Runs authentication; a panic is a 500 whose text stays in the log.
pub(crate) async fn call_auth(
    auth: &AuthFn,
    ctx: Context,
    request: Arc<Request>,
) -> std::result::Result<User, AuthError> {
    match AssertUnwindSafe(auth(ctx, request)).catch_unwind().await {
        Ok(result) => result,
        Err(panic) => {
            tracing::error!(panic = %panic_text(&panic), "chanx: authenticate panicked");
            Err(AuthError::new(500, "Internal Server Error"))
        }
    }
}

impl Conn {
    fn new(engine: Engine, route: Arc<Route>, request: Arc<Request>, outbox: mpsc::Sender<OutItem>) -> Self {
        Self(Arc::new(ConnInner {
            id: new_id(4),
            channel: OnceLock::new(),
            request,
            engine,
            route,
            outbox,
            closed: AtomicBool::new(false),
            cancel: CancellationToken::new(),
            forced: Mutex::new(None),
            user: RwLock::new(None),
            state: Mutex::new(ConnState::default()),
        }))
    }

    /// A connection without a socket, for authentication before the upgrade.
    pub(crate) fn detached(engine: Engine, route: Arc<Route>, request: Arc<Request>) -> Self {
        let (outbox, _) = mpsc::channel(1);
        let conn = Self::new(engine, route, request, outbox);
        conn.0.closed.store(true, Ordering::SeqCst);
        conn
    }

    /// A short random identifier, bound to log lines as `conn_id`.
    pub fn id(&self) -> &str {
        &self.0.id
    }

    /// The connection's layer channel, "" until it is set up.
    pub fn channel_name(&self) -> &str {
        self.0.channel.get().map_or("", String::as_str)
    }

    pub fn request(&self) -> &Request {
        &self.0.request
    }

    /// The route's path parameters.
    pub fn params(&self) -> &Params {
        &self.0.request.params
    }

    /// A path parameter, "" when absent.
    pub fn param(&self, name: &str) -> &str {
        self.0.request.params.get(name)
    }

    pub fn query(&self) -> &Query {
        &self.0.request.query
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.0.request.headers
    }

    /// What authentication returned, when it is a `T`.
    pub fn user<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.user_any()?.downcast::<T>().ok()
    }

    /// What authentication returned, untyped.
    pub fn user_any(&self) -> Option<User> {
        self.0.user.read().ok()?.clone()
    }

    pub(crate) fn engine(&self) -> &Engine {
        &self.0.engine
    }

    pub(crate) fn route(&self) -> &Arc<Route> {
        &self.0.route
    }

    pub(crate) fn layer(&self) -> Arc<dyn Layer> {
        self.0.route.layer.clone()
    }

    pub(crate) fn state(&self) -> std::sync::MutexGuard<'_, ConnState> {
        self.0
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The layer groups the connection is in, topic groups included.
    pub fn groups(&self) -> Vec<String> {
        self.state().groups.clone()
    }

    /// The topics the connection is subscribed to, sorted.
    pub fn subscriptions(&self) -> Vec<String> {
        let mut topics: Vec<String> = self.state().subs.keys().cloned().collect();
        topics.sort();
        topics
    }

    /// Adds the connection to a layer group.
    pub async fn join(&self, group: &str) -> Result<()> {
        if self.state().torn {
            return Err(Error::Closed);
        }
        let layer = self.layer();
        layer.group_add(group, self.channel_name()).await?;
        let torn = {
            let mut state = self.state();
            if !state.torn && !state.groups.iter().any(|g| g == group) {
                state.groups.push(group.to_string());
            }
            state.torn
        };
        if torn {
            // Teardown ran meanwhile and will not see this group: leave it here.
            let _ = layer.group_discard(group, self.channel_name()).await;
            return Err(Error::Closed);
        }
        Ok(())
    }

    /// Removes the connection from a layer group.
    pub async fn leave(&self, group: &str) -> Result<()> {
        self.state().groups.retain(|g| g != group);
        Ok(self.layer().group_discard(group, self.channel_name()).await?)
    }

    /// Stores per-connection state, one value per type.
    pub fn set_state<T: Send + Sync + 'static>(&self, value: T) {
        self.state().values.insert(TypeId::of::<T>(), Arc::new(value));
    }

    /// Reads per-connection state.
    pub fn get_state<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.state()
            .values
            .get(&TypeId::of::<T>())?
            .clone()
            .downcast::<T>()
            .ok()
    }

    /// Sends the frames already queued, then closes the socket with code and
    /// reason.
    pub fn close(&self, code: u16, reason: &str) {
        if self.0.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        let item = OutItem::Close {
            code,
            reason: reason.to_string(),
        };
        if self.0.outbox.try_send(item).is_err() {
            // The writer is stuck: close now.
            self.force_close(code, reason);
        }
    }

    fn force_close(&self, code: u16, reason: &str) {
        self.0.closed.store(true, Ordering::SeqCst);
        *self.0.forced.lock().unwrap_or_else(|p| p.into_inner()) = Some((code, reason.to_string()));
        self.0.cancel.cancel();
    }

    /// Tells live connections apart in the engine's registry. The id is short
    /// enough for two of them to share one.
    pub(crate) fn registry_key(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }

    /// Whether the connection is closing or closed.
    pub fn is_closed(&self) -> bool {
        self.0.closed.load(Ordering::SeqCst)
    }

    /// Completes when the connection closes.
    pub fn cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        self.0.cancel.clone().cancelled_owned()
    }

    fn too_slow(&self) {
        tracing::warn!(conn_id = %self.id(), "chanx: client too slow, closing");
        self.force_close(close::TRY_AGAIN_LATER, "client too slow");
    }

    pub(crate) async fn send(&self, message: Outgoing, stamp: &Stamp) -> Result<()> {
        let config = self.0.engine.config();
        if config.log_messages
            && !chanx_protocol::is_complete_action(&message.action)
            && !config.log_ignored.contains(&message.action)
        {
            tracing::info!(conn_id = %self.id(), sent_action = %message.action, "Websocket sent");
        }
        self.write(encode_frame(&message.action, message.payload, stamp))
            .await
    }

    /// Queues a frame for the writer. A full outbox waits up to
    /// `write_timeout`, then the connection is closed with 1013: a stuck
    /// client must not grow memory.
    pub(crate) async fn write(&self, frame: String) -> Result<()> {
        if self.is_closed() {
            return Err(Error::Closed);
        }
        // The outbox has room almost always: only a full one needs a timer.
        let frame = match self.0.outbox.try_send(OutItem::Frame(frame)) {
            Ok(()) => return Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(Error::Closed),
            Err(mpsc::error::TrySendError::Full(item)) => item,
        };
        let limit = self.0.engine.config().write_timeout;
        tokio::select! {
            sent = self.0.outbox.send_timeout(frame, limit) => match sent {
                Ok(()) => Ok(()),
                Err(mpsc::error::SendTimeoutError::Timeout(_)) => {
                    self.too_slow();
                    Err(Error::Closed)
                }
                Err(mpsc::error::SendTimeoutError::Closed(_)) => Err(Error::Closed),
            },
            () = self.0.cancel.cancelled() => Err(Error::Closed),
        }
    }

    /// Authenticates and reports it, closes on failure, joins the groups, then
    /// runs `on_connect`. A failing hook closes the connection with 1011.
    async fn connect(&self) -> bool {
        let base = Context::base(self);
        let def = &self.0.route.def;
        if let Some(auth) = self.0.route.authenticator() {
            let pre = self.0.request.pre_user.lock().ok().and_then(|mut u| u.take());
            let result = match pre {
                Some(user) => Ok(user),
                None => call_auth(auth, base.clone(), self.0.request.clone()).await,
            };
            let mut payload = AuthenticationPayload {
                status_code: 200,
                status_text: "OK".into(),
                data: serde_json::Value::Null,
            };
            match &result {
                Ok(user) => {
                    if let Some(data) = &def.auth_data {
                        payload.data = data(&base, user);
                    }
                }
                Err(err) => {
                    payload.status_code = err.status;
                    payload.status_text.clone_from(&err.detail);
                }
            }
            let _ = base.push(AuthenticationMessage { payload }).await;
            match result {
                Ok(user) => *self.0.user.write().unwrap_or_else(|p| p.into_inner()) = Some(user),
                Err(err) => {
                    self.close(err.close_code(), "");
                    return false;
                }
            }
        }
        let mut seen: Vec<String> = Vec::new();
        for groups in &def.groups {
            for group in groups(self) {
                if seen.contains(&group) {
                    continue;
                }
                if let Err(err) = self.join(&group).await {
                    tracing::error!(conn_id = %self.id(), group, %err, "chanx: cannot join group");
                    self.close(close::INTERNAL_ERROR, "");
                    return false;
                }
                seen.push(group);
            }
        }
        if let Some(on_connect) = &def.on_connect
            && let Err(err) = guard(on_connect(base)).await
        {
            tracing::error!(conn_id = %self.id(), %err, "chanx: on_connect failed");
            self.close(close::INTERNAL_ERROR, "");
            return false;
        }
        true
    }

    /// Subscribes a dedicated topic route from its URL parameters.
    async fn subscribe_default(&self) {
        let Some(topic_def) = &self.0.route.default_topic else {
            return;
        };
        if self.is_closed() {
            return;
        }
        match topic_def.pattern.format(self.params().as_map()) {
            Ok(topic) => {
                self.state().default_topic = Some(topic.clone());
                let ctx = Context::new(
                    self.clone(),
                    Envelope {
                        topic: Some(topic.clone()),
                        ..Envelope::default()
                    },
                );
                self.subscribe(ctx, &topic).await;
            }
            Err(err) => {
                tracing::error!(conn_id = %self.id(), %err, "chanx: default topic");
                self.close(close::INTERNAL_ERROR, "");
            }
        }
    }

    /// The connect flow, run while the writer already drains the outbox.
    async fn setup(self) -> Option<JoinHandle<()>> {
        let request = self.0.request.clone();
        let channel = match self.layer().new_channel("specific.").await {
            Ok(channel) => channel,
            Err(err) => {
                tracing::error!(conn_id = %self.id(), %err, "chanx: layer unavailable");
                self.close(close::INTERNAL_ERROR, "layer unavailable");
                request.ready();
                return None;
            }
        };
        let _ = self.0.channel.set(channel);
        if !self.connect().await {
            request.ready();
            return None;
        }
        let layer_loop = tokio::spawn(self.clone().layer_loop());
        self.subscribe_default().await;
        request.ready();
        Some(layer_loop)
    }

    /// Dispatches layer messages one at a time, in arrival order, as channels'
    /// dispatch loop does, so topic events keep their seq order.
    async fn layer_loop(self) {
        let layer = self.layer();
        loop {
            let received = tokio::select! {
                () = self.0.cancel.cancelled() => return,
                received = layer.receive(self.channel_name()) => received,
            };
            match received {
                Ok(message) => {
                    if AssertUnwindSafe(self.dispatch_layer(message))
                        .catch_unwind()
                        .await
                        .is_err()
                    {
                        tracing::error!(conn_id = %self.id(), "chanx: layer message panicked");
                    }
                }
                Err(chanx_layers::LayerError::Closed | chanx_layers::LayerError::NotLocal(_)) => return,
                Err(err) => {
                    tracing::error!(conn_id = %self.id(), %err, "chanx: layer receive failed");
                    tokio::select! {
                        () = self.0.cancel.cancelled() => return,
                        () = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}
                    }
                }
            }
        }
    }

    /// Leaves every topic and group and deletes the layer channel, after
    /// `on_disconnect`, which can still broadcast to the connection's groups.
    async fn teardown(&self) {
        self.0.closed.store(true, Ordering::SeqCst);
        let subs = {
            let mut state = self.state();
            state.torn = true;
            std::mem::take(&mut state.subs)
        };
        for (topic, sub) in subs {
            let ctx = Context::new(
                self.clone(),
                Envelope {
                    topic: Some(topic),
                    params: sub.params.clone(),
                    topic_def: Some(sub.def.clone()),
                    ..Envelope::default()
                },
            );
            self.run_unsubscribe_hook(ctx, &sub.def).await;
        }
        if self.channel_name().is_empty() {
            return;
        }
        if let Some(on_disconnect) = &self.0.route.def.on_disconnect
            && AssertUnwindSafe(on_disconnect(Context::base(self)))
                .catch_unwind()
                .await
                .is_err()
        {
            tracing::error!(conn_id = %self.id(), "chanx: on_disconnect panicked");
        }
        let layer = self.layer();
        for group in self.groups() {
            let _ = layer.group_discard(&group, self.channel_name()).await;
        }
        let _ = layer.delete_channel(self.channel_name()).await;
        tracing::debug!(conn_id = %self.id(), "chanx: disconnected");
    }
}

pub(crate) type Job = BoxFuture<'static, ()>;

/// Queues an ordered topic's frames, so one task per busy topic runs them in turn.
#[derive(Clone, Default)]
struct InOrder(Arc<Mutex<HashMap<String, VecDeque<Job>>>>);

impl InOrder {
    /// Queues job under topic, reporting whether topic was idle and needs a drain.
    fn add(&self, topic: &str, job: Job) -> bool {
        let mut jobs = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let idle = !jobs.contains_key(topic);
        jobs.entry(topic.to_string()).or_default().push_back(job);
        idle
    }

    /// Runs topic's jobs until none is left.
    async fn drain(self, topic: String) {
        loop {
            let next = {
                let mut jobs = self.0.lock().unwrap_or_else(|p| p.into_inner());
                match jobs.get_mut(&topic).and_then(VecDeque::pop_front) {
                    Some(job) => job,
                    None => {
                        jobs.remove(&topic);
                        return;
                    }
                }
            };
            next.await;
        }
    }
}

/// The socket and the outbox: one task reads and writes.
struct Io {
    transport: Box<dyn Transport>,
    outbox: mpsc::Receiver<OutItem>,
    conn: Conn,
    close_sent: bool,
}

impl Io {
    /// Writes one outbox item; false once the connection must stop.
    async fn write(&mut self, item: Option<OutItem>) -> bool {
        match item {
            None => false,
            Some(OutItem::Close { code, reason }) => {
                let _ = self.transport.close(code, &reason).await;
                self.close_sent = true;
                false
            }
            Some(OutItem::Frame(frame)) => {
                let limit = self.conn.engine().config().write_timeout;
                match timeout(limit, self.transport.send(frame)).await {
                    Ok(Ok(())) => true,
                    Ok(Err(_)) => {
                        self.conn.force_close(close::INTERNAL_ERROR, "");
                        false
                    }
                    // The client stopped reading, as when the outbox fills.
                    Err(_) => {
                        self.conn.too_slow();
                        false
                    }
                }
            }
        }
    }

    /// Flushes what a failed connect queued: the authentication message and the close.
    async fn flush(&mut self) {
        let limit = self.conn.engine().config().write_timeout;
        let _ = timeout(limit, async {
            while let Ok(item) = self.outbox.try_recv() {
                if !self.write(Some(item)).await {
                    break;
                }
            }
        })
        .await;
    }

    async fn finish(&mut self) {
        if self.close_sent {
            return;
        }
        let forced = self.conn.0.forced.lock().ok().and_then(|mut f| f.take());
        let (code, reason) = forced.unwrap_or((close::NORMAL, String::new()));
        let _ = self.transport.close(code, &reason).await;
    }
}

async fn acquire(semaphore: &Option<Arc<Semaphore>>) -> Option<OwnedSemaphorePermit> {
    match semaphore {
        Some(semaphore) => semaphore.clone().acquire_owned().await.ok(),
        None => None,
    }
}

/// A connection's life: connect flow, read loop, teardown.
pub(crate) async fn serve(
    engine: Engine,
    route: Arc<Route>,
    mut transport: Box<dyn Transport>,
    request: Arc<Request>,
) {
    let config = engine.config().clone();
    let (outbox, receiver) = mpsc::channel(config.outbox_size);
    let conn = Conn::new(engine.clone(), route.clone(), request, outbox);
    if !engine.register(&conn) {
        let _ = transport.close(close::GOING_AWAY, "server shutting down").await;
        conn.0.request.ready();
        return;
    }
    let mut io = Io {
        transport,
        outbox: receiver,
        conn: conn.clone(),
        close_sent: false,
    };

    let layer_loop = {
        let setup = conn.clone().setup();
        tokio::pin!(setup);
        loop {
            tokio::select! {
                biased;
                done = &mut setup => break done,
                item = io.outbox.recv() => {
                    if !io.write(item).await {
                        break setup.await;
                    }
                }
            }
        }
    };

    let mut inflight: JoinSet<()> = JoinSet::new();
    if layer_loop.is_some() && !io.close_sent {
        read_loop(&conn, &mut io, &mut inflight, &route).await;
    } else {
        io.flush().await;
    }

    conn.0.closed.store(true, Ordering::SeqCst);
    conn.0.cancel.cancel();
    let wait = config.disconnect_timeout;
    if timeout(wait, async { while inflight.join_next().await.is_some() {} })
        .await
        .is_err()
    {
        inflight.shutdown().await;
    }
    if let Some(mut layer_loop) = layer_loop
        && timeout(wait, &mut layer_loop).await.is_err()
    {
        layer_loop.abort();
    }
    let _ = timeout(wait, conn.teardown()).await;
    io.finish().await;
    engine.unregister(&conn);
}

async fn read_loop(conn: &Conn, io: &mut Io, inflight: &mut JoinSet<()>, route: &Arc<Route>) {
    let max_frame = conn.engine().config().max_frame_size;
    // A sequential route holds one frame at a time, so its queue cannot grow either.
    let limit = match route.max_in_flight {
        0 if route.sequential => 1,
        n => n,
    };
    let semaphore = (limit > 0).then(|| Arc::new(Semaphore::new(limit)));
    let ordered = InOrder::default();
    // A sequential route runs its frames on one worker, in order.
    let sequential = route.sequential.then(|| {
        let (jobs, mut queue) = mpsc::unbounded_channel::<Job>();
        inflight.spawn(async move {
            while let Some(job) = queue.recv().await {
                job.await;
            }
        });
        jobs
    });
    // A frame waiting for an in-flight slot; nothing is read until it has one. The slot
    // is held while the frame is queued too, so no lane grows past the limit.
    let mut pending: Option<(Job, Option<String>)> = None;

    // One task per frame, unless its route or topic keeps order: a slow handler never
    // blocks the socket.
    let dispatch = |inflight: &mut JoinSet<()>, job: Job, order: Option<String>| match (&sequential, order) {
        (Some(jobs), _) => {
            let _ = jobs.send(job);
        }
        (None, Some(topic)) => {
            if ordered.add(&topic, job) {
                inflight.spawn(ordered.clone().drain(topic));
            }
        }
        (None, None) => {
            // Most handlers finish without waiting: run those here and spawn only the rest.
            // A wake-up lost to the no-op waker does not matter, as a spawned task is
            // polled again at once.
            let mut job = job;
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            if job.as_mut().poll(&mut cx).is_pending() {
                inflight.spawn(job);
            }
        }
    };

    loop {
        tokio::select! {
            biased;
            () = conn.0.cancel.cancelled() => break,
            item = io.outbox.recv() => {
                if !io.write(item).await {
                    break;
                }
            }
            Some(_) = inflight.join_next(), if !inflight.is_empty() => {}
            permit = acquire(&semaphore), if pending.is_some() => {
                if let Some((job, order)) = pending.take() {
                    let held: Job = Box::pin(async move {
                        job.await;
                        drop(permit);
                    });
                    dispatch(inflight, held, order);
                }
            }
            frame = io.transport.recv(), if pending.is_none() => {
                let frame = match frame {
                    Ok(frame) => frame,
                    Err(TransportError::TooBig) => {
                        // Nothing more can be read, so the writer is not waited for.
                        conn.force_close(close::MESSAGE_TOO_BIG, "frame too large");
                        break;
                    }
                    Err(_) => break,
                };
                if conn.is_closed() {
                    continue;
                }
                let size = match &frame {
                    Incoming::Text(text) => text.len(),
                    Incoming::Binary(data) => data.len(),
                };
                if max_frame.is_some_and(|max| size > max) {
                    conn.close(close::MESSAGE_TOO_BIG, "frame too large");
                    continue;
                }
                let (job, order) = conn.prepare(frame);
                if semaphore.is_some() {
                    pending = Some((job, order));
                } else {
                    dispatch(inflight, job, order);
                }
            }
        }
    }
}
