use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use chanx_layers::{DEFAULT_ALIAS, Layer, Layers};
use chanx_protocol::{PathPattern, close};
use tokio::sync::watch;

use crate::auth::{AuthError, User};
use crate::conn::{self, Conn};
use crate::consumer::{AuthFn, ConsumerDef, FailureHook, IntoConsumer, IntoTopic, TopicDef, ValidationHook};
use crate::context::Context;
use crate::error::{BoxError, Error, Result};
use crate::payloads::ErrorFormat;
use crate::publisher::Publisher;
use crate::request::{Params, Request};
use crate::schema::Issue;
use crate::transport::Transport;

/// The engine's defaults. Set them through [`Engine::builder`].
#[derive(Clone)]
pub struct Config {
    /// Converts incoming keys to snake_case and outgoing keys to camelCase.
    pub camelize: bool,
    /// Sends complete, event_complete and group_complete frames.
    pub send_completion: bool,
    pub error_format: ErrorFormat,
    /// Logs every frame received and sent (`log_websocket_message`), except
    /// `log_ignored` actions and completion frames.
    pub log_messages: bool,
    pub log_ignored: Vec<String>,
    /// Caps concurrently handled frames per connection; 0 is unlimited.
    pub max_in_flight: usize,
    /// Bounds frames queued for a connection's writer.
    pub outbox_size: usize,
    /// How long a send waits on a full outbox, or a write on a stuck socket,
    /// before the connection closes with 1013.
    pub write_timeout: Duration,
    /// Bounds the wait for in-flight handlers and the cleanup hooks when a
    /// connection ends.
    pub disconnect_timeout: Duration,
    /// Caps an incoming frame; a larger one closes the connection with 1009.
    /// `None` means no limit.
    pub max_frame_size: Option<usize>,
    /// The size of each socket read, where the framework lets it be set. WebSocket
    /// libraries default to 128 KiB, allocated per connection and cleared on every read:
    /// too much for small JSON frames. `None` keeps the framework's own default.
    pub read_buffer_size: Option<usize>,
    /// Runs authentication before the upgrade and answers a failure with an
    /// HTTP status instead of an authentication message and close.
    pub reject_before_upgrade: bool,
    /// The WebSocket subprotocols the server accepts. The first one a client offers that
    /// is listed here is echoed in the handshake, which a browser requires before it opens
    /// a socket it offered subprotocols for.
    pub subprotocols: Vec<String>,
    pub(crate) on_validation_error: Option<ValidationHook>,
    pub(crate) on_handler_error: Option<FailureHook>,
    pub(crate) on_event_error: Option<FailureHook>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            camelize: false,
            send_completion: false,
            error_format: ErrorFormat::Standard,
            log_messages: false,
            log_ignored: Vec::new(),
            max_in_flight: 0,
            outbox_size: 256,
            write_timeout: Duration::from_secs(10),
            disconnect_timeout: Duration::from_secs(5),
            max_frame_size: Some(16 << 20),
            read_buffer_size: Some(16 << 10),
            reject_before_upgrade: false,
            subprotocols: Vec::new(),
            on_validation_error: None,
            on_handler_error: None,
            on_event_error: None,
        }
    }
}

/// Configures an [`Engine`].
#[derive(Default)]
pub struct EngineBuilder {
    config: Config,
    layers: Option<Layers>,
}

macro_rules! setters {
    ($($(#[$doc:meta])* $name:ident: $ty:ty),* $(,)?) => {$(
        $(#[$doc])*
        pub fn $name(mut self, value: $ty) -> Self {
            self.config.$name = value;
            self
        }
    )*};
}

impl EngineBuilder {
    /// The channel layers by alias. Unset: one in-memory layer under "default".
    pub fn layers(mut self, layers: Layers) -> Self {
        self.layers = Some(layers);
        self
    }

    /// One layer under "default".
    pub fn layer(self, layer: Arc<dyn Layer>) -> Self {
        self.layers(Layers::new().with(DEFAULT_ALIAS, layer))
    }

    setters! {
        camelize: bool,
        send_completion: bool,
        error_format: ErrorFormat,
        log_messages: bool,
        max_in_flight: usize,
        outbox_size: usize,
        write_timeout: Duration,
        disconnect_timeout: Duration,
        max_frame_size: Option<usize>,
        read_buffer_size: Option<usize>,
        reject_before_upgrade: bool,
    }

    /// The WebSocket subprotocols the server accepts, such as `["bearer"]` for clients
    /// that pass a token as `Sec-WebSocket-Protocol: bearer, <token>`.
    pub fn subprotocols<S: Into<String>>(mut self, protocols: impl IntoIterator<Item = S>) -> Self {
        self.config.subprotocols = protocols.into_iter().map(Into::into).collect();
        self
    }

    pub fn log_ignored<S: Into<String>>(mut self, actions: impl IntoIterator<Item = S>) -> Self {
        self.config.log_ignored = actions.into_iter().map(Into::into).collect();
        self
    }

    /// Replaces the answer to a frame that failed validation, for every
    /// consumer without its own hook.
    pub fn on_validation_error<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Context, Vec<Issue>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.config.on_validation_error = Some(Arc::new(move |ctx, issues| Box::pin(f(ctx, issues))));
        self
    }

    /// Replaces the answer to a failed handler.
    pub fn on_handler_error<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Context, String, BoxError) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.config.on_handler_error = Some(Arc::new(move |ctx, action, err| Box::pin(f(ctx, action, err))));
        self
    }

    /// Replaces the logging of a failed event handler.
    pub fn on_event_error<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Context, String, BoxError) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.config.on_event_error = Some(Arc::new(move |ctx, action, err| Box::pin(f(ctx, action, err))));
        self
    }

    pub fn build(mut self) -> Engine {
        if self.config.outbox_size == 0 {
            self.config.outbox_size = Config::default().outbox_size;
        }
        let own_layer = self.layers.is_none();
        Engine(Arc::new(EngineInner {
            config: self.config,
            layers: self.layers.unwrap_or_else(Layers::in_memory),
            own_layer,
            routes: RwLock::new(Vec::new()),
            conns: Mutex::new(Registry::default()),
            active: watch::Sender::new(0),
        }))
    }
}

#[derive(Default)]
struct Registry {
    closing: bool,
    conns: HashMap<usize, Conn>,
}

struct EngineInner {
    config: Config,
    layers: Layers,
    own_layer: bool,
    routes: RwLock<Vec<Arc<Route>>>,
    conns: Mutex<Registry>,
    active: watch::Sender<usize>,
}

/// Holds the mounted routes and serves connections handed over by an adapter.
/// It knows nothing about HTTP. Cheap to clone.
#[derive(Clone)]
pub struct Engine(Arc<EngineInner>);

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

/// Configures one route.
#[derive(Clone, Default)]
pub struct RouteOptions {
    name: Option<String>,
    description: Option<String>,
    tags: Vec<String>,
    layer: Option<String>,
    send_completion: Option<bool>,
    camelize: Option<bool>,
    error_format: Option<ErrorFormat>,
    sequential: bool,
    max_in_flight: Option<usize>,
    reject_before_upgrade: Option<bool>,
    subprotocols: Option<Vec<String>>,
    user_from: Option<AuthFn>,
}

impl RouteOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// The AsyncAPI channel name (snake case of the type name without
    /// "Consumer" by default).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn tags<S: Into<String>>(mut self, tags: impl IntoIterator<Item = S>) -> Self {
        self.tags = tags.into_iter().map(Into::into).collect();
        self
    }

    /// The channel layer alias for the route; "default" when unset.
    pub fn layer(mut self, alias: impl Into<String>) -> Self {
        self.layer = Some(alias.into());
        self
    }

    pub fn send_completion(mut self, on: bool) -> Self {
        self.send_completion = Some(on);
        self
    }

    pub fn camelize(mut self, on: bool) -> Self {
        self.camelize = Some(on);
        self
    }

    pub fn error_format(mut self, format: ErrorFormat) -> Self {
        self.error_format = Some(format);
        self
    }

    /// Handles the route's frames one at a time, in order.
    pub fn sequential(mut self) -> Self {
        self.sequential = true;
        self
    }

    pub fn max_in_flight(mut self, n: usize) -> Self {
        self.max_in_flight = Some(n);
        self
    }

    pub fn reject_before_upgrade(mut self, on: bool) -> Self {
        self.reject_before_upgrade = Some(on);
        self
    }

    /// The WebSocket subprotocols this route accepts, instead of the engine's.
    pub fn subprotocols<S: Into<String>>(mut self, protocols: impl IntoIterator<Item = S>) -> Self {
        self.subprotocols = Some(protocols.into_iter().map(Into::into).collect());
        self
    }

    /// Authenticates the route from a value framework middleware stored in the
    /// request's extensions, for consumers without their own authentication: a
    /// missing value fails with 401.
    pub fn user_from_extension<T: Clone + Send + Sync + 'static>(mut self) -> Self {
        self.user_from = Some(Arc::new(|_, request: Arc<Request>| {
            Box::pin(async move {
                request
                    .extension::<T>()
                    .map(|user| Arc::new(user.clone()) as User)
                    .ok_or_else(|| AuthError::unauthenticated(""))
            })
        }));
        self
    }
}

/// A mounted consumer.
pub struct Route {
    pub(crate) path: String,
    pub(crate) pattern: PathPattern,
    pub(crate) def: Arc<ConsumerDef>,
    pub(crate) name: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) tags: Vec<String>,
    pub(crate) alias: String,
    pub(crate) layer: Arc<dyn Layer>,
    pub(crate) default_topic: Option<Arc<TopicDef>>,
    pub(crate) camelize: bool,
    pub(crate) send_completion: bool,
    pub(crate) error_format: ErrorFormat,
    pub(crate) sequential: bool,
    pub(crate) max_in_flight: usize,
    pub(crate) reject_before_upgrade: bool,
    subprotocols: Vec<String>,
    user_from: Option<AuthFn>,
}

impl std::fmt::Debug for Route {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Route")
            .field("path", &self.path)
            .field("consumer", &self.def.type_name)
            .finish_non_exhaustive()
    }
}

impl Route {
    /// The pattern as given, "/ws/chat/{room}": AsyncAPI's channel address.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// The path parameters in order.
    pub fn param_names(&self) -> Vec<String> {
        self.pattern.params()
    }

    /// The route parameters when url_path matches the route's pattern, also
    /// when a router mounted it under a prefix.
    pub fn matches(&self, url_path: &str) -> Option<Params> {
        self.pattern.matches_suffix(url_path).map(Params::from)
    }

    /// Whether connecting runs authentication (and sends the authentication message).
    pub fn authenticates(&self) -> bool {
        self.authenticator().is_some()
    }

    /// Whether adapters must call [`Engine::preflight`] before upgrading.
    pub fn rejects_before_upgrade(&self) -> bool {
        self.reject_before_upgrade
    }

    /// The subprotocol to echo in the handshake: the first one the client offered that
    /// the route accepts. Adapters call it before upgrading.
    pub fn select_subprotocol(&self, request: &Request) -> Option<String> {
        request.subprotocols().into_iter().find(|offered| {
            self.subprotocols
                .iter()
                .any(|accepted| accepted.eq_ignore_ascii_case(offered))
        })
    }

    pub(crate) fn authenticator(&self) -> Option<&AuthFn> {
        self.def.authenticate.as_ref().or(self.user_from.as_ref())
    }
}

impl Engine {
    /// An engine with the defaults and one in-memory layer.
    pub fn new() -> Self {
        Self::builder().build()
    }

    pub fn builder() -> EngineBuilder {
        EngineBuilder::default()
    }

    pub fn config(&self) -> &Config {
        &self.0.config
    }

    pub fn layers(&self) -> &Layers {
        &self.0.layers
    }

    /// A publisher on the engine's layers.
    pub fn publisher(&self) -> Publisher {
        Publisher::new(self.0.layers.clone())
    }

    /// Mounts a consumer on a path pattern such as "/ws/chat/{room}".
    /// Definition mistakes (duplicate actions, an unknown layer, a bad
    /// pattern) are reported here, at startup.
    pub fn route(&self, path: &str, consumer: impl IntoConsumer) -> Result<Arc<Route>> {
        self.route_with(path, consumer, RouteOptions::default())
    }

    pub fn route_with(
        &self,
        path: &str,
        consumer: impl IntoConsumer,
        options: RouteOptions,
    ) -> Result<Arc<Route>> {
        self.mount(path, consumer.into_consumer().build()?, None, options)
    }

    /// Serves one topic on its own route (Python's `Topic.as_consumer()`):
    /// connecting subscribes the topic filled from the URL parameters, and
    /// frames need no envelope.
    pub fn topic_route(&self, path: &str, topic: impl IntoTopic) -> Result<Arc<Route>> {
        self.topic_route_with(path, topic, RouteOptions::default())
    }

    pub fn topic_route_with(
        &self,
        path: &str,
        topic: impl IntoTopic,
        mut options: RouteOptions,
    ) -> Result<Arc<Route>> {
        let topic = topic.into_topic().build()?;
        let mut host = ConsumerDef::empty(&topic.def.type_name);
        let topic = Arc::new(topic);
        host.topics.push(topic.clone());
        if options.layer.is_none() {
            options.layer.clone_from(&topic.layer);
        }
        self.mount(path, host, Some(topic), options)
    }

    fn mount(
        &self,
        path: &str,
        def: ConsumerDef,
        default_topic: Option<Arc<TopicDef>>,
        options: RouteOptions,
    ) -> Result<Arc<Route>> {
        let definition = |message: String| Error::Definition(message);
        let pattern = PathPattern::parse(path).map_err(|err| definition(err.to_string()))?;
        if let Some(topic) = &default_topic {
            let provided = pattern.params();
            for name in topic.pattern.params() {
                if !provided.contains(&name) {
                    return Err(definition(format!(
                        "topic pattern {:?} needs URL parameter {name:?} that route {path:?} does not provide",
                        topic.pattern.as_str()
                    )));
                }
            }
        }
        let alias = options.layer.clone().unwrap_or_else(|| DEFAULT_ALIAS.to_string());
        let layer = self
            .0
            .layers
            .get(&alias)
            .map_err(|err| definition(format!("route {path:?}: {err}")))?;
        for topic in &def.topics {
            if let Some(own) = &topic.layer
                && *own != alias
            {
                return Err(definition(format!(
                    "route {path:?} uses layer {alias:?} but topic {} declares layer {own:?}; subscribers and broadcasts would not meet",
                    topic.def.type_name
                )));
            }
        }
        let config = &self.0.config;
        let route = Arc::new(Route {
            path: path.to_string(),
            pattern,
            def: Arc::new(def),
            name: options.name,
            description: options.description,
            tags: options.tags,
            alias,
            layer,
            default_topic,
            camelize: options.camelize.unwrap_or(config.camelize),
            send_completion: options.send_completion.unwrap_or(config.send_completion),
            error_format: options.error_format.unwrap_or(config.error_format),
            sequential: options.sequential,
            max_in_flight: options.max_in_flight.unwrap_or(config.max_in_flight),
            reject_before_upgrade: options
                .reject_before_upgrade
                .unwrap_or(config.reject_before_upgrade),
            subprotocols: options
                .subprotocols
                .unwrap_or_else(|| config.subprotocols.clone()),
            user_from: options.user_from,
        });
        let mut routes = self.0.routes.write().expect("routes lock");
        if routes.iter().any(|r| r.path == path) {
            return Err(definition(format!("route {path:?} mounted twice")));
        }
        routes.push(route.clone());
        tracing::debug!(path, consumer = %route.def.type_name, "chanx: mounted");
        Ok(route)
    }

    /// The mounted routes in order.
    pub fn routes(&self) -> Vec<Arc<Route>> {
        self.0.routes.read().expect("routes lock").clone()
    }

    /// Finds the route serving url_path exactly, for adapters without a
    /// router. The most specific route wins: fewer parameters first, then the
    /// longer pattern. The parameters are percent-decoded.
    pub fn lookup(&self, url_path: &str) -> Option<(Arc<Route>, Params)> {
        self.routes()
            .into_iter()
            .filter_map(|route| {
                let params = route.pattern.matches(url_path)?;
                Some((route, Params::from(params).percent_decoded()))
            })
            .min_by_key(|(route, _)| (route.pattern.params().len(), usize::MAX - route.path.len()))
    }

    /// Runs authentication before the upgrade when the route rejects before
    /// upgrading. A failure carries the HTTP status for the adapter to answer;
    /// on success the user is kept on request for [`serve`](Self::serve).
    pub async fn preflight(&self, route: &Arc<Route>, request: &Arc<Request>) -> Result<(), AuthError> {
        let Some(auth) = route.authenticator().filter(|_| route.reject_before_upgrade) else {
            return Ok(());
        };
        // No socket yet: everything but sending works, as after the upgrade.
        let conn = Conn::detached(self.clone(), route.clone(), request.clone());
        let user = conn::call_auth(auth, Context::base(&conn), request.clone()).await?;
        *request.pre_user.lock().expect("pre_user lock") = Some(user);
        Ok(())
    }

    /// Runs an accepted connection until it closes. Adapters call it after the
    /// upgrade.
    pub async fn serve(
        &self,
        route: &Arc<Route>,
        transport: impl Transport,
        request: impl Into<Arc<Request>>,
    ) {
        conn::serve(self.clone(), route.clone(), Box::new(transport), request.into()).await;
    }

    /// Registers a connection unless the engine is shutting down.
    pub(crate) fn register(&self, conn: &Conn) -> bool {
        let mut registry = self.0.conns.lock().expect("conns lock");
        if registry.closing {
            return false;
        }
        registry.conns.insert(conn.registry_key(), conn.clone());
        self.0.active.send_modify(|n| *n += 1);
        true
    }

    pub(crate) fn unregister(&self, conn: &Conn) {
        self.0
            .conns
            .lock()
            .expect("conns lock")
            .conns
            .remove(&conn.registry_key());
        self.0.active.send_modify(|n| *n -= 1);
    }

    /// The number of open connections.
    pub fn connection_count(&self) -> usize {
        *self.0.active.borrow()
    }

    /// Closes every connection with 1001 and waits for their handlers and
    /// cleanup. New connections are refused.
    pub async fn shutdown(&self) {
        let conns: Vec<Conn> = {
            let mut registry = self.0.conns.lock().expect("conns lock");
            registry.closing = true;
            registry.conns.values().cloned().collect()
        };
        for conn in conns {
            conn.close(close::GOING_AWAY, "server shutting down");
        }
        let mut active = self.0.active.subscribe();
        let _ = active.wait_for(|n| *n == 0).await;
        if self.0.own_layer {
            let _ = self.0.layers.close().await;
        }
    }

    /// Like [`shutdown`](Self::shutdown), giving up after limit; false when
    /// connections were still open.
    pub async fn shutdown_timeout(&self, limit: Duration) -> bool {
        tokio::time::timeout(limit, self.shutdown()).await.is_ok()
    }
}
