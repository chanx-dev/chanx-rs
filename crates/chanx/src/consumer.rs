//! Consumer and topic definitions: the builders the macros expand to, and the
//! frozen definitions dispatch and AsyncAPI read.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use chanx_protocol::Pattern;
use serde::Serialize;
use serde_json::Value;

use crate::auth::{AuthError, Credential, User};
use crate::conn::Conn;
use crate::context::Context;
use crate::error::{BoxError, BoxFuture, Error};
use crate::message::{Message, MessageInfo, Outgoing, Reply};
use crate::request::{Params, Request};
use crate::schema::{Issue, Validator};

/// Documents one handler in AsyncAPI.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Operation {
    /// The operation name: the method name by default.
    pub name: Option<String>,
    pub summary: Option<String>,
    pub description: Option<String>,
    pub tags: Vec<String>,
    /// What the handler sends when its return type does not say: a handler
    /// returning [`Outgoing`], or one that broadcasts.
    pub replies: Vec<MessageInfo>,
}

impl Operation {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn summary(mut self, summary: impl Into<String>) -> Self {
        self.summary = Some(summary.into());
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        self.tags.push(tag.into());
        self
    }

    pub fn reply<M: Message>(mut self) -> Self {
        self.replies.push(M::info());
        self
    }
}

type Decoded = Box<dyn Any + Send>;
type DecodeFn = fn(Option<Value>) -> Result<Decoded, serde_json::Error>;
type CallFn =
    Arc<dyn Fn(Context, Decoded) -> BoxFuture<'static, Result<Option<Outgoing>, BoxError>> + Send + Sync>;

fn decode_message<M: Message>(payload: Option<Value>) -> Result<Decoded, serde_json::Error> {
    M::from_payload(payload).map(|m| Box::new(m) as Decoded)
}

pub(crate) struct Handler {
    pub method: String,
    pub op: Operation,
    pub input: MessageInfo,
    pub outputs: Vec<MessageInfo>,
    pub event: bool,
    pub passthrough: bool,
    /// Whether the handler's return value can be a reply.
    pub replies: bool,
    pub validator: Option<Validator>,
    pub decode: DecodeFn,
    pub call: CallFn,
}

pub(crate) type AuthFn =
    Arc<dyn Fn(Context, Arc<Request>) -> BoxFuture<'static, Result<User, AuthError>> + Send + Sync>;
pub(crate) type AuthDataFn = Arc<dyn Fn(&Context, &User) -> Value + Send + Sync>;
pub(crate) type GroupsFn = Arc<dyn Fn(&Conn) -> Vec<String> + Send + Sync>;
pub(crate) type HookFn = Arc<dyn Fn(Context) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;
pub(crate) type DisconnectFn = Arc<dyn Fn(Context) -> BoxFuture<'static, ()> + Send + Sync>;
pub(crate) type AuthorizeFn =
    Arc<dyn Fn(Context, Params) -> BoxFuture<'static, Result<bool, BoxError>> + Send + Sync>;

/// Replaces the default answer to a frame that failed validation.
pub type ValidationHook = Arc<dyn Fn(Context, Vec<Issue>) -> BoxFuture<'static, ()> + Send + Sync>;
/// Replaces the default handling of a failed handler: the action and its error.
pub type FailureHook = Arc<dyn Fn(Context, String, BoxError) -> BoxFuture<'static, ()> + Send + Sync>;

#[derive(Default)]
struct Core {
    type_name: String,
    handlers: Vec<Handler>,
    passthrough: Vec<Handler>,
    emits: Vec<MessageInfo>,
    topics: Vec<TopicBuilder>,
    errors: Vec<String>,

    authenticate: Option<AuthFn>,
    auth_data: Option<AuthDataFn>,
    credentials: Vec<Credential>,
    groups: Vec<GroupsFn>,
    on_connect: Option<HookFn>,
    on_disconnect: Option<DisconnectFn>,
    on_validation: Option<ValidationHook>,
    on_handler_error: Option<FailureHook>,
    on_event_error: Option<FailureHook>,

    authorize: Option<AuthorizeFn>,
    on_subscribe: Option<HookFn>,
    on_unsubscribe: Option<HookFn>,
}

impl Core {
    fn add<M, R, E, F, Fut>(&mut self, event: bool, op: Operation, handler: F)
    where
        M: Message,
        R: Reply + 'static,
        E: Into<BoxError>,
        F: Fn(Context, M) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, E>> + Send + 'static,
    {
        let input = M::info();
        let mut outputs = R::outputs();
        outputs.extend(op.replies.iter().cloned());
        let call: CallFn = Arc::new(move |ctx, decoded| match decoded.downcast::<M>() {
            Ok(message) => {
                let fut = handler(ctx, *message);
                Box::pin(async move {
                    let reply = fut.await.map_err(Into::into)?;
                    reply.into_reply().map_err(BoxError::from)
                })
            }
            Err(_) => Box::pin(async { Err(BoxError::from("handler received another message type")) }),
        });
        self.handlers.push(Handler {
            method: op
                .name
                .clone()
                .unwrap_or_else(|| format!("handle_{}", input.action)),
            validator: validator_of(&input),
            op,
            input,
            outputs,
            event,
            passthrough: false,
            replies: R::REPLIES,
            decode: decode_message::<M>,
            call,
        });
    }

    fn add_passthrough<M: Message>(&mut self) {
        let input = M::info();
        let call: CallFn = Arc::new(|_, decoded| {
            Box::pin(async move {
                let message = decoded
                    .downcast::<M>()
                    .map_err(|_| BoxError::from("passthrough received another message type"))?;
                Ok(Some(Outgoing::from_message(&*message)?))
            })
        });
        self.passthrough.push(Handler {
            method: String::new(),
            op: Operation::default(),
            validator: validator_of(&input),
            outputs: vec![input.clone()],
            input,
            event: true,
            passthrough: true,
            replies: true,
            decode: decode_message::<M>,
            call,
        });
    }

    fn merge(&mut self, other: Core) {
        self.handlers.extend(other.handlers);
        self.passthrough.extend(other.passthrough);
        self.emits.extend(other.emits);
        self.topics.extend(other.topics);
        self.errors.extend(other.errors);
        self.credentials.extend(other.credentials);
        self.groups.extend(other.groups);
        macro_rules! inherit {
            ($($hook:ident),*) => {$(
                if self.$hook.is_none() {
                    self.$hook = other.$hook;
                }
            )*};
        }
        inherit!(
            authenticate,
            auth_data,
            on_connect,
            on_disconnect,
            on_validation,
            on_handler_error,
            on_event_error,
            authorize,
            on_subscribe,
            on_unsubscribe
        );
    }

    fn freeze(self) -> Result<ConsumerDef, Error> {
        let name = self.type_name.clone();
        let mut errors = self.errors;
        let mut handlers: HashMap<String, Arc<Handler>> = HashMap::new();
        let mut events: HashMap<String, Arc<Handler>> = HashMap::new();
        let mut order = Vec::new();
        for handler in self.handlers {
            let handler = Arc::new(handler);
            let (map, kind) = if handler.event {
                (&mut events, "event handlers")
            } else {
                (&mut handlers, "handlers")
            };
            if let Some(existing) = map.get(handler.input.action) {
                errors.push(format!(
                    "{name}: two {kind} for action {:?}: {} and {}",
                    handler.input.action, existing.method, handler.method
                ));
                continue;
            }
            map.insert(handler.input.action.to_string(), handler.clone());
            order.push(handler);
        }
        // Message handlers first, then events, as the documentation lists them.
        order.sort_by_key(|h| h.event);
        let mut forwarded: Vec<&str> = Vec::new();
        for handler in self.passthrough {
            let action = handler.input.action;
            if forwarded.contains(&action) {
                errors.push(format!("{name}: action {action:?} is passed through twice"));
                continue;
            }
            forwarded.push(action);
            // An explicit handler for the same action wins.
            if !events.contains_key(action) {
                let handler = Arc::new(handler);
                events.insert(action.to_string(), handler.clone());
                order.push(handler);
            }
        }
        let mut topics = Vec::new();
        for topic in self.topics {
            match topic.build() {
                Ok(def) => topics.push(Arc::new(def)),
                Err(err) => errors.push(err.to_string()),
            }
        }
        if !errors.is_empty() {
            return Err(Error::Definition(errors.join("; ")));
        }
        Ok(ConsumerDef {
            type_name: name,
            handlers,
            events,
            order,
            emits: self.emits,
            topics,
            authenticate: self.authenticate,
            auth_data: self.auth_data,
            credentials: self.credentials,
            groups: self.groups,
            on_connect: self.on_connect,
            on_disconnect: self.on_disconnect,
            on_validation: self.on_validation,
            on_handler_error: self.on_handler_error,
            on_event_error: self.on_event_error,
            authorize: self.authorize,
            on_subscribe: self.on_subscribe,
            on_unsubscribe: self.on_unsubscribe,
        })
    }
}

fn validator_of(info: &MessageInfo) -> Option<Validator> {
    info.payload.as_ref().map(|p| Validator::new(p.root_schema()))
}

fn hook<F, Fut, E>(f: F) -> HookFn
where
    F: Fn(Context) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), E>> + Send + 'static,
    E: Into<BoxError>,
{
    Arc::new(move |ctx| {
        let fut = f(ctx);
        Box::pin(async move { fut.await.map_err(Into::into) })
    })
}

fn failure_hook<F, Fut>(f: F) -> FailureHook
where
    F: Fn(Context, String, BoxError) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    Arc::new(move |ctx, action, err| Box::pin(f(ctx, action, err)))
}

/// The frozen definition of a consumer or of a topic's handler set.
pub(crate) struct ConsumerDef {
    pub type_name: String,
    /// Client to server, by action.
    pub handlers: HashMap<String, Arc<Handler>>,
    /// Server to server, by action.
    pub events: HashMap<String, Arc<Handler>>,
    pub order: Vec<Arc<Handler>>,
    pub emits: Vec<MessageInfo>,
    pub topics: Vec<Arc<TopicDef>>,

    pub authenticate: Option<AuthFn>,
    pub auth_data: Option<AuthDataFn>,
    pub credentials: Vec<Credential>,
    pub groups: Vec<GroupsFn>,
    pub on_connect: Option<HookFn>,
    pub on_disconnect: Option<DisconnectFn>,
    pub on_validation: Option<ValidationHook>,
    pub on_handler_error: Option<FailureHook>,
    pub on_event_error: Option<FailureHook>,

    pub authorize: Option<AuthorizeFn>,
    pub on_subscribe: Option<HookFn>,
    pub on_unsubscribe: Option<HookFn>,
}

impl ConsumerDef {
    pub(crate) fn empty(type_name: &str) -> Self {
        Core {
            type_name: type_name.to_string(),
            ..Core::default()
        }
        .freeze()
        .expect("an empty definition is valid")
    }
}

pub(crate) struct TopicDef {
    pub def: ConsumerDef,
    pub pattern: Pattern,
    /// The group namespace.
    pub namespace: String,
    pub description: Option<String>,
    pub layer: Option<String>,
    pub ordered: bool,
}

macro_rules! handler_methods {
    ($builder:ident) => {
        impl $builder {
            /// Handles a client message. The action comes from the message type
            /// and the reply from the return type.
            pub fn on<M, R, E, F, Fut>(self, handler: F) -> Self
            where
                M: Message,
                R: Reply + 'static,
                E: Into<BoxError>,
                F: Fn(Context, M) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = Result<R, E>> + Send + 'static,
            {
                self.on_with(Operation::default(), handler)
            }

            /// Like [`on`](Self::on), with the operation's documentation.
            pub fn on_with<M, R, E, F, Fut>(mut self, operation: Operation, handler: F) -> Self
            where
                M: Message,
                R: Reply + 'static,
                E: Into<BoxError>,
                F: Fn(Context, M) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = Result<R, E>> + Send + 'static,
            {
                self.core.add(false, operation, handler);
                self
            }

            /// Handles an event sent through the channel layer, server to
            /// server. The return value is pushed to the client.
            pub fn on_event<M, R, E, F, Fut>(self, handler: F) -> Self
            where
                M: Message,
                R: Reply + 'static,
                E: Into<BoxError>,
                F: Fn(Context, M) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = Result<R, E>> + Send + 'static,
            {
                self.on_event_with(Operation::default(), handler)
            }

            /// Like [`on_event`](Self::on_event), with the operation's documentation.
            pub fn on_event_with<M, R, E, F, Fut>(mut self, operation: Operation, handler: F) -> Self
            where
                M: Message,
                R: Reply + 'static,
                E: Into<BoxError>,
                F: Fn(Context, M) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = Result<R, E>> + Send + 'static,
            {
                self.core.add(true, operation, handler);
                self
            }

            /// Forwards event `M` to the client unchanged. An explicit event
            /// handler for the same action wins.
            pub fn passthrough<M: Message>(mut self) -> Self {
                self.core.add_passthrough::<M>();
                self
            }

            /// Declares a message no handler's signature shows, such as one
            /// pushed from a hook, so AsyncAPI documents it.
            pub fn emits<M: Message>(mut self) -> Self {
                self.core.emits.push(M::info());
                self
            }

            /// Replaces the answer to a frame that failed validation.
            pub fn on_validation_error<F, Fut>(mut self, f: F) -> Self
            where
                F: Fn(Context, Vec<Issue>) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = ()> + Send + 'static,
            {
                self.core.on_validation = Some(Arc::new(move |ctx, issues| Box::pin(f(ctx, issues))));
                self
            }

            /// Replaces the answer to a handler that failed: its action and error.
            pub fn on_handler_error<F, Fut>(mut self, f: F) -> Self
            where
                F: Fn(Context, String, BoxError) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = ()> + Send + 'static,
            {
                self.core.on_handler_error = Some(failure_hook(f));
                self
            }

            /// Replaces the logging of an event handler that failed.
            pub fn on_event_error<F, Fut>(mut self, f: F) -> Self
            where
                F: Fn(Context, String, BoxError) -> Fut + Send + Sync + 'static,
                Fut: Future<Output = ()> + Send + 'static,
            {
                self.core.on_event_error = Some(failure_hook(f));
                self
            }
        }
    };
}

/// Builds a consumer from closures. `#[chanx::consumer]` expands to these
/// calls; use it directly for dynamic consumers and tests.
///
/// ```
/// use chanx::{ConsumerBuilder, Context, PingMessage, PongMessage};
///
/// let consumer = ConsumerBuilder::new("PingConsumer")
///     .on(|_ctx: Context, _m: PingMessage| async { Ok::<_, chanx::Error>(PongMessage) });
/// # let _ = consumer;
/// ```
pub struct ConsumerBuilder {
    core: Core,
}

handler_methods!(ConsumerBuilder);

impl ConsumerBuilder {
    /// name is the consumer's type name, as `ChatConsumer`: the AsyncAPI
    /// channel is named after it.
    pub fn new(type_name: impl Into<String>) -> Self {
        Self {
            core: Core {
                type_name: type_name.into(),
                ..Core::default()
            },
        }
    }

    /// Authenticates a connection. When set, the `authentication` message is
    /// always sent, and a failure closes the socket. The returned value becomes
    /// the connection's user.
    pub fn authenticate<T, F, Fut>(mut self, f: F) -> Self
    where
        T: Send + Sync + 'static,
        F: Fn(Context, Arc<Request>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, AuthError>> + Send + 'static,
    {
        self.core.authenticate = Some(Arc::new(move |ctx, request| {
            let fut = f(ctx, request);
            Box::pin(async move { fut.await.map(|user| Arc::new(user) as User) })
        }));
        self
    }

    /// What the client may see of the user in the authentication message's
    /// `data`, null by default.
    pub fn authentication_data<S, F>(mut self, f: F) -> Self
    where
        S: Serialize,
        F: Fn(&Context, &User) -> S + Send + Sync + 'static,
    {
        self.core.auth_data = Some(Arc::new(move |ctx, user| {
            serde_json::to_value(f(ctx, user)).unwrap_or(Value::Null)
        }));
        self
    }

    /// Documents where authentication reads its credential.
    pub fn credentials(mut self, credentials: impl IntoIterator<Item = Credential>) -> Self {
        self.core.credentials.extend(credentials);
        self
    }

    /// The layer groups a connection joins. Several calls add up.
    pub fn groups<F>(mut self, f: F) -> Self
    where
        F: Fn(&Conn) -> Vec<String> + Send + Sync + 'static,
    {
        self.core.groups.push(Arc::new(f));
        self
    }

    /// Runs once the connection is authenticated and in its groups (Python's
    /// `post_authentication`). An error closes the socket with 1011.
    pub fn on_connect<F, Fut, E>(mut self, f: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.core.on_connect = Some(hook(f));
        self
    }

    /// Runs when the connection ends, while it is still in its groups.
    pub fn on_disconnect<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.core.on_disconnect = Some(Arc::new(move |ctx| Box::pin(f(ctx))));
        self
    }

    /// Hosts a topic: clients subscribe to it over this consumer's socket.
    pub fn topic(mut self, topic: impl IntoTopic) -> Self {
        self.core.topics.push(topic.into_topic());
        self
    }

    /// Adds another consumer's handlers, groups and topics; its hooks apply
    /// where this consumer has none.
    pub fn mixin(mut self, other: impl IntoConsumer) -> Self {
        self.core.merge(other.into_consumer().core);
        self
    }

    pub(crate) fn build(self) -> Result<ConsumerDef, Error> {
        self.core.freeze()
    }
}

/// A consumer: a value that serves every connection of its routes. Implemented
/// by `#[chanx::consumer]`.
pub trait Consumer: Send + Sync + 'static {
    fn consumer(self: Arc<Self>) -> ConsumerBuilder;
}

/// What a route accepts: a [`Consumer`] or a [`ConsumerBuilder`].
pub trait IntoConsumer {
    fn into_consumer(self) -> ConsumerBuilder;
}

impl<C: Consumer> IntoConsumer for C {
    fn into_consumer(self) -> ConsumerBuilder {
        Arc::new(self).consumer()
    }
}

impl<C: Consumer> IntoConsumer for Arc<C> {
    fn into_consumer(self) -> ConsumerBuilder {
        self.consumer()
    }
}

impl IntoConsumer for ConsumerBuilder {
    fn into_consumer(self) -> ConsumerBuilder {
        self
    }
}

/// Builds a consumer's definition without mounting it, for a one-line unit test
/// of duplicate actions and hosted topics.
pub fn check(consumer: impl IntoConsumer) -> Result<(), Error> {
    consumer.into_consumer().build().map(drop)
}

/// Like [`check`] for a topic.
pub fn check_topic(topic: impl IntoTopic) -> Result<(), Error> {
    topic.into_topic().build().map(drop)
}

/// Builds a topic from closures. `#[chanx::topic]` expands to these calls.
pub struct TopicBuilder {
    core: Core,
    pattern: String,
    namespace: String,
    description: Option<String>,
    layer: Option<String>,
    ordered: bool,
}

handler_methods!(TopicBuilder);

impl TopicBuilder {
    /// name is the topic's type name, as `RoomTopic`: its group namespace,
    /// which servers in other languages must share. pattern is like
    /// "room:{room_name}".
    pub fn new(type_name: impl Into<String>, pattern: impl Into<String>) -> Self {
        let type_name = type_name.into();
        Self {
            core: Core {
                type_name: type_name.clone(),
                ..Core::default()
            },
            pattern: pattern.into(),
            namespace: type_name,
            description: None,
            layer: None,
            ordered: false,
        }
    }

    /// Overrides the group namespace.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// The layer alias the topic lives on, when not "default".
    pub fn layer(mut self, alias: impl Into<String>) -> Self {
        self.layer = Some(alias.into());
        self
    }

    /// Handles a subscriber's frames for one topic in arrival order.
    pub fn ordered(mut self, ordered: bool) -> Self {
        self.ordered = ordered;
        self
    }

    /// Decides whether the connection may subscribe; the parameters are the
    /// topic's.
    pub fn authorize<F, Fut, E>(mut self, f: F) -> Self
    where
        F: Fn(Context, Params) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<bool, E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.core.authorize = Some(Arc::new(move |ctx, params| {
            let fut = f(ctx, params);
            Box::pin(async move { fut.await.map_err(Into::into) })
        }));
        self
    }

    /// Runs after a subscription is confirmed. What it sends is state, not a
    /// reply: it carries no ref.
    pub fn on_subscribe<F, Fut, E>(mut self, f: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.core.on_subscribe = Some(hook(f));
        self
    }

    /// Runs on unsubscribe and on disconnect.
    pub fn on_unsubscribe<F, Fut, E>(mut self, f: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.core.on_unsubscribe = Some(hook(f));
        self
    }

    pub(crate) fn build(self) -> Result<TopicDef, Error> {
        let name = self.core.type_name.clone();
        let pattern =
            Pattern::parse(&self.pattern).map_err(|err| Error::Definition(format!("{name}: {err}")))?;
        if !self.core.topics.is_empty() {
            return Err(Error::Definition(format!("topic {name} cannot host topics")));
        }
        Ok(TopicDef {
            def: self.core.freeze()?,
            pattern,
            namespace: self.namespace,
            description: self.description,
            layer: self.layer,
            ordered: self.ordered,
        })
    }
}

/// A topic: a pattern plus its own handlers and hooks. Implemented by
/// `#[chanx::topic]`.
pub trait Topic: Send + Sync + 'static {
    /// Like "room:{room_name}". A parameter stops at ':'.
    const PATTERN: &'static str;
    /// The group namespace: the type name unless overridden.
    const NAMESPACE: &'static str;
    /// The layer alias broadcasts use when the publisher was not pointed at one.
    const LAYER: Option<&'static str> = None;

    fn topic(self: Arc<Self>) -> TopicBuilder;

    /// Fills the pattern: `RoomTopic::format([("room_name", "lobby")])` is "room:lobby".
    fn format<K, V>(params: impl IntoIterator<Item = (K, V)>) -> Result<String, Error>
    where
        K: Into<String>,
        V: Into<String>,
    {
        let params: Params = params.into_iter().collect();
        Pattern::parse(Self::PATTERN)
            .and_then(|p| p.format(params.as_map()))
            .map_err(|err| Error::Definition(err.to_string()))
    }

    /// The layer group subscribers of topic join.
    fn group(topic: &str) -> Result<String, Error> {
        crate::publisher::topic_group(Self::NAMESPACE, topic)
    }
}

/// What can be hosted as a topic: a [`Topic`] or a [`TopicBuilder`].
pub trait IntoTopic {
    fn into_topic(self) -> TopicBuilder;
}

impl<T: Topic> IntoTopic for T {
    fn into_topic(self) -> TopicBuilder {
        Arc::new(self).topic()
    }
}

impl<T: Topic> IntoTopic for Arc<T> {
    fn into_topic(self) -> TopicBuilder {
        self.topic()
    }
}

impl IntoTopic for TopicBuilder {
    fn into_topic(self) -> TopicBuilder {
        self
    }
}
