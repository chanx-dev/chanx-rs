use std::future::{Future, IntoFuture};
use std::sync::Arc;

use chanx_layers::{Layer, Message as LayerMessage};
use chanx_protocol::EVENT_GROUP;
use serde_json::Value;

use crate::conn::Conn;
use crate::consumer::TopicDef;
use crate::error::{BoxFuture, Error, Result};
use crate::frame::Stamp;
use crate::message::{IntoOutgoing, Outgoing};
use crate::publisher::{Publisher, TopicBroadcast};
use crate::request::Params;

#[derive(Default)]
pub(crate) struct Envelope {
    pub ref_id: Option<String>,
    /// `Some("")` is still a topic, as in Python: only a missing or null one is not.
    pub topic: Option<String>,
    pub params: Params,
    pub seq: Option<i64>,
    pub action: String,
    pub topic_def: Option<Arc<TopicDef>>,
}

/// Created per frame or event. It carries the frame's envelope: replies echo
/// its ref and, inside a topic, carry the topic. Cheap to clone and move into
/// spawned tasks.
#[derive(Clone)]
pub struct Context {
    conn: Conn,
    env: Arc<Envelope>,
}

impl Context {
    pub(crate) fn new(conn: Conn, env: Envelope) -> Self {
        Self {
            conn,
            env: Arc::new(env),
        }
    }

    pub(crate) fn base(conn: &Conn) -> Self {
        Self::new(conn.clone(), Envelope::default())
    }

    /// The same context with other envelope fields.
    pub(crate) fn with(&self, change: impl FnOnce(&mut Envelope)) -> Self {
        let mut env = Envelope {
            ref_id: self.env.ref_id.clone(),
            topic: self.env.topic.clone(),
            params: self.env.params.clone(),
            seq: self.env.seq,
            action: self.env.action.clone(),
            topic_def: self.env.topic_def.clone(),
        };
        change(&mut env);
        Self::new(self.conn.clone(), env)
    }

    pub fn conn(&self) -> &Conn {
        &self.conn
    }

    /// The frame's correlation id, echoed on replies.
    pub fn ref_id(&self) -> Option<&str> {
        self.env.ref_id.as_deref()
    }

    /// The topic the frame or event belongs to.
    pub fn topic(&self) -> Option<&str> {
        self.env.topic.as_deref()
    }

    /// The topic's parameters; empty outside a topic.
    pub fn params(&self) -> &Params {
        &self.env.params
    }

    /// A topic parameter, else the route's path parameter, else "".
    pub fn param(&self, name: &str) -> &str {
        if self.env.params.contains(name) {
            self.env.params.get(name)
        } else {
            self.conn.param(name)
        }
    }

    /// The sequence number of the topic event being handled.
    pub fn seq(&self) -> Option<i64> {
        self.env.seq
    }

    /// The action being handled.
    pub fn action(&self) -> &str {
        &self.env.action
    }

    /// The connection's user, when authentication returned a `T`.
    pub fn user<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.conn.user::<T>()
    }

    /// Completes when the connection closes, to stop long work early.
    pub fn cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        self.conn.cancelled()
    }

    fn stamp(&self, with_ref: bool) -> Stamp {
        Stamp {
            ref_id: self.env.ref_id.clone().filter(|_| with_ref),
            topic: self.env.topic.clone(),
            seq: self.env.seq,
            camel: self.conn.route().camelize,
        }
    }

    /// Replies on this connection, echoing the frame's ref (and inside a topic,
    /// stamping the topic and the event's seq).
    pub async fn send(&self, message: impl IntoOutgoing) -> Result<()> {
        self.conn.send(message.into_outgoing()?, &self.stamp(true)).await
    }

    /// Sends without a ref: the server initiated it.
    pub async fn push(&self, message: impl IntoOutgoing) -> Result<()> {
        self.conn.send(message.into_outgoing()?, &self.stamp(false)).await
    }

    /// Sends a message to every connection in the connection's groups:
    ///
    /// ```ignore
    /// ctx.broadcast(ChatNotification { payload }).exclude_self().await?;
    /// ctx.broadcast(notice).to_groups(["staff"]).await?;
    /// ```
    pub fn broadcast(&self, message: impl IntoOutgoing) -> GroupBroadcast {
        GroupBroadcast {
            conn: self.conn.clone(),
            message: message.into_outgoing(),
            groups: None,
            exclude_self: false,
        }
    }

    /// Publishes an event to everyone subscribed to the current topic, this
    /// connection included: `ctx.broadcast_topic(event).seq(7).await?`.
    pub fn broadcast_topic(&self, event: impl IntoOutgoing) -> TopicBroadcast {
        let target = match (&self.env.topic_def, &self.env.topic) {
            (Some(def), Some(topic)) if !topic.is_empty() => {
                Ok((self.conn.layer(), def.namespace.clone(), topic.clone()))
            }
            _ => Err(Error::msg("chanx: broadcast_topic outside a topic")),
        };
        TopicBroadcast::new(target, event.into_outgoing())
    }

    /// A publisher on the engine's layers, defaulting to this route's layer.
    pub fn publisher(&self) -> Publisher {
        self.conn
            .engine()
            .publisher()
            .on_default(&self.conn.route().alias)
    }

    /// Closes the connection after the frames already sent.
    pub fn close(&self, code: u16, reason: &str) {
        self.conn.close(code, reason);
    }
}

/// A group broadcast being configured; await it to send.
#[must_use = "a broadcast does nothing until awaited"]
pub struct GroupBroadcast {
    conn: Conn,
    message: Result<Outgoing>,
    groups: Option<Vec<String>>,
    exclude_self: bool,
}

impl GroupBroadcast {
    /// Broadcasts to these groups instead of the connection's.
    pub fn to_groups<S: Into<String>>(mut self, groups: impl IntoIterator<Item = S>) -> Self {
        self.groups = Some(groups.into_iter().map(Into::into).collect());
        self
    }

    /// Skips the sending connection.
    pub fn exclude_self(mut self) -> Self {
        self.exclude_self = true;
        self
    }
}

impl IntoFuture for GroupBroadcast {
    type Output = Result<()>;
    type IntoFuture = BoxFuture<'static, Result<()>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let message = self.message?.into_layer_value();
            let groups = self.groups.unwrap_or_else(|| self.conn.groups());
            send_group_message(
                &self.conn.layer(),
                &groups,
                message,
                self.exclude_self,
                self.conn.channel_name(),
            )
            .await
        })
    }
}

/// Sends to every group, reporting the first failure after trying them all.
pub(crate) async fn send_group_message(
    layer: &Arc<dyn Layer>,
    groups: &[String],
    message: Value,
    exclude_current: bool,
    from_channel: &str,
) -> Result<()> {
    let mut first_error = None;
    for group in groups {
        let mut event = LayerMessage::new();
        event.insert("type".into(), EVENT_GROUP.into());
        event.insert("message".into(), message.clone());
        event.insert("exclude_current".into(), exclude_current.into());
        event.insert("from_channel".into(), from_channel.into());
        if let Err(err) = layer.group_send(group, event).await {
            first_error.get_or_insert(err);
        }
    }
    first_error.map_or(Ok(()), |err| Err(err.into()))
}
