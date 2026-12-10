use std::future::IntoFuture;
use std::sync::Arc;

use chanx_layers::{Layer, Layers, Message as LayerMessage};
use chanx_protocol::{EVENT_CHANNEL, EVENT_TOPIC, safe_group_name};
use serde_json::Value;

use crate::consumer::Topic;
use crate::context::send_group_message;
use crate::error::{BoxFuture, Error, Result};
use crate::message::{IntoOutgoing, Outgoing};

/// Pushes to sockets from outside one: HTTP handlers, workers, cron jobs. It
/// needs layers only, no engine and no WebSocket dependency, and over a shared
/// Redis it reaches sockets held by chanx servers in other languages too.
#[derive(Clone)]
pub struct Publisher {
    layers: Layers,
    alias: String,
    /// Set by [`Publisher::layer`]: overrides a topic's own layer.
    explicit: bool,
}

/// The layer group of a topic: the topic in the type's namespace.
pub(crate) fn topic_group(namespace: &str, topic: &str) -> Result<String> {
    safe_group_name(namespace, &[topic])
        .ok_or_else(|| Error::msg(format!("chanx: topic {topic:?} has no usable group name")))
}

fn channel_event(event: Outgoing) -> LayerMessage {
    let mut message = LayerMessage::new();
    message.insert("type".into(), EVENT_CHANNEL.into());
    message.insert("event_data".into(), event.into_layer_value());
    message
}

impl Publisher {
    /// A publisher on the "default" layer of layers.
    pub fn new(layers: Layers) -> Self {
        Self {
            layers,
            alias: String::new(),
            explicit: false,
        }
    }

    /// A publisher on another layer alias.
    pub fn layer(&self, alias: impl Into<String>) -> Self {
        Self {
            layers: self.layers.clone(),
            alias: alias.into(),
            explicit: true,
        }
    }

    pub(crate) fn on_default(mut self, alias: &str) -> Self {
        self.alias = alias.to_string();
        self
    }

    fn resolve(&self, alias: &str) -> Result<Arc<dyn Layer>> {
        Ok(self.layers.get(alias)?)
    }

    /// Sends an event to every connection in the groups; their event handler
    /// for its action runs.
    pub async fn broadcast_event<S: AsRef<str>>(
        &self,
        event: impl IntoOutgoing,
        groups: impl IntoIterator<Item = S>,
    ) -> Result<()> {
        let layer = self.resolve(&self.alias)?;
        let message = channel_event(event.into_outgoing()?);
        let mut first_error = None;
        for group in groups {
            if let Err(err) = layer.group_send(group.as_ref(), message.clone()).await {
                first_error.get_or_insert(err);
            }
        }
        first_error.map_or(Ok(()), |err| Err(err.into()))
    }

    /// Sends an event to one connection by its channel name.
    pub async fn send_event(&self, channel: &str, event: impl IntoOutgoing) -> Result<()> {
        let layer = self.resolve(&self.alias)?;
        Ok(layer.send(channel, channel_event(event.into_outgoing()?)).await?)
    }

    /// Forwards a message unchanged to every connection in the groups, from
    /// outside a consumer.
    pub async fn broadcast_message<S: AsRef<str>>(
        &self,
        message: impl IntoOutgoing,
        groups: impl IntoIterator<Item = S>,
    ) -> Result<()> {
        let layer = self.resolve(&self.alias)?;
        let groups: Vec<String> = groups.into_iter().map(|g| g.as_ref().to_string()).collect();
        let message = message.into_outgoing()?.into_layer_value();
        send_group_message(&layer, &groups, message, false, "").await
    }

    /// Pushes an event to everyone subscribed to topic on topic type `T`, on
    /// the layer `T` names unless the publisher was pointed at one:
    ///
    /// ```ignore
    /// publisher.broadcast_topic::<RoomTopic>("room:lobby", event).seq(7).await?;
    /// ```
    pub fn broadcast_topic<T: Topic>(&self, topic: &str, event: impl IntoOutgoing) -> TopicBroadcast {
        let alias = match T::LAYER {
            Some(own) if !self.explicit => own,
            _ => &self.alias,
        };
        let target = self
            .resolve(alias)
            .map(|layer| (layer, T::NAMESPACE.to_string(), topic.to_string()));
        TopicBroadcast::new(target, event.into_outgoing())
    }

    /// Like [`broadcast_topic`](Self::broadcast_topic) for a topic known only
    /// by its group namespace, such as one served by another language.
    pub fn broadcast_topic_in(
        &self,
        namespace: &str,
        topic: &str,
        event: impl IntoOutgoing,
    ) -> TopicBroadcast {
        let target = self
            .resolve(&self.alias)
            .map(|layer| (layer, namespace.to_string(), topic.to_string()));
        TopicBroadcast::new(target, event.into_outgoing())
    }
}

/// A topic broadcast being configured; await it to send.
#[must_use = "a broadcast does nothing until awaited"]
pub struct TopicBroadcast {
    target: Result<(Arc<dyn Layer>, String, String)>,
    event: Result<Outgoing>,
    seq: Option<i64>,
}

impl TopicBroadcast {
    pub(crate) fn new(
        target: Result<(Arc<dyn Layer>, String, String)>,
        event: Result<Outgoing>,
    ) -> Self {
        Self {
            target,
            event,
            seq: None,
        }
    }

    /// Stamps the broadcast with a caller-assigned sequence number, for gap
    /// detection. Leave it unset on a topic with several writers.
    pub fn seq(mut self, seq: i64) -> Self {
        self.seq = Some(seq);
        self
    }

    /// Like [`seq`](Self::seq) for a number that may be absent.
    pub fn maybe_seq(mut self, seq: Option<i64>) -> Self {
        self.seq = seq;
        self
    }
}

impl IntoFuture for TopicBroadcast {
    type Output = Result<()>;
    type IntoFuture = BoxFuture<'static, Result<()>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let (layer, namespace, topic) = self.target?;
            let group = topic_group(&namespace, &topic)?;
            let mut message = LayerMessage::new();
            message.insert("type".into(), EVENT_TOPIC.into());
            message.insert("topic".into(), topic.into());
            message.insert("seq".into(), self.seq.map_or(Value::Null, Value::from));
            message.insert("event_data".into(), self.event?.into_layer_value());
            Ok(layer.group_send(&group, message).await?)
        })
    }
}
