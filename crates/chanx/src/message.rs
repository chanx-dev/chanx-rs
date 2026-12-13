use std::any::TypeId;
use std::fmt;

use chanx_protocol::ProblemDetails;
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::error::Error;

/// A chanx message: an action plus an optional payload. Derive it:
///
/// ```
/// use chanx::Message;
/// use schemars::JsonSchema;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize, JsonSchema)]
/// struct ChatPayload {
///     message: String,
/// }
///
/// /// Send a chat message
/// #[derive(Message)]
/// #[message(action = "chat")]
/// struct ChatMessage {
///     payload: ChatPayload,
/// }
///
/// #[derive(Message)]
/// #[message(action = "typing")]
/// struct TypingMessage; // payload null
/// ```
///
/// The doc comment is the message's description in AsyncAPI, the type name its
/// name (`name = "..."` overrides), and the payload type drives validation and
/// the documented schema. An `Option<T>` payload may be absent or null.
pub trait Message: Sized + Send + Sync + 'static {
    const ACTION: &'static str;

    /// What chanx reads from the type.
    fn info() -> MessageInfo;

    /// The payload as JSON, null for a message without one.
    fn payload_value(&self) -> Result<Value, serde_json::Error>;

    /// Builds the message from a validated payload; `None` when the frame had
    /// no payload key.
    fn from_payload(payload: Option<Value>) -> Result<Self, serde_json::Error>;
}

/// Describes a message type: its action, AsyncAPI name and payload.
#[derive(Clone)]
#[non_exhaustive]
pub struct MessageInfo {
    pub action: &'static str,
    /// The AsyncAPI name: the Rust type name unless overridden.
    pub name: String,
    pub description: Option<String>,
    pub type_id: TypeId,
    /// `None` for a message whose payload is always null.
    pub payload: Option<PayloadInfo>,
}

/// Describes a payload type.
#[derive(Clone)]
pub struct PayloadInfo {
    /// Whether a frame without a payload is invalid.
    pub required: bool,
    /// Whether null is accepted (an `Option<T>` payload).
    pub nullable: bool,
    /// The schema name of the payload type, as schemars names it.
    pub type_name: String,
    root: fn() -> Value,
    sub: fn(&mut SchemaGenerator) -> Schema,
    default: Option<fn() -> Value>,
}

impl PayloadInfo {
    /// The value a frame without a payload gets, for a `#[message(default)]` payload.
    pub fn default_value(&self) -> Option<Value> {
        self.default.map(|make| make())
    }

    /// The payload's schema as a standalone document, references in `$defs`.
    pub fn root_schema(&self) -> Value {
        (self.root)()
    }

    /// The payload's schema inside a shared generator, which collects the
    /// definitions it references.
    pub fn schema(&self, generator: &mut SchemaGenerator) -> Schema {
        (self.sub)(generator)
    }
}

fn root_schema<T: JsonSchema>() -> Value {
    schemars::generate::SchemaSettings::draft2020_12()
        .into_generator()
        .into_root_schema_for::<T>()
        .to_value()
}

fn sub_schema<T: JsonSchema>(generator: &mut SchemaGenerator) -> Schema {
    generator.subschema_for::<T>()
}

impl MessageInfo {
    pub fn new<M: 'static>(action: &'static str, name: &str, description: Option<&str>) -> Self {
        Self {
            action,
            name: name.to_string(),
            description: description.map(str::to_string),
            type_id: TypeId::of::<M>(),
            payload: None,
        }
    }

    /// Declares a payload of type `T`.
    pub fn with_payload<T: JsonSchema>(mut self, required: bool, nullable: bool) -> Self {
        self.payload = Some(PayloadInfo {
            required,
            nullable,
            type_name: T::schema_name().into_owned(),
            root: root_schema::<T>,
            sub: sub_schema::<T>,
            default: None,
        });
        self
    }

    /// Declares an optional payload of type `T` that defaults to `T::default()`.
    pub fn with_default_payload<T: JsonSchema + Serialize + Default>(mut self) -> Self {
        self = self.with_payload::<T>(false, false);
        if let Some(payload) = &mut self.payload {
            payload.default = Some(|| serde_json::to_value(T::default()).unwrap_or(Value::Null));
        }
        self
    }
}

impl fmt::Debug for MessageInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MessageInfo")
            .field("action", &self.action)
            .field("name", &self.name)
            .field("payload", &self.payload.as_ref().map(|p| &p.type_name))
            .finish()
    }
}

/// A message with its type erased: what goes on the wire or a layer. Build one
/// from any [`Message`] with [`Outgoing::from_message`], or by hand for
/// dynamic actions.
#[derive(Debug, Clone, PartialEq)]
pub struct Outgoing {
    pub action: String,
    pub payload: Value,
}

impl Outgoing {
    pub fn new(action: impl Into<String>, payload: Value) -> Self {
        Self {
            action: action.into(),
            payload,
        }
    }

    pub fn from_message<M: Message>(message: &M) -> Result<Self, Error> {
        Ok(Self {
            action: M::ACTION.to_string(),
            payload: message.payload_value()?,
        })
    }

    /// The `{"action", "payload"}` map a layer carries, never camelized.
    pub(crate) fn into_layer_value(self) -> Value {
        let mut map = serde_json::Map::new();
        map.insert("action".into(), Value::String(self.action));
        map.insert("payload".into(), self.payload);
        Value::Object(map)
    }
}

/// Anything that can be sent: a [`Message`] or an [`Outgoing`].
pub trait IntoOutgoing: Send {
    fn into_outgoing(self) -> Result<Outgoing, Error>;
}

impl<M: Message> IntoOutgoing for M {
    fn into_outgoing(self) -> Result<Outgoing, Error> {
        Outgoing::from_message(&self)
    }
}

impl IntoOutgoing for Outgoing {
    fn into_outgoing(self) -> Result<Outgoing, Error> {
        Ok(self)
    }
}

/// What a handler may return: nothing, a message, or maybe a message. The type
/// documents the operation's reply, as Python reads the return annotation.
pub trait Reply: Send {
    /// False for `()`: the handler answers nothing itself, so what it lists in
    /// `replies(...)` is broadcast or pushed, and documented as sent, not as a reply.
    const REPLIES: bool = true;

    /// The messages this return type can produce, for AsyncAPI.
    fn outputs() -> Vec<MessageInfo>;
    fn into_reply(self) -> Result<Option<Outgoing>, Error>;
}

impl Reply for () {
    const REPLIES: bool = false;

    fn outputs() -> Vec<MessageInfo> {
        Vec::new()
    }
    fn into_reply(self) -> Result<Option<Outgoing>, Error> {
        Ok(None)
    }
}

impl<M: Message> Reply for M {
    fn outputs() -> Vec<MessageInfo> {
        vec![M::info()]
    }
    fn into_reply(self) -> Result<Option<Outgoing>, Error> {
        Outgoing::from_message(&self).map(Some)
    }
}

impl<M: Message> Reply for Option<M> {
    fn outputs() -> Vec<MessageInfo> {
        vec![M::info()]
    }
    fn into_reply(self) -> Result<Option<Outgoing>, Error> {
        self.as_ref().map(Outgoing::from_message).transpose()
    }
}

/// A handler with several possible replies returns [`Outgoing`] and lists them
/// with `#[ws_handler(replies(A, B))]`.
impl Reply for Outgoing {
    fn outputs() -> Vec<MessageInfo> {
        Vec::new()
    }
    fn into_reply(self) -> Result<Option<Outgoing>, Error> {
        Ok(Some(self))
    }
}

impl Reply for Option<Outgoing> {
    fn outputs() -> Vec<MessageInfo> {
        Vec::new()
    }
    fn into_reply(self) -> Result<Option<Outgoing>, Error> {
        Ok(self)
    }
}

macro_rules! unit_message {
    ($(#[$doc:meta])* $name:ident, $action:literal, $description:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub struct $name;

        impl Message for $name {
            const ACTION: &'static str = $action;
            fn info() -> MessageInfo {
                MessageInfo::new::<Self>($action, stringify!($name), Some($description))
            }
            fn payload_value(&self) -> Result<Value, serde_json::Error> {
                Ok(Value::Null)
            }
            fn from_payload(_: Option<Value>) -> Result<Self, serde_json::Error> {
                Ok(Self)
            }
        }
    };
}

unit_message!(
    /// Asks the server for a [`PongMessage`].
    PingMessage,
    "ping",
    "Simple ping message to check WebSocket connection status."
);
unit_message!(
    /// Answers a [`PingMessage`].
    PongMessage,
    "pong",
    "Simple pong message response to ping requests."
);
unit_message!(
    /// Sent after a frame was fully processed, when `send_completion` is on.
    CompleteMessage,
    "complete",
    "Confirmation message indicating processing is complete."
);
unit_message!(
    /// Follows a forwarded group message, when `send_completion` is on.
    GroupCompleteMessage,
    "group_complete",
    "Confirmation message indicating group message processing is complete."
);
unit_message!(
    /// Follows a processed channel event, when `send_completion` is on.
    EventCompleteMessage,
    "event_complete",
    "Confirmation message indicating event processing is complete."
);
unit_message!(
    /// Asks to subscribe to the topic named by the frame.
    SubscribeMessage,
    "subscribe",
    "Ask to subscribe to the topic named by the frame."
);
unit_message!(
    /// Confirms a subscription.
    SubscribedMessage,
    "subscribed",
    "Confirm a subscription."
);
unit_message!(
    /// Asks to unsubscribe from the topic named by the frame.
    UnsubscribeMessage,
    "unsubscribe",
    "Ask to unsubscribe from the topic named by the frame."
);
unit_message!(
    /// Confirms an unsubscription.
    UnsubscribedMessage,
    "unsubscribed",
    "Confirm an unsubscription."
);

/// Communicates issues to the client: a [`ProblemDetails`], or with
/// [`ErrorFormat::Pydantic`](crate::ErrorFormat::Pydantic) the earlier payloads.
#[derive(Debug, Clone, PartialEq)]
pub struct ErrorMessage {
    pub payload: Value,
}

impl ErrorMessage {
    /// Reads the payload as a problem; `None` when it has another shape.
    pub fn problem(&self) -> Option<ProblemDetails> {
        ProblemDetails::parse(&self.payload)
    }
}

impl Message for ErrorMessage {
    const ACTION: &'static str = "error";
    fn info() -> MessageInfo {
        MessageInfo::new::<Self>(
            "error",
            "ErrorMessage",
            Some("Error message for communicating issues to the client."),
        )
        .with_payload::<Value>(false, true)
    }
    fn payload_value(&self) -> Result<Value, serde_json::Error> {
        Ok(self.payload.clone())
    }
    fn from_payload(payload: Option<Value>) -> Result<Self, serde_json::Error> {
        Ok(Self {
            payload: payload.unwrap_or(Value::Null),
        })
    }
}

/// The result of authenticating a connection.
#[derive(Debug, Clone, PartialEq, Serialize, serde::Deserialize, JsonSchema)]
pub struct AuthenticationPayload {
    pub status_code: u16,
    pub status_text: String,
    #[serde(default)]
    pub data: Value,
}

/// Tells the client how authentication went.
#[derive(Debug, Clone, PartialEq)]
pub struct AuthenticationMessage {
    pub payload: AuthenticationPayload,
}

impl Message for AuthenticationMessage {
    const ACTION: &'static str = "authentication";
    fn info() -> MessageInfo {
        MessageInfo::new::<Self>(
            "authentication",
            "AuthenticationMessage",
            Some("Authentication result message sent to the client."),
        )
        .with_payload::<AuthenticationPayload>(true, false)
    }
    fn payload_value(&self) -> Result<Value, serde_json::Error> {
        serde_json::to_value(&self.payload)
    }
    fn from_payload(payload: Option<Value>) -> Result<Self, serde_json::Error> {
        Ok(Self {
            payload: decode_payload(payload)?,
        })
    }
}

/// Decodes a required payload; used by the derive.
#[doc(hidden)]
pub fn decode_payload<T: DeserializeOwned>(payload: Option<Value>) -> Result<T, serde_json::Error> {
    match payload {
        Some(value) => serde_json::from_value(value),
        None => Err(serde::de::Error::missing_field("payload")),
    }
}
