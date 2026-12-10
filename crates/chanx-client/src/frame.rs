use chanx::{Message, Outgoing};
use chanx_protocol::{
    FIELD_ACTION, FIELD_PAYLOAD, FIELD_REF, FIELD_SEQ, FIELD_TOPIC, FIELD_VERSION, VERSION,
};
use serde::Serialize;
use serde_json::Value;

use crate::error::DecodeError;

/// A received frame: the message and its envelope.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    action: String,
    payload: Option<Value>,
    version: Option<i64>,
    topic: Option<String>,
    reference: Option<String>,
    seq: Option<i64>,
}

impl Frame {
    /// Reads a text frame; `None` when it is not a JSON object.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let Value::Object(mut map) = serde_json::from_str(text).ok()? else {
            return None;
        };
        let string = |v: Option<Value>| match v {
            Some(Value::String(s)) => Some(s),
            _ => None,
        };
        Some(Self {
            action: string(map.remove(FIELD_ACTION)).unwrap_or_default(),
            version: map.get(FIELD_VERSION).and_then(Value::as_i64),
            seq: map.get(FIELD_SEQ).and_then(Value::as_i64),
            topic: string(map.remove(FIELD_TOPIC)),
            reference: string(map.remove(FIELD_REF)),
            payload: map.remove(FIELD_PAYLOAD),
        })
    }

    pub fn action(&self) -> &str {
        &self.action
    }

    /// The payload, null when the frame has none.
    pub fn payload(&self) -> &Value {
        self.payload.as_ref().unwrap_or(&Value::Null)
    }

    /// The `ref` of the request this frame answers.
    pub fn reference(&self) -> Option<&str> {
        self.reference.as_deref()
    }

    /// The topic the frame belongs to.
    pub fn topic(&self) -> Option<&str> {
        self.topic.as_deref()
    }

    /// The publisher's sequence number, only on topic frames.
    pub fn seq(&self) -> Option<i64> {
        self.seq
    }

    /// The envelope version, present with a `ref` or a topic.
    pub fn version(&self) -> Option<i64> {
        self.version
    }

    /// Reports whether the frame carries the message `M`.
    pub fn is<M: Message>(&self) -> bool {
        self.action == M::ACTION
    }

    /// Decodes the frame as a message, or as any other [`Decode`] type such
    /// as an enum of the messages a channel sends.
    pub fn decode<T: Decode>(&self) -> Result<T, DecodeError> {
        T::decode(self.clone())
    }

    /// [`Frame::decode`] without cloning the payload.
    pub fn into_decoded<T: Decode>(self) -> Result<T, DecodeError> {
        T::decode(self)
    }

    /// Decodes the payload alone, whatever the action.
    pub fn into_message<M: Message>(self) -> Result<M, DecodeError> {
        M::from_payload(self.payload).map_err(|source| DecodeError::Payload {
            action: self.action,
            source,
        })
    }
}

/// What a frame can be read as: every [`Message`], [`Frame`] itself, and enums
/// that pick a message by action.
pub trait Decode: Sized {
    fn decode(frame: Frame) -> Result<Self, DecodeError>;
}

impl Decode for Frame {
    fn decode(frame: Frame) -> Result<Self, DecodeError> {
        Ok(frame)
    }
}

impl<M: Message> Decode for M {
    fn decode(frame: Frame) -> Result<Self, DecodeError> {
        if frame.action != M::ACTION {
            return Err(DecodeError::Unexpected {
                expected: format!("{:?}", M::ACTION),
                frame: Box::new(frame),
            });
        }
        frame.into_message()
    }
}

/// The server's key order: action, payload, version, topic, ref.
#[derive(Serialize)]
struct Wire<'a> {
    action: &'a str,
    payload: &'a Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    topic: Option<&'a str>,
    #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
    reference: Option<&'a str>,
}

pub(crate) fn encode(message: &Outgoing, topic: Option<&str>, reference: Option<&str>) -> String {
    let wire = Wire {
        action: &message.action,
        payload: &message.payload,
        version: (topic.is_some() || reference.is_some()).then_some(VERSION),
        topic,
        reference,
    };
    serde_json::to_string(&wire).expect("a JSON value always serializes")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn encodes_in_wire_order() {
        let message = Outgoing::new("chat", json!({"message": "hi"}));
        assert_eq!(
            encode(&message, None, None),
            r#"{"action":"chat","payload":{"message":"hi"}}"#
        );
        assert_eq!(
            encode(&Outgoing::new("ping", Value::Null), Some("room:a"), Some("7")),
            r#"{"action":"ping","payload":null,"version":1,"topic":"room:a","ref":"7"}"#
        );
    }

    #[test]
    fn parses_the_envelope() {
        let frame = Frame::parse(r#"{"action":"x","payload":[1],"version":1,"topic":"t","ref":"r","seq":7}"#)
            .unwrap();
        assert_eq!(
            (
                frame.action(),
                frame.payload(),
                frame.version(),
                frame.topic(),
                frame.reference(),
                frame.seq()
            ),
            ("x", &json!([1]), Some(1), Some("t"), Some("r"), Some(7))
        );
        let bare = Frame::parse(r#"{"action":"x"}"#).unwrap();
        assert_eq!(
            (bare.payload(), bare.reference(), bare.seq()),
            (&Value::Null, None, None)
        );
        assert!(Frame::parse("[1]").is_none() && Frame::parse("nope").is_none());
    }
}
