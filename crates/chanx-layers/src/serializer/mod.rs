//! Turns layer messages into bytes: a format (JSON, or msgpack with the
//! `msgpack` feature), optional Fernet encryption keyed as channels_redis keys
//! it, and an optional random prefix.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::{LayerError, Message, Result};

mod fernet;
#[cfg(feature = "msgpack")]
mod msgpack;

pub use fernet::INVALID_TOKEN;
#[cfg(feature = "msgpack")]
pub use msgpack::MsgPackFormat;

/// Converts layer messages to bytes and back.
pub trait Serializer: Send + Sync + 'static {
    fn serialize(&self, message: &Message) -> Result<Vec<u8>>;
    fn deserialize(&self, data: &[u8]) -> Result<Message>;
}

/// The encoding under encryption.
pub trait Format: Send + Sync + 'static {
    fn marshal(&self, message: &Message) -> Result<Vec<u8>>;
    fn unmarshal(&self, data: &[u8]) -> Result<Value>;
}

/// UTF-8 JSON, ints and floats kept apart.
#[derive(Clone, Copy, Debug, Default)]
pub struct JsonFormat;

impl Format for JsonFormat {
    fn marshal(&self, message: &Message) -> Result<Vec<u8>> {
        serde_json::to_vec(message).map_err(error)
    }

    fn unmarshal(&self, data: &[u8]) -> Result<Value> {
        serde_json::from_slice(data).map_err(error)
    }
}

/// Configures a [`MessageSerializer`].
#[derive(Clone)]
#[non_exhaustive]
pub struct SerializerOptions {
    /// Default JSON.
    pub format: Arc<dyn Format>,
    /// Enables Fernet: the first key encrypts, any key decrypts, so keys can be
    /// rotated by prepending a new one.
    pub symmetric_encryption_keys: Vec<String>,
    /// Prepends random bytes, so identical messages stay distinct members of a
    /// sorted set (the queue layer uses 12).
    pub random_prefix_length: usize,
    /// Rejects encrypted messages older than `expiry` + 10s. Zero means no
    /// limit (the pub/sub layer).
    pub expiry: Duration,
}

impl Default for SerializerOptions {
    fn default() -> Self {
        Self {
            format: Arc::new(JsonFormat),
            symmetric_encryption_keys: Vec::new(),
            random_prefix_length: 0,
            expiry: Duration::ZERO,
        }
    }
}

impl SerializerOptions {
    /// Sets [`format`](Self::format).
    pub fn format(mut self, format: Arc<dyn Format>) -> Self {
        self.format = format;
        self
    }

    /// Sets [`symmetric_encryption_keys`](Self::symmetric_encryption_keys).
    pub fn symmetric_encryption_keys(
        mut self,
        symmetric_encryption_keys: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.symmetric_encryption_keys = symmetric_encryption_keys.into_iter().map(Into::into).collect();
        self
    }

    /// Sets [`random_prefix_length`](Self::random_prefix_length).
    pub fn random_prefix_length(mut self, random_prefix_length: usize) -> Self {
        self.random_prefix_length = random_prefix_length;
        self
    }

    /// Sets [`expiry`](Self::expiry).
    pub fn expiry(mut self, expiry: Duration) -> Self {
        self.expiry = expiry;
        self
    }
}

/// The serializer of the built-in layers.
pub struct MessageSerializer {
    format: Arc<dyn Format>,
    keys: Vec<fernet::Key>,
    prefix: usize,
    /// Zero means no age limit.
    ttl: Duration,
}

impl MessageSerializer {
    pub fn new(options: SerializerOptions) -> Self {
        Self {
            format: options.format,
            keys: options
                .symmetric_encryption_keys
                .iter()
                .map(|key| fernet::Key::derive(key))
                .collect(),
            prefix: options.random_prefix_length,
            ttl: if options.expiry.is_zero() {
                Duration::ZERO
            } else {
                options.expiry + Duration::from_secs(10)
            },
        }
    }
}

impl Default for MessageSerializer {
    fn default() -> Self {
        Self::new(SerializerOptions::default())
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

fn error(cause: impl std::fmt::Display) -> LayerError {
    LayerError::Backend(format!("serializer: {cause}"))
}

impl Serializer for MessageSerializer {
    fn serialize(&self, message: &Message) -> Result<Vec<u8>> {
        let mut data = self.format.marshal(message)?;
        if let Some(key) = self.keys.first() {
            data = fernet::encrypt(key, &data, unix_now());
        }
        if self.prefix > 0 {
            let mut prefixed = vec![0u8; self.prefix];
            rand::fill(&mut prefixed[..]);
            prefixed.append(&mut data);
            data = prefixed;
        }
        Ok(data)
    }

    fn deserialize(&self, data: &[u8]) -> Result<Message> {
        let data = data
            .get(self.prefix..)
            .ok_or_else(|| error("message shorter than its random prefix"))?;
        let value = if self.keys.is_empty() {
            self.format.unmarshal(data)?
        } else {
            let plain = fernet::decrypt(&self.keys, data, self.ttl.as_secs(), unix_now())?;
            self.format.unmarshal(&plain)?
        };
        match value {
            Value::Object(message) => Ok(message),
            other => Err(error(format!("message is {other}, not a map"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::vectors;

    fn object(value: Value) -> Message {
        value.as_object().cloned().expect("an object")
    }

    #[test]
    fn json_vectors() {
        let serializer = MessageSerializer::default();
        for case in vectors::load("json.json").as_array().unwrap() {
            let want = object(vectors::value(&case["value"]));
            let got = serializer
                .deserialize(case["json"].as_str().unwrap().as_bytes())
                .unwrap();
            assert_eq!(got, want, "decoding Python JSON");
            // What Rust writes decodes to the same values.
            let data = serializer.serialize(&want).unwrap();
            assert_eq!(
                serializer.deserialize(&data).unwrap(),
                want,
                "round trip of {}",
                String::from_utf8_lossy(&data)
            );
        }
    }

    #[test]
    fn floats_stay_floats() {
        let message = object(json!({"a": 2.0, "b": 1.5, "c": [3.0, 1e16, -1.5e20], "d": 4}));
        let data = JsonFormat.marshal(&message).unwrap();
        assert_eq!(
            String::from_utf8(data.clone()).unwrap(),
            r#"{"a":2.0,"b":1.5,"c":[3.0,1e+16,-1.5e+20],"d":4}"#, // as Python's json.dumps
        );
        let back = object(JsonFormat.unmarshal(&data).unwrap());
        assert_eq!(back, message);
        assert!(back["a"].is_f64() && back["c"][1].is_f64() && back["d"].is_i64());
        assert_ne!(json!(2.0), json!(2));
    }

    #[test]
    fn not_a_map() {
        let serializer = MessageSerializer::default();
        for data in ["[1]", "3", "nope", ""] {
            assert!(matches!(
                serializer.deserialize(data.as_bytes()),
                Err(LayerError::Backend(_))
            ));
        }
    }

    #[test]
    fn fernet_layer_vectors() {
        let file = vectors::load("fernet.json");
        for group in ["layer", "rotated"] {
            for case in file[group].as_array().unwrap() {
                let serializer = MessageSerializer::new(SerializerOptions {
                    symmetric_encryption_keys: vectors::strings(&case["keys"]),
                    ..Default::default()
                });
                let got = serializer
                    .deserialize(case["token"].as_str().unwrap().as_bytes())
                    .unwrap();
                assert_eq!(got, object(vectors::value(&case["value"])), "{group}");
            }
        }
    }

    #[test]
    fn fernet_rejects() {
        let keyed = |key: &str| {
            MessageSerializer::new(SerializerOptions {
                symmetric_encryption_keys: vec![key.to_string()],
                ..Default::default()
            })
        };
        let serializer = keyed("a");
        let message = object(json!({"type": "x"}));
        let data = serializer.serialize(&message).unwrap();
        assert_eq!(serializer.deserialize(&data).unwrap(), message);
        assert!(matches!(
            keyed("b").deserialize(&data),
            Err(LayerError::Backend(reason)) if reason == INVALID_TOKEN
        ));
        let mut tampered = data.clone();
        let middle = tampered.len() / 2;
        tampered[middle] ^= 1;
        assert!(serializer.deserialize(&tampered).is_err());
    }

    #[test]
    fn random_prefix() {
        let serializer = MessageSerializer::new(SerializerOptions {
            random_prefix_length: 12,
            symmetric_encryption_keys: vec!["k".to_string()],
            ..Default::default()
        });
        let message = object(json!({"type": "same"}));
        let a = serializer.serialize(&message).unwrap();
        let b = serializer.serialize(&message).unwrap();
        assert_ne!(a[..12], b[..12], "prefixes collide");
        assert_eq!(serializer.deserialize(&a).unwrap(), message);
        assert!(serializer.deserialize(&a[..5]).is_err());
    }
}
