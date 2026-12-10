use serde_json::{Number, Value};

use super::{Format, error};
use crate::{Message, Result};

/// MessagePack as Python's `msgpack.packb(use_bin_type=True)` writes it:
/// compact ints, 64-bit floats, text as str. Binary values decode to a list
/// of integers, since JSON has no bytes.
#[derive(Clone, Copy, Debug, Default)]
pub struct MsgPackFormat;

impl Format for MsgPackFormat {
    fn marshal(&self, message: &Message) -> Result<Vec<u8>> {
        let mut data = Vec::new();
        rmpv::encode::write_value(&mut data, &encode_map(message)).map_err(error)?;
        Ok(data)
    }

    fn unmarshal(&self, mut data: &[u8]) -> Result<Value> {
        decode(rmpv::decode::read_value(&mut data).map_err(error)?)
    }
}

fn encode_map(map: &Message) -> rmpv::Value {
    rmpv::Value::Map(
        map.iter()
            .map(|(key, value)| (rmpv::Value::from(key.as_str()), encode(value)))
            .collect(),
    )
}

fn encode(value: &Value) -> rmpv::Value {
    match value {
        Value::Null => rmpv::Value::Nil,
        Value::Bool(b) => rmpv::Value::Boolean(*b),
        Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => rmpv::Value::from(i),
            (None, Some(u)) => rmpv::Value::from(u),
            (None, None) => rmpv::Value::F64(n.as_f64().unwrap_or_default()),
        },
        Value::String(s) => rmpv::Value::from(s.as_str()),
        Value::Array(items) => rmpv::Value::Array(items.iter().map(encode).collect()),
        Value::Object(map) => encode_map(map),
    }
}

fn float(f: f64) -> Value {
    // JSON has no NaN or infinity.
    Number::from_f64(f).map_or(Value::Null, Value::Number)
}

fn decode(value: rmpv::Value) -> Result<Value> {
    Ok(match value {
        rmpv::Value::Nil => Value::Null,
        rmpv::Value::Boolean(b) => Value::Bool(b),
        rmpv::Value::Integer(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => Value::from(i),
            (None, Some(u)) => Value::from(u),
            (None, None) => return Err(error("msgpack integer out of range")),
        },
        rmpv::Value::F32(f) => float(f64::from(f)),
        rmpv::Value::F64(f) => float(f),
        rmpv::Value::String(s) => Value::String(text(s)),
        rmpv::Value::Binary(bytes) => Value::Array(bytes.into_iter().map(Value::from).collect()),
        rmpv::Value::Array(items) => {
            Value::Array(items.into_iter().map(decode).collect::<Result<_>>()?)
        }
        rmpv::Value::Map(entries) => {
            let mut map = Message::with_capacity(entries.len());
            for (key, value) in entries {
                let key = match key {
                    rmpv::Value::String(s) => text(s),
                    other => other.to_string(),
                };
                map.insert(key, decode(value)?);
            }
            Value::Object(map)
        }
        rmpv::Value::Ext(kind, _) => {
            return Err(error(format!("unsupported msgpack extension type {kind}")));
        }
    })
}

fn text(s: rmpv::Utf8String) -> String {
    String::from_utf8_lossy(s.as_bytes()).into_owned()
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use serde_json::json;

    use super::*;
    use crate::serializer::{MessageSerializer, Serializer, SerializerOptions};
    use crate::vectors;
    use std::sync::Arc;

    fn object(value: Value) -> Message {
        value.as_object().cloned().expect("an object")
    }

    #[test]
    fn msgpack_vectors() {
        for case in vectors::load("msgpack.json").as_array().unwrap() {
            let data = STANDARD.decode(case["msgpack"].as_str().unwrap()).unwrap();
            let want = object(vectors::value(&case["value"]));
            assert_eq!(
                MsgPackFormat.unmarshal(&data).unwrap(),
                Value::Object(want.clone())
            );
            let written = MsgPackFormat.marshal(&want).unwrap();
            assert_eq!(
                MsgPackFormat.unmarshal(&written).unwrap(),
                Value::Object(want)
            );
            // Without bytes in the value, Rust writes what Python wrote.
            if !case["value"].to_string().contains("$b") {
                assert_eq!(written, data, "encoding differs from Python's");
            }
        }
    }

    #[test]
    fn encoding() {
        let message = object(json!({"i": 1, "n": -1, "f": 2.0, "s": "a", "l": [null, true]}));
        let data = MsgPackFormat.marshal(&message).unwrap();
        let want: &[u8] = &[
            0x85, 0xa1, b'i', 0x01, 0xa1, b'n', 0xff, 0xa1, b'f', 0xcb, 0x40, 0, 0, 0, 0, 0, 0, 0,
            0xa1, b's', 0xa1, b'a', 0xa1, b'l', 0x92, 0xc0, 0xc3,
        ];
        assert_eq!(data, want);
    }

    #[test]
    fn decoding_foreign_values() {
        // {1: bin(0x00 0xff), "f": float32(0.5), "u": 2^63}
        let data: &[u8] = &[
            0x83, 0x01, 0xc4, 0x02, 0x00, 0xff, 0xa1, b'f', 0xca, 0x3f, 0, 0, 0, 0xa1, b'u', 0xcf,
            0x80, 0, 0, 0, 0, 0, 0, 0,
        ];
        assert_eq!(
            MsgPackFormat.unmarshal(data).unwrap(),
            json!({"1": [0, 255], "f": 0.5, "u": 1u64 << 63})
        );
        assert!(MsgPackFormat.unmarshal(&[0x92, 0x01]).is_err());
        assert!(MsgPackFormat.unmarshal(&[]).is_err());
    }

    #[test]
    fn fernet_msgpack_vectors() {
        for case in vectors::load("fernet.json")["msgpack_layer"]
            .as_array()
            .unwrap()
        {
            let serializer = MessageSerializer::new(SerializerOptions {
                format: Arc::new(MsgPackFormat),
                symmetric_encryption_keys: vectors::strings(&case["keys"]),
                ..Default::default()
            });
            let token = STANDARD.decode(case["token"].as_str().unwrap()).unwrap();
            assert_eq!(
                serializer.deserialize(&token).unwrap(),
                object(vectors::value(&case["value"]))
            );
        }
    }
}
