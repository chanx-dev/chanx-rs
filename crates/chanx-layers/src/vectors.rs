//! Reads the golden vectors recorded from Python in testdata/layers.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::Value;

pub(crate) fn load(name: &str) -> Value {
    let path = format!(
        "{}/../../testdata/layers/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    let data = std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    serde_json::from_slice(&data).unwrap_or_else(|e| panic!("{path}: {e}"))
}

/// Turns the typed JSON the generator writes back into plain values: {"$i"} is
/// an integer, {"$f"} a float, {"$b"} bytes (a list of integers here).
pub(crate) fn value(typed: &Value) -> Value {
    match typed {
        Value::Object(map) => {
            if map.len() == 1 {
                if let Some(i) = map.get("$i").and_then(Value::as_str) {
                    return Value::from(i.parse::<i64>().expect("an i64"));
                }
                if let Some(f) = map.get("$f").and_then(Value::as_f64) {
                    return Value::from(f);
                }
                if let Some(b) = map.get("$b").and_then(Value::as_str) {
                    return Value::from(STANDARD.decode(b).expect("base64"));
                }
            }
            Value::Object(map.iter().map(|(k, v)| (k.clone(), value(v))).collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(value).collect()),
        other => other.clone(),
    }
}

pub(crate) fn strings(list: &Value) -> Vec<String> {
    list.as_array()
        .expect("a list")
        .iter()
        .map(|s| s.as_str().expect("a string").to_string())
        .collect()
}
