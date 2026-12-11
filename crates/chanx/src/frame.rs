use chanx_protocol::{VERSION, camelize_keys};
use std::fmt::Write;

use serde_json::Value;

use crate::schema::Issue;

/// The envelope written on an outgoing frame. A topic of "" is still a topic,
/// as a client can send it.
#[derive(Debug, Clone, Default)]
pub(crate) struct Stamp {
    pub ref_id: Option<String>,
    pub topic: Option<String>,
    pub seq: Option<i64>,
    pub camel: bool,
}

/// Writes `{"action", "payload", "version", "topic", "ref", "seq"}` in that order.
pub(crate) fn encode_frame(action: &str, payload: Value, stamp: &Stamp) -> String {
    let payload = if stamp.camel {
        camelize_keys(payload)
    } else {
        payload
    };
    // Written by hand: one buffer, no intermediate map.
    let mut frame = String::with_capacity(96);
    let mut field = |name: &str, value: &dyn std::fmt::Display| {
        frame.push(if frame.is_empty() { '{' } else { ',' });
        let _ = write!(frame, "\"{name}\":{value}");
    };
    field("action", &json_str(action));
    field("payload", &payload);
    if stamp.ref_id.is_some() || stamp.topic.is_some() {
        field("version", &VERSION);
    }
    if let Some(topic) = &stamp.topic {
        field("topic", &json_str(topic));
    }
    if let Some(ref_id) = &stamp.ref_id {
        field("ref", &json_str(ref_id));
    }
    if let (Some(_), Some(seq)) = (&stamp.topic, stamp.seq) {
        field("seq", &seq);
    }
    frame.push('}');
    frame
}

/// A string as JSON, escaped.
fn json_str(text: &str) -> String {
    serde_json::to_string(text).unwrap_or_default()
}

/// Writes a layer-forwarded message (a group message) as it came.
pub(crate) fn encode_raw(message: Value, camel: bool) -> String {
    if camel {
        camelize_keys(message).to_string()
    } else {
        message.to_string()
    }
}

/// Validates an envelope integer as Pydantic's lax mode does: "12", "1_000",
/// "12.0" and true are accepted, 1.5 is not.
pub(crate) fn lax_int(raw: &Value, name: &str) -> Result<i64, Issue> {
    let issue = |kind: &str, msg: &str| Issue::new(kind, vec![name.into()], msg);
    match raw {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                return Ok(i);
            }
            match n.as_f64() {
                Some(f) if f.fract() == 0.0 => Ok(f as i64),
                _ => Err(issue(
                    "int_from_float",
                    "Input should be a valid integer, got a number with a fractional part",
                )),
            }
        }
        Value::String(s) => integer_string(s.trim()).ok_or_else(|| {
            issue(
                "int_parsing",
                "Input should be a valid integer, unable to parse string as an integer",
            )
        }),
        Value::Bool(b) => Ok(i64::from(*b)),
        _ => Err(issue("int_type", "Input should be a valid integer")),
    }
}

/// What Pydantic's lax int reads from a string: a sign, digits with single
/// underscores between them, and an optional zero fraction.
fn integer_string(s: &str) -> Option<i64> {
    let (whole, fraction) = s.split_once('.').map_or((s, None), |(w, f)| (w, Some(f)));
    if fraction.is_some_and(|f| f.is_empty() || !f.bytes().all(|b| b == b'0')) {
        return None;
    }
    let digits = whole.strip_prefix(['+', '-']).unwrap_or(whole);
    let groups_ok = !digits.is_empty()
        && digits
            .split('_')
            .all(|g| !g.is_empty() && g.bytes().all(|b| b.is_ascii_digit()));
    if !groups_ok {
        return None;
    }
    whole.replace('_', "").parse().ok()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn frames_are_stamped_in_order() {
        let plain = encode_frame("pong", Value::Null, &Stamp::default());
        assert_eq!(plain, r#"{"action":"pong","payload":null}"#);
        let stamp = Stamp {
            ref_id: Some("1".into()),
            topic: Some("room:x".into()),
            seq: Some(7),
            camel: true,
        };
        let full = encode_frame("posted", json!({"like_count": 2.0}), &stamp);
        assert_eq!(
            full,
            r#"{"action":"posted","payload":{"likeCount":2.0},"version":1,"topic":"room:x","ref":"1","seq":7}"#
        );
        let no_topic = Stamp {
            seq: Some(1),
            ref_id: Some("r".into()),
            ..Stamp::default()
        };
        assert_eq!(
            encode_frame("x", Value::Null, &no_topic),
            r#"{"action":"x","payload":null,"version":1,"ref":"r"}"#
        );
    }

    #[test]
    fn lax_ints() {
        for ok in [
            json!(12),
            json!("12"),
            json!(" 1_000 "),
            json!("12.0"),
            json!(true),
            json!(3.0),
            json!("-4"),
        ] {
            assert!(lax_int(&ok, "seq").is_ok(), "{ok}");
        }
        assert_eq!(lax_int(&json!("1_000"), "seq").unwrap(), 1000);
        assert_eq!(lax_int(&json!(1.5), "seq").unwrap_err().kind, "int_from_float");
        for bad in ["x", "1__0", "_1", "1.5", "1.", ""] {
            assert_eq!(
                lax_int(&json!(bad), "seq").unwrap_err().kind,
                "int_parsing",
                "{bad}"
            );
        }
        assert_eq!(lax_int(&json!([1]), "seq").unwrap_err().kind, "int_type");
    }
}
