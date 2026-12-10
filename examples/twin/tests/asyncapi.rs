//! The document must be the one Python chanx generates for
//! chanx-interop/twin/app.py, recorded in testdata/asyncapi/twin_python.json
//! (chanx 2.15.1, title "Twin", the default server).

use chanx::Engine;
use chanx::asyncapi::{AsyncApi, Info};
use serde_json::Value;

const PYTHON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../testdata/asyncapi/twin_python.json"
));

/// `WRITE_ASYNCAPI=path` (.json or .yaml) also writes the document, to run a client generator on it.
fn rust_document() -> Value {
    let engine = Engine::new();
    chanx_example_twin::mount(&engine).unwrap();
    let docs = AsyncApi::new(&engine, Info::new("Twin", "1.0.0"));
    if let Ok(path) = std::env::var("WRITE_ASYNCAPI") {
        let text = if path.ends_with(".yaml") {
            docs.yaml()
        } else {
            docs.json() + "\n"
        };
        std::fs::write(path, text).unwrap();
    }
    docs.document()
}

/// Removes a member that must be there, so a normalisation cannot outlive its reason.
fn remove(document: &mut Value, pointer: &str, key: &str) {
    let parent = document.pointer_mut(pointer).and_then(Value::as_object_mut);
    let removed = parent.and_then(|map| map.shift_remove(key));
    assert!(removed.is_some(), "{pointer}/{key} is not in the document");
}

/// The Python twin sends two messages it does not declare; the Rust twin has
/// to declare them, since a strict `TestClient` fails on an undeclared action.
/// They are taken out of the Rust document before comparing:
///
/// 1. `handle_chat` broadcasts `ChatNotification` (`replies(ChatNotification)`):
///    the operation's reply, the message, its two schemas, and the
///    correlationId the reply gives `chat_message`.
/// 2. `RoomTopic` sends `RosterMessage` on subscribe (`emits(RosterMessage)`):
///    the `*_emits` operation of both topic channels, the message and its
///    two schemas.
fn normalize_rust(document: &mut Value) {
    remove(document, "/operations/handle_chat", "reply");
    remove(document, "/channels/chat/messages", "chat_notification");
    remove(document, "/components/messages", "chat_notification");
    remove(document, "/components/messages/chat_message", "correlationId");
    remove(document, "/components/schemas", "ChatNotification");
    remove(document, "/components/schemas", "ChatNotificationPayload");

    for channel in ["topic_hub_room_topic", "room_topic"] {
        remove(document, "/operations", &format!("{channel}_emits"));
        remove(
            document,
            &format!("/channels/{channel}/messages"),
            "roster_message",
        );
    }
    remove(document, "/components/messages", "roster_message");
    remove(document, "/components/schemas", "RosterMessage");
    remove(document, "/components/schemas", "RosterPayload");
}

/// 3. Python describes a channel by its consumer's docstring and writes
///    `str(None)`, "None", when there is none; Rust leaves the description out.
fn normalize_python(document: &mut Value) {
    for (name, channel) in document["channels"].as_object_mut().unwrap() {
        let description = channel.as_object_mut().unwrap().shift_remove("description");
        assert_eq!(description, Some(Value::from("None")), "{name}");
    }
}

/// Every difference, by JSON pointer. Members must also come in the same order.
fn diff(path: &str, got: &Value, want: &Value, out: &mut Vec<String>) {
    match (got, want) {
        (Value::Object(g), Value::Object(w)) => {
            for (key, value) in w {
                match g.get(key) {
                    Some(other) => diff(&format!("{path}/{key}"), other, value, out),
                    None => out.push(format!("{path}/{key}: missing, want {value}")),
                }
            }
            for (key, value) in g {
                if !w.contains_key(key) {
                    out.push(format!("{path}/{key}: unexpected {value}"));
                }
            }
            let (got_keys, want_keys): (Vec<_>, Vec<_>) = (g.keys().collect(), w.keys().collect());
            if got_keys != want_keys
                && got_keys.len() == want_keys.len()
                && g.keys().all(|k| w.contains_key(k))
            {
                out.push(format!("{path}: keys in order {got_keys:?}, want {want_keys:?}"));
            }
        }
        (Value::Array(g), Value::Array(w)) if g.len() == w.len() => {
            for (i, (g, w)) in g.iter().zip(w).enumerate() {
                diff(&format!("{path}[{i}]"), g, w, out);
            }
        }
        _ if got != want => out.push(format!("{path}: got {got}, want {want}")),
        _ => {}
    }
}

#[test]
fn matches_python() {
    let mut rust = rust_document();
    let mut python: Value = serde_json::from_str(PYTHON).unwrap();
    normalize_rust(&mut rust);
    normalize_python(&mut python);
    let mut differences = Vec::new();
    diff("", &rust, &python, &mut differences);
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}
