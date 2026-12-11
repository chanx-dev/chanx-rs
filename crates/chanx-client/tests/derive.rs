//! Messages derived through this crate alone, as a client-only crate would.

use chanx_client::{IntoOutgoing, Message};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
struct MovePayload {
    x: i32,
}

#[derive(chanx_client::Message)]
#[message(action = "move", crate = "chanx_client")]
struct MoveMessage {
    payload: MovePayload,
}

#[test]
fn derive_through_the_client_crate() {
    assert_eq!(MoveMessage::ACTION, "move");
    let out = MoveMessage {
        payload: MovePayload { x: 3 },
    }
    .into_outgoing()
    .unwrap();
    assert_eq!(out.payload, serde_json::json!({"x": 3}));
    assert_eq!(MoveMessage::info().name, "MoveMessage");
}
