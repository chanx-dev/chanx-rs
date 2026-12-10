//! The chanx wire protocol shared by every implementation: envelope fields,
//! framework actions, error reasons, layer event types, topic patterns, group
//! names and key casing.

mod errors;
mod groups;
mod humps;
mod pattern;

pub use errors::*;
pub use groups::{MAX_GROUP_NAME_LENGTH, safe_group_name};
pub use humps::{camelize, camelize_keys, decamelize, decamelize_keys, pascalize};
pub use pattern::{
    PathPattern, Pattern, PatternError, colon_path, path_params, validate_path,
};

/// The envelope version stamped on replies and topic frames.
pub const VERSION: i64 = 1;

pub const FIELD_VERSION: &str = "version";
pub const FIELD_TOPIC: &str = "topic";
pub const FIELD_REF: &str = "ref";
pub const FIELD_SEQ: &str = "seq";
pub const FIELD_ACTION: &str = "action";
pub const FIELD_PAYLOAD: &str = "payload";

/// The reserved keys that travel next to action and payload on the same flat
/// frame and are stripped before a message is validated.
pub const ENVELOPE_FIELDS: [&str; 4] = [FIELD_VERSION, FIELD_TOPIC, FIELD_REF, FIELD_SEQ];

/// Reports whether key is reserved for the envelope.
pub fn is_envelope_field(key: &str) -> bool {
    ENVELOPE_FIELDS.contains(&key)
}

pub const ACTION_PING: &str = "ping";
pub const ACTION_PONG: &str = "pong";
pub const ACTION_ERROR: &str = "error";
pub const ACTION_AUTHENTICATION: &str = "authentication";
pub const ACTION_COMPLETE: &str = "complete";
pub const ACTION_EVENT_COMPLETE: &str = "event_complete";
pub const ACTION_GROUP_COMPLETE: &str = "group_complete";
pub const ACTION_SUBSCRIBE: &str = "subscribe";
pub const ACTION_SUBSCRIBED: &str = "subscribed";
pub const ACTION_UNSUBSCRIBE: &str = "unsubscribe";
pub const ACTION_UNSUBSCRIBED: &str = "unsubscribed";

/// Reports the completion actions, which are never logged.
pub fn is_complete_action(action: &str) -> bool {
    matches!(
        action,
        ACTION_COMPLETE | ACTION_EVENT_COMPLETE | ACTION_GROUP_COMPLETE
    )
}

pub const REASON_UNKNOWN_TOPIC: &str = "unknown_topic";
pub const REASON_UNAUTHORIZED: &str = "unauthorized";
pub const REASON_NOT_SUBSCRIBED: &str = "not_subscribed";

/// The "type" of the messages chanx puts on a channel layer:
///
/// ```text
/// {"type": "handle_channel_event", "event_data": {...}}
/// {"type": "handle_group_message", "message": {...}, "exclude_current": bool, "from_channel": str}
/// {"type": "handle_topic_event", "topic": str, "seq": int | null, "event_data": {...}}
/// ```
pub const EVENT_CHANNEL: &str = "handle_channel_event";
pub const EVENT_GROUP: &str = "handle_group_message";
pub const EVENT_TOPIC: &str = "handle_topic_event";

/// The key that selects a message type.
pub const DISCRIMINATOR_FIELD: &str = FIELD_ACTION;

/// Close codes chanx uses.
pub mod close {
    pub const NORMAL: u16 = 1000;
    pub const GOING_AWAY: u16 = 1001;
    pub const POLICY_VIOLATION: u16 = 1008;
    pub const MESSAGE_TOO_BIG: u16 = 1009;
    pub const INTERNAL_ERROR: u16 = 1011;
    pub const TRY_AGAIN_LATER: u16 = 1013;
}
