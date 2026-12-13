use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{REASON_NOT_SUBSCRIBED, REASON_UNAUTHORIZED, REASON_UNKNOWN_TOPIC};

pub const ERROR_VALIDATION_FAILED: &str = "https://chanx.dev/errors/validation-failed";
pub const ERROR_INVALID_JSON: &str = "https://chanx.dev/errors/invalid-json";
pub const ERROR_HANDLER_FAILED: &str = "https://chanx.dev/errors/handler-failed";
pub const ERROR_INTERNAL: &str = "https://chanx.dev/errors/internal-error";
pub const ERROR_UNKNOWN_TOPIC: &str = "https://chanx.dev/errors/unknown-topic";
pub const ERROR_UNAUTHORIZED: &str = "https://chanx.dev/errors/unauthorized";
pub const ERROR_NOT_SUBSCRIBED: &str = "https://chanx.dev/errors/not-subscribed";

/// The fixed title of a problem type, "" for an unknown one.
pub fn error_title(problem_type: &str) -> &'static str {
    match problem_type {
        ERROR_VALIDATION_FAILED => "Message failed validation",
        ERROR_INVALID_JSON => "Frame is not valid JSON",
        ERROR_HANDLER_FAILED => "Message handler failed",
        ERROR_INTERNAL => "Message could not be processed",
        ERROR_UNKNOWN_TOPIC => "Unknown topic",
        ERROR_UNAUTHORIZED => "Subscription not allowed",
        ERROR_NOT_SUBSCRIBED => "Not subscribed to topic",
        _ => "",
    }
}

/// Maps a topic error reason to its problem type.
pub fn topic_error_type(reason: &str) -> &'static str {
    match reason {
        REASON_UNKNOWN_TOPIC => ERROR_UNKNOWN_TOPIC,
        REASON_UNAUTHORIZED => ERROR_UNAUTHORIZED,
        REASON_NOT_SUBSCRIBED => ERROR_NOT_SUBSCRIBED,
        _ => ERROR_INTERNAL,
    }
}

/// The standard error payload, an RFC 9457 problem details object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ProblemDetails {
    #[serde(rename = "type")]
    pub problem_type: String,
    pub title: String,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<ValidationFailure>,
}

/// One entry of [`ProblemDetails::errors`]: the JSON Schema keyword that failed,
/// a JSON Pointer to the failing value, and for "required" the missing member.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ValidationFailure {
    pub keyword: String,
    pub pointer: String,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub property: Option<Value>,
}

impl ValidationFailure {
    pub fn new(keyword: impl Into<String>, pointer: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            keyword: keyword.into(),
            pointer: pointer.into(),
            detail: detail.into(),
            property: None,
        }
    }

    /// Names the missing member of a "required" failure.
    pub fn property(mut self, property: impl Into<Value>) -> Self {
        self.property = Some(property.into());
        self
    }
}

impl ProblemDetails {
    /// Builds a problem of a known type.
    pub fn new(problem_type: &str, detail: impl Into<String>) -> Self {
        Self {
            problem_type: problem_type.to_string(),
            title: error_title(problem_type).to_string(),
            detail: detail.into(),
            status: None,
            instance: None,
            errors: Vec::new(),
        }
    }

    /// Builds the validation-failed problem for errors.
    pub fn validation(errors: Vec<ValidationFailure>) -> Self {
        let detail = if errors.len() == 1 {
            "1 validation error".to_string()
        } else {
            format!("{} validation errors", errors.len())
        };
        Self {
            errors,
            ..Self::new(ERROR_VALIDATION_FAILED, detail)
        }
    }

    /// Reads an error frame's payload; `None` when it is not a problem, such as
    /// a server using the Pydantic format.
    pub fn parse(payload: &Value) -> Option<Self> {
        let p: Self = serde_json::from_value(payload.clone()).ok()?;
        (!p.problem_type.is_empty() && !p.title.is_empty()).then_some(p)
    }
}

/// Encodes path segments (strings and indexes) as an RFC 6901 JSON Pointer.
pub fn json_pointer(path: &[Value]) -> String {
    let mut out = String::new();
    for seg in path {
        let s = match seg {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        out.push('/');
        out.push_str(&s.replace('~', "~0").replace('/', "~1"));
    }
    out
}

/// Follows loc through data, keeping only segments that exist there, as every
/// chanx implementation does: validators add labels to a location (a union
/// member, a discriminator tag) that name nothing in the frame. When the last
/// segment is absent from an object it is returned as the missing member.
pub fn instance_path(loc: &[Value], data: &Value) -> (Vec<Value>, Option<Value>) {
    let mut path = Vec::new();
    let mut node = data;
    for (i, seg) in loc.iter().enumerate() {
        match node {
            Value::Object(map) => {
                if let Some(next) = seg.as_str().and_then(|key| map.get(key)) {
                    node = next;
                    path.push(seg.clone());
                    continue;
                }
                if i == loc.len() - 1 {
                    return (path, Some(seg.clone()));
                }
            }
            Value::Array(items) => {
                if let Some(next) = seg.as_u64().and_then(|idx| items.get(idx as usize)) {
                    node = next;
                    path.push(seg.clone());
                }
            }
            _ => {}
        }
    }
    (path, None)
}
