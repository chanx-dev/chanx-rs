//! Error payloads in both formats, kept identical to Python's chanx/core/errors.py.

use chanx_protocol::{
    DISCRIMINATOR_FIELD, ERROR_INVALID_JSON, ProblemDetails, ValidationFailure, camelize, instance_path,
    json_pointer, topic_error_type,
};
use serde_json::{Value, json};

use crate::schema::Issue;

/// The shape of error payloads (`error_format` in Python).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorFormat {
    /// RFC 9457 problem details, the cross-language format.
    #[default]
    Standard,
    /// The earlier payloads: Pydantic's error list, `{detail}` or `{reason, detail}`.
    Pydantic,
}

/// Maps a Pydantic error type to the JSON Schema keyword that fails.
fn keyword_for(issue_type: &str) -> &'static str {
    match issue_type {
        "missing" | "union_tag_not_found" => "required",
        "union_tag_invalid" | "literal_error" | "enum" => "enum",
        "string_too_short" => "minLength",
        "string_too_long" => "maxLength",
        "string_pattern_mismatch" => "pattern",
        "greater_than_equal" => "minimum",
        "greater_than" => "exclusiveMinimum",
        "less_than_equal" => "maximum",
        "less_than" => "exclusiveMaximum",
        "multiple_of" => "multipleOf",
        "too_short" => "minItems",
        "too_long" => "maxItems",
        "extra_forbidden" => "additionalProperties",
        "uuid_parsing"
        | "uuid_version"
        | "url_parsing"
        | "url_scheme"
        | "url_syntax_violation"
        | "url_too_long"
        | "date_parsing"
        | "date_from_datetime_parsing"
        | "datetime_parsing"
        | "datetime_from_date_parsing"
        | "time_parsing"
        | "time_delta_parsing" => "format",
        "none_required" => "type",
        other
            if ["_type", "_parsing", "_from_float"]
                .iter()
                .any(|s| other.ends_with(s)) =>
        {
            "type"
        }
        _ => "custom",
    }
}

/// data is the frame as validated, which pointers are checked against.
pub(crate) fn validation_payload(format: ErrorFormat, issues: &[Issue], data: &Value, camel: bool) -> Value {
    if format == ErrorFormat::Pydantic {
        return json!(issues);
    }
    if let Some(first) = issues.first()
        && first.kind == "json_invalid"
    {
        return json!(ProblemDetails::new(ERROR_INVALID_JSON, first.msg.clone()));
    }
    let failures = issues
        .iter()
        .map(|i| validation_failure(i, data, camel))
        .collect();
    json!(ProblemDetails::validation(failures))
}

fn validation_failure(issue: &Issue, data: &Value, camel: bool) -> ValidationFailure {
    let (mut path, mut missing) = match issue.kind.as_str() {
        "union_tag_not_found" => (Vec::new(), Some(Value::from(DISCRIMINATOR_FIELD))),
        "union_tag_invalid" => (vec![Value::from(DISCRIMINATOR_FIELD)], None),
        kind => {
            let (path, absent) = instance_path(&issue.loc, data);
            (path, absent.filter(|_| kind == "missing"))
        }
    };
    if camel {
        for segment in path.iter_mut().chain(missing.iter_mut()) {
            if let Value::String(s) = segment {
                *s = camelize(s);
            }
        }
    }
    let failure = ValidationFailure::new(keyword_for(&issue.kind), json_pointer(&path), issue.msg.clone());
    match missing {
        Some(property) => failure.property(property),
        None => failure,
    }
}

pub(crate) fn detail_payload(format: ErrorFormat, problem_type: &str, detail: &str) -> Value {
    match format {
        ErrorFormat::Pydantic => json!({"detail": detail}),
        ErrorFormat::Standard => json!(ProblemDetails::new(problem_type, detail)),
    }
}

pub(crate) fn topic_error_payload(format: ErrorFormat, reason: &str, detail: &str) -> Value {
    match format {
        ErrorFormat::Pydantic => json!({"reason": reason, "detail": detail}),
        ErrorFormat::Standard => json!(ProblemDetails::new(topic_error_type(reason), detail)),
    }
}
