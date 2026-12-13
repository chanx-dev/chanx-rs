//! Validation of JSON values against the JSON Schema schemars derives from a
//! payload type, reported as Pydantic-shaped issues so every chanx
//! implementation answers a bad frame the same way.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

/// One validation problem in Pydantic's terms, as [`ErrorFormat::Pydantic`]
/// sends it: `{"type": "missing", "loc": ["payload", "message"], "msg": "Field required"}`.
/// The standard format derives each error's keyword and pointer from it.
///
/// [`ErrorFormat::Pydantic`]: crate::ErrorFormat::Pydantic
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Issue {
    #[serde(rename = "type")]
    pub kind: String,
    pub loc: Vec<Value>,
    pub msg: String,
}

impl Issue {
    pub fn new(kind: &str, loc: Vec<Value>, msg: impl Into<String>) -> Self {
        Self {
            kind: kind.to_string(),
            loc,
            msg: msg.into(),
        }
    }
}

/// A compiled payload schema.
#[derive(Debug, Clone)]
pub struct Validator {
    root: Arc<Value>,
}

impl Validator {
    /// Wraps a root schema whose references point into its own `$defs`.
    pub fn new(root: Value) -> Self {
        Self { root: Arc::new(root) }
    }

    pub fn schema(&self) -> &Value {
        &self.root
    }

    /// Validates instance, with issue locations starting at prefix. An integral
    /// float where the schema wants an integer (`2.0`) is rewritten in place,
    /// as serde would refuse it.
    pub fn validate(&self, instance: &mut Value, prefix: &[Value]) -> Vec<Issue> {
        let mut walk = Walk {
            root: &self.root,
            loc: prefix.to_vec(),
            issues: Vec::new(),
        };
        walk.check(&self.root, instance, None, false);
        let mut seen = Vec::new();
        walk.issues.retain(|issue| {
            let fresh = !seen.contains(issue);
            if fresh {
                seen.push(issue.clone());
            }
            fresh
        });
        walk.issues
    }
}

/// A numeric keyword: its name, issue type, wording and test.
type Bound = (&'static str, &'static str, &'static str, fn(f64, f64) -> bool);

struct Walk<'a> {
    root: &'a Value,
    loc: Vec<Value>,
    issues: Vec<Issue>,
}

impl Walk<'_> {
    fn issue(&mut self, kind: &str, msg: impl Into<String>) {
        self.issues.push(Issue::new(kind, self.loc.clone(), msg));
    }

    /// name is the type the schema was referenced as, and named tells a direct
    /// reference (a Rust enum) from an inline schema.
    fn check(&mut self, schema: &Value, inst: &mut Value, name: Option<&str>, named: bool) {
        let schema = match schema {
            Value::Bool(true) => return,
            Value::Bool(false) => return self.issue("value_error", "Value error, no value is allowed"),
            Value::Object(map) => map,
            _ => return,
        };
        if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
            // The root outlives the walk, so the target is borrowed, not cloned.
            let root = self.root;
            match resolve(root, reference) {
                Some((target, target_name)) => self.check(target, inst, Some(target_name), true),
                None => self.issue(
                    "value_error",
                    format!("Value error, unresolved schema reference {reference}"),
                ),
            }
        }
        let name = schema.get("title").and_then(Value::as_str).or(name);

        if let Some(wanted) = schema.get("type")
            && !self.check_type(wanted, schema, inst, name)
        {
            return;
        }
        if let Some(want) = schema.get("const")
            && !json_equal(want, inst)
        {
            self.issue("literal_error", format!("Input should be {}", py_repr(want)));
        }
        if let Some(Value::Array(options)) = schema.get("enum")
            && !options.iter().any(|o| json_equal(o, inst))
        {
            let kind = if named { "enum" } else { "literal_error" };
            self.issue(kind, format!("Input should be {}", or_list(options)));
        }
        for keyword in ["anyOf", "oneOf"] {
            if let Some(Value::Array(branches)) = schema.get(keyword) {
                self.check_any(branches, inst, name);
            }
        }
        if let Some(Value::Array(all)) = schema.get("allOf") {
            for sub in all {
                self.check(sub, inst, name, false);
            }
        }
        match inst {
            Value::String(s) => self.check_string(schema, s),
            Value::Number(n) => self.check_number(schema, n),
            Value::Array(items) => self.check_array(schema, items),
            Value::Object(map) => self.check_object(schema, map),
            _ => {}
        }
    }

    fn check_any(&mut self, branches: &[Value], inst: &mut Value, name: Option<&str>) {
        let mut failures: Vec<(bool, Vec<Issue>)> = Vec::new();
        for branch in branches {
            let mut trial = inst.clone();
            let mut walk = Walk {
                root: self.root,
                loc: self.loc.clone(),
                issues: Vec::new(),
            };
            walk.check(branch, &mut trial, name, false);
            if walk.issues.is_empty() {
                *inst = trial;
                return;
            }
            let is_null = branch.get("type").and_then(Value::as_str) == Some("null");
            failures.push((is_null, walk.issues));
        }
        // A nullable field: report against the non-null branches.
        let only_null = failures.iter().all(|(is_null, _)| *is_null);
        for (is_null, issues) in failures {
            if !is_null || only_null {
                self.issues.extend(issues);
            }
        }
    }

    /// Reports a type mismatch and returns false, so no other keyword runs.
    fn check_type(
        &mut self,
        wanted: &Value,
        schema: &Map<String, Value>,
        inst: &mut Value,
        name: Option<&str>,
    ) -> bool {
        let wanted: Vec<&str> = match wanted {
            Value::String(s) => vec![s.as_str()],
            Value::Array(list) => list.iter().filter_map(Value::as_str).collect(),
            _ => return true,
        };
        if wanted.iter().any(|w| type_matches(w, inst)) {
            if wanted.contains(&"integer")
                && !wanted.contains(&"number")
                && let Value::Number(n) = inst
                && n.is_f64()
                && let Some(i) = n.as_f64().and_then(integral)
            {
                *inst = Value::Number(i);
            }
            return true;
        }
        let want = wanted
            .iter()
            .find(|w| **w != "null")
            .or(wanted.first())
            .copied()
            .unwrap_or_default();
        let (kind, msg): (&str, String) = match want {
            "string" => ("string_type", "Input should be a valid string".into()),
            "integer" => match inst {
                Value::String(s) if s.trim().parse::<i64>().is_err() => (
                    "int_parsing",
                    "Input should be a valid integer, unable to parse string as an integer".into(),
                ),
                Value::Number(_) => (
                    "int_from_float",
                    "Input should be a valid integer, got a number with a fractional part".into(),
                ),
                _ => ("int_type", "Input should be a valid integer".into()),
            },
            "number" => match inst {
                Value::String(s) if s.trim().parse::<f64>().is_err() => (
                    "float_parsing",
                    "Input should be a valid number, unable to parse string as a number".into(),
                ),
                _ => ("float_type", "Input should be a valid number".into()),
            },
            "boolean" => {
                let unparsable = match inst {
                    Value::String(s) => !py_bool_string(s),
                    Value::Number(n) => !matches!(n.as_i64(), Some(0 | 1)),
                    _ => false,
                };
                if unparsable {
                    (
                        "bool_parsing",
                        "Input should be a valid boolean, unable to interpret input".into(),
                    )
                } else {
                    ("bool_type", "Input should be a valid boolean".into())
                }
            }
            "array" => ("list_type", "Input should be a valid list".into()),
            "null" => ("none_required", "Input should be None".into()),
            "object" => match name {
                Some(name) if schema.contains_key("properties") => (
                    "model_type",
                    format!("Input should be a valid dictionary or instance of {name}"),
                ),
                _ => ("dict_type", "Input should be a valid dictionary".into()),
            },
            _ => ("value_error", "Value error, invalid type".into()),
        };
        self.issue(kind, msg);
        false
    }

    fn check_string(&mut self, schema: &Map<String, Value>, s: &str) {
        let length = s.chars().count() as u64;
        if let Some(min) = schema.get("minLength").and_then(Value::as_u64)
            && length < min
        {
            self.issue(
                "string_too_short",
                format!("String should have at least {}", plural(min, "character")),
            );
        }
        if let Some(max) = schema.get("maxLength").and_then(Value::as_u64)
            && length > max
        {
            self.issue(
                "string_too_long",
                format!("String should have at most {}", plural(max, "character")),
            );
        }
        if let Some(pattern) = schema.get("pattern").and_then(Value::as_str)
            && let Some(re) = compiled(pattern)
            && !re.is_match(s)
        {
            self.issue(
                "string_pattern_mismatch",
                format!("String should match pattern '{pattern}'"),
            );
        }
    }

    fn check_number(&mut self, schema: &Map<String, Value>, n: &Number) {
        let Some(value) = n.as_f64() else { return };
        let bounds: [Bound; 4] = [
            (
                "minimum",
                "greater_than_equal",
                "greater than or equal to",
                |v, b| v >= b,
            ),
            ("exclusiveMinimum", "greater_than", "greater than", |v, b| v > b),
            ("maximum", "less_than_equal", "less than or equal to", |v, b| {
                v <= b
            }),
            ("exclusiveMaximum", "less_than", "less than", |v, b| v < b),
        ];
        for (keyword, kind, words, holds) in bounds {
            if let Some(bound) = schema.get(keyword).filter(|b| b.is_number())
                && !holds(value, bound.as_f64().unwrap_or_default())
            {
                self.issue(kind, format!("Input should be {words} {}", number_text(bound)));
            }
        }
        if let Some(step) = schema.get("multipleOf").filter(|b| b.is_number()) {
            let divisor = step.as_f64().unwrap_or_default();
            if divisor != 0.0 && (value / divisor).fract().abs() > f64::EPSILON {
                self.issue(
                    "multiple_of",
                    format!("Input should be a multiple of {}", number_text(step)),
                );
            }
        }
    }

    fn check_array(&mut self, schema: &Map<String, Value>, items: &mut [Value]) {
        let count = items.len() as u64;
        if let Some(min) = schema.get("minItems").and_then(Value::as_u64)
            && count < min
        {
            self.issue(
                "too_short",
                format!(
                    "List should have at least {} after validation, not {count}",
                    plural(min, "item")
                ),
            );
        }
        if let Some(max) = schema.get("maxItems").and_then(Value::as_u64)
            && count > max
        {
            self.issue(
                "too_long",
                format!(
                    "List should have at most {} after validation, not {count}",
                    plural(max, "item")
                ),
            );
        }
        let prefix: &[Value] = schema
            .get("prefixItems")
            .and_then(Value::as_array)
            .map_or(&[], Vec::as_slice);
        let rest = schema.get("items");
        for (i, item) in items.iter_mut().enumerate() {
            let Some(sub) = prefix.get(i).or(rest) else {
                continue;
            };
            self.loc.push(i.into());
            self.check(sub, item, None, false);
            self.loc.pop();
        }
    }

    fn check_object(&mut self, schema: &Map<String, Value>, map: &mut Map<String, Value>) {
        let required: Vec<&str> = schema
            .get("required")
            .and_then(Value::as_array)
            .map(|list| list.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let empty = Map::new();
        let properties = schema
            .get("properties")
            .and_then(Value::as_object)
            .unwrap_or(&empty);
        // Declaration order, as Pydantic reports issues.
        for (key, sub) in properties {
            self.loc.push(key.as_str().into());
            match map.get_mut(key) {
                Some(value) => self.check(sub, value, None, false),
                None if required.contains(&key.as_str()) => self.issue("missing", "Field required"),
                None => {}
            }
            self.loc.pop();
        }
        for key in required {
            if !properties.contains_key(key) && !map.contains_key(key) {
                self.loc.push(key.into());
                self.issue("missing", "Field required");
                self.loc.pop();
            }
        }
        match schema.get("additionalProperties") {
            Some(Value::Bool(false)) => {
                let extra: Vec<String> = map
                    .keys()
                    .filter(|k| !properties.contains_key(*k))
                    .cloned()
                    .collect();
                for key in extra {
                    self.loc.push(key.into());
                    self.issue("extra_forbidden", "Extra inputs are not permitted");
                    self.loc.pop();
                }
            }
            Some(sub @ Value::Object(_)) => {
                for (key, value) in map.iter_mut() {
                    if properties.contains_key(key) {
                        continue;
                    }
                    self.loc.push(key.as_str().into());
                    self.check(sub, value, None, false);
                    self.loc.pop();
                }
            }
            _ => {}
        }
    }
}

/// The schema a `#/...` reference points at, and the name it is referenced by.
fn resolve<'a>(root: &'a Value, reference: &'a str) -> Option<(&'a Value, &'a str)> {
    let pointer = reference.strip_prefix('#')?;
    let name = pointer.rsplit('/').next().unwrap_or_default();
    root.pointer(pointer).map(|schema| (schema, name))
}

fn type_matches(wanted: &str, inst: &Value) -> bool {
    match (wanted, inst) {
        ("null", Value::Null)
        | ("boolean", Value::Bool(_))
        | ("string", Value::String(_))
        | ("array", Value::Array(_))
        | ("object", Value::Object(_))
        | ("number", Value::Number(_)) => true,
        ("integer", Value::Number(n)) => !n.is_f64() || n.as_f64().and_then(integral).is_some(),
        _ => false,
    }
}

/// The integer a float stands for, when it is one that f64 holds exactly.
fn integral(f: f64) -> Option<Number> {
    (f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0).then(|| Number::from(f as i64))
}

/// Equality as JSON Schema defines it: 1 equals 1.0.
fn json_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x == y || x.as_f64() == y.as_f64(),
        _ => a == b,
    }
}

fn compiled(pattern: &str) -> Option<Arc<regex_lite::Regex>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Option<Arc<regex_lite::Regex>>>>> = OnceLock::new();
    let mut cache = CACHE.get_or_init(Default::default).lock().ok()?;
    cache
        .entry(pattern.to_string())
        .or_insert_with(|| regex_lite::Regex::new(pattern).ok().map(Arc::new))
        .clone()
}

fn py_bool_string(s: &str) -> bool {
    matches!(
        s.to_lowercase().as_str(),
        "0" | "off" | "f" | "false" | "n" | "no" | "1" | "on" | "t" | "true" | "y" | "yes"
    )
}

fn plural(n: u64, word: &str) -> String {
    if n == 1 {
        format!("1 {word}")
    } else {
        format!("{n} {word}s")
    }
}

fn number_text(n: &Value) -> String {
    match n.as_f64() {
        Some(f) if n.is_f64() && f.fract() == 0.0 && f.abs() < 1e16 => format!("{}", f as i64),
        _ => n.to_string(),
    }
}

/// Renders values as `'a', 'b' or 'c'`.
fn or_list(values: &[Value]) -> String {
    let parts: Vec<String> = values.iter().map(py_repr).collect();
    match parts.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} or {last}", rest.join(", ")),
        _ => parts.concat(),
    }
}

/// Renders a JSON value as Python's repr would show it.
pub fn py_repr(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::String(s) => py_str(s),
        Value::Number(n) => n.to_string(),
        Value::Array(items) => format!("[{}]", items.iter().map(py_repr).collect::<Vec<_>>().join(", ")),
        Value::Object(map) => format!(
            "{{{}}}",
            map.iter()
                .map(|(k, v)| format!("{}: {}", py_str(k), py_repr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn py_str(s: &str) -> String {
    if s.contains('\'') && !s.contains('"') {
        format!("\"{s}\"")
    } else {
        format!("'{}'", s.replace('\'', "\\'"))
    }
}

#[cfg(test)]
mod tests {
    use schemars::JsonSchema;
    use serde_json::json;

    use super::*;

    #[derive(JsonSchema)]
    #[allow(dead_code)]
    enum Mood {
        Happy,
        Sad,
    }

    #[derive(JsonSchema)]
    #[allow(dead_code)]
    struct Inner {
        id: u32,
    }

    #[derive(JsonSchema)]
    #[allow(dead_code)]
    struct Sample {
        body: String,
        #[serde(default)]
        likes: i64,
        ratio: Option<f64>,
        mood: Option<Mood>,
        tags: Vec<String>,
        inner: Inner,
        #[schemars(length(min = 2, max = 4))]
        code: Option<String>,
    }

    fn validator() -> Validator {
        let generator = schemars::generate::SchemaSettings::draft2020_12().into_generator();
        Validator::new(generator.into_root_schema_for::<Sample>().to_value())
    }

    fn issues(mut value: Value) -> Vec<(String, String, String)> {
        validator()
            .validate(&mut value, &["payload".into()])
            .into_iter()
            .map(|i| (i.kind, chanx_protocol::json_pointer(&i.loc), i.msg))
            .collect()
    }

    #[test]
    fn valid_values_pass_and_integral_floats_become_ints() {
        let mut value = json!({"body": "x", "likes": 2.0, "tags": [], "inner": {"id": 1}, "ratio": null});
        assert!(validator().validate(&mut value, &[]).is_empty());
        assert_eq!(value["likes"], json!(2));
        assert!(value["likes"].is_i64());
    }

    #[test]
    fn issues_follow_pydantic() {
        let got = issues(
            json!({"likes": "3", "ratio": "x", "mood": "Angry", "tags": [1], "inner": 5, "code": "a"}),
        );
        let want = [
            ("missing", "/payload/body", "Field required"),
            ("int_type", "/payload/likes", "Input should be a valid integer"),
            (
                "float_parsing",
                "/payload/ratio",
                "Input should be a valid number, unable to parse string as a number",
            ),
            ("enum", "/payload/mood", "Input should be 'Happy' or 'Sad'"),
            ("string_type", "/payload/tags/0", "Input should be a valid string"),
            (
                "model_type",
                "/payload/inner",
                "Input should be a valid dictionary or instance of Inner",
            ),
            (
                "string_too_short",
                "/payload/code",
                "String should have at least 2 characters",
            ),
        ];
        let want: Vec<_> = want
            .iter()
            .map(|(a, b, c)| (a.to_string(), b.to_string(), c.to_string()))
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn root_type_and_bounds() {
        assert_eq!(
            issues(json!("str")),
            [(
                "model_type".to_string(),
                "/payload".to_string(),
                "Input should be a valid dictionary or instance of Sample".to_string()
            )]
        );
        let got = issues(json!({"body": "x", "likes": 1.5, "tags": [], "inner": {"id": -1}}));
        assert_eq!(got[0].0, "int_from_float");
        assert_eq!(
            got[1],
            (
                "greater_than_equal".to_string(),
                "/payload/inner/id".to_string(),
                "Input should be greater than or equal to 0".to_string()
            )
        );
    }

    #[test]
    fn python_reprs() {
        assert_eq!(py_repr(&json!("a")), "'a'");
        assert_eq!(py_repr(&json!("it's")), "\"it's\"");
        assert_eq!(py_repr(&json!([1, true, null, 2.5])), "[1, True, None, 2.5]");
        assert_eq!(py_repr(&json!({"a": "b"})), "{'a': 'b'}");
    }
}
