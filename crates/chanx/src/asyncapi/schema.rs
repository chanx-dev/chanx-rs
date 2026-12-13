//! Component schemas in the shape Pydantic emits, which the client
//! generators read: titles on schemas and properties, `anyOf` with a null
//! branch for options, keywords in alphabetical order.

use std::collections::{BTreeMap, HashMap, HashSet};

use schemars::generate::SchemaSettings;
use serde_json::{Map, Value, json};

use crate::message::MessageInfo;

const SCHEMAS: &str = "#/components/schemas/";

/// The formats schemars gives Rust's number types; JSON Schema has none.
const NUMBER_FORMATS: [&str; 14] = [
    "int8", "int16", "int32", "int64", "int128", "int", "uint8", "uint16", "uint32", "uint64", "uint128",
    "uint", "float", "double",
];

/// Keywords that describe a value rather than constrain it: they stay beside
/// `anyOf` when a nullable type is split.
const ANNOTATIONS: [&str; 7] = [
    "title",
    "description",
    "default",
    "examples",
    "deprecated",
    "readOnly",
    "writeOnly",
];

const ONE: [&str; 10] = [
    "items",
    "additionalProperties",
    "not",
    "if",
    "then",
    "else",
    "contains",
    "propertyNames",
    "unevaluatedProperties",
    "unevaluatedItems",
];
const MANY: [&str; 4] = ["anyOf", "oneOf", "allOf", "prefixItems"];
const NAMED: [&str; 3] = ["patternProperties", "dependentSchemas", "$defs"];

/// The first of base, base2, base3... that is free, which it then takes.
pub(super) fn unique(taken: &mut HashSet<String>, base: &str) -> String {
    let mut name = base.to_string();
    let mut n = 2;
    while !taken.insert(name.clone()) {
        name = format!("{base}{n}");
        n += 1;
    }
    name
}

/// The schemas of the messages, by title, and of every type their payloads
/// reference. `taken` holds the names the payload types may not use.
pub(super) fn components(
    messages: &[(String, MessageInfo)],
    taken: &mut HashSet<String>,
) -> BTreeMap<String, Value> {
    let mut settings = SchemaSettings::draft2020_12();
    settings.definitions_path = "/components/schemas".into();
    let mut generator = settings.into_generator();
    let mut payloads: Vec<Option<Value>> = messages
        .iter()
        .map(|(_, info)| info.payload.as_ref().map(|p| p.schema(&mut generator).to_value()))
        .collect();
    let mut definitions = generator.take_definitions(true);

    let mut renames = HashMap::new();
    for name in definitions.keys() {
        if taken.contains(name) {
            renames.insert(
                format!("{SCHEMAS}{name}"),
                unique(taken, &format!("{name}Payload")),
            );
        }
    }
    if !renames.is_empty() {
        payloads
            .iter_mut()
            .flatten()
            .for_each(|p| rename_refs(p, &renames));
        definitions.values_mut().for_each(|d| rename_refs(d, &renames));
    }

    let mut out = BTreeMap::new();
    for (name, definition) in definitions {
        let name = renames.remove(&format!("{SCHEMAS}{name}")).unwrap_or(name);
        let mut schema = normalize(definition);
        let open = ["properties", "additionalProperties", "patternProperties"];
        if schema.get("type") == Some(&json!("object")) && !open.iter().any(|k| schema.contains_key(*k)) {
            schema.insert("properties".into(), json!({}));
        }
        schema.entry("title").or_insert_with(|| json!(name));
        schema.sort_keys();
        out.insert(name, Value::Object(schema));
    }
    for ((title, info), payload) in messages.iter().zip(payloads) {
        out.insert(title.clone(), message(title, info, payload));
    }
    out
}

/// A message's schema: the action as a constant, and the payload.
fn message(title: &str, info: &MessageInfo, payload: Option<Value>) -> Value {
    let action = json!({"const": info.action, "default": info.action, "title": "Action", "type": "string"});
    let mut required = false;
    let payload = match (&info.payload, payload) {
        (Some(declared), Some(schema)) => {
            required = declared.required;
            let open = matches!(&schema, Value::Bool(true)) || schema.as_object().is_some_and(Map::is_empty);
            let schema = if declared.nullable && !open {
                json!({"anyOf": [schema, {"type": "null"}]})
            } else {
                schema
            };
            let mut schema = property("payload", schema, required);
            let default = match declared.default_value() {
                Some(value) => Some(value),
                None if !required && declared.nullable => Some(Value::Null),
                None => None,
            };
            if let (Some(default), Some(map)) = (default, schema.as_object_mut()) {
                map.entry("default").or_insert(default);
                map.sort_keys();
            }
            schema
        }
        _ => json!({"default": null, "title": "Payload", "type": "null"}),
    };
    let mut out = Map::new();
    if let Some(description) = &info.description {
        out.insert("description".into(), json!(description));
    }
    out.insert("properties".into(), json!({"action": action, "payload": payload}));
    if required {
        out.insert("required".into(), json!(["payload"]));
    }
    out.insert("title".into(), json!(title));
    out.insert("type".into(), json!("object"));
    Value::Object(out)
}

fn rename_refs(value: &mut Value, renames: &HashMap<String, String>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map.iter_mut() {
                match value {
                    Value::String(target) if key == "$ref" => {
                        if let Some(name) = renames.get(target.as_str()) {
                            *target = format!("{SCHEMAS}{name}");
                        }
                    }
                    other => rename_refs(other, renames),
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|item| rename_refs(item, renames)),
        _ => {}
    }
}

/// A schema in Pydantic's shape, its keywords not yet sorted.
fn normalize(schema: Value) -> Map<String, Value> {
    let mut map = match schema {
        Value::Object(map) => map,
        Value::Bool(false) => return json!({"not": {}}).as_object().cloned().unwrap_or_default(),
        _ => return Map::new(),
    };
    map.remove("$schema");
    if map
        .get("format")
        .and_then(Value::as_str)
        .is_some_and(|f| NUMBER_FORMATS.contains(&f))
    {
        map.remove("format");
    }
    split_nullable(&mut map);

    let required: Vec<String> = map
        .get("required")
        .and_then(Value::as_array)
        .map(|names| {
            names
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    if let Some(Value::Object(properties)) = map.get_mut("properties") {
        for (name, schema) in properties.iter_mut() {
            *schema = property(name, schema.take(), required.contains(name));
        }
    }
    // Pydantic writes the items of a list of anything as an empty schema.
    if map.get("items") == Some(&Value::Bool(true)) {
        map.insert("items".into(), json!({}));
    }
    for key in ONE {
        // A boolean here (`additionalProperties: false`) is how Pydantic writes it too.
        if let Some(schema @ Value::Object(_)) = map.get_mut(key) {
            *schema = sorted(normalize(schema.take()));
        }
    }
    for key in MANY {
        if let Some(Value::Array(schemas)) = map.get_mut(key) {
            for schema in schemas {
                *schema = sorted(normalize(schema.take()));
            }
        }
    }
    for key in NAMED {
        if let Some(Value::Object(schemas)) = map.get_mut(key) {
            for schema in schemas.values_mut() {
                *schema = sorted(normalize(schema.take()));
            }
        }
    }
    map
}

fn sorted(mut schema: Map<String, Value>) -> Value {
    schema.sort_keys();
    Value::Object(schema)
}

/// `"type": ["string", "null"]` becomes `anyOf` with a null branch.
fn split_nullable(map: &mut Map<String, Value>) {
    let Some(Value::Array(types)) = map.get("type") else {
        return;
    };
    if !types.iter().any(|t| t == "null") {
        return;
    }
    let mut types: Vec<Value> = types.iter().filter(|t| *t != "null").cloned().collect();
    let mut inner = Map::new();
    for key in map.keys().cloned().collect::<Vec<_>>() {
        if !ANNOTATIONS.contains(&key.as_str())
            && let Some(value) = map.shift_remove(&key)
        {
            inner.insert(key, value);
        }
    }
    if let Some(Value::Array(values)) = inner.get_mut("enum") {
        values.retain(|v| !v.is_null());
    }
    let kind = if types.len() == 1 {
        types.remove(0)
    } else {
        Value::Array(types)
    };
    inner.insert("type".into(), kind);
    map.insert("anyOf".into(), json!([inner, {"type": "null"}]));
}

/// A field's schema: titled unless it only references other schemas, and
/// defaulting to null when it is an option that may be left out.
fn property(name: &str, schema: Value, required: bool) -> Value {
    let mut schema = normalize(schema);
    if !only_references(&schema) {
        schema.entry("title").or_insert_with(|| json!(title_case(name)));
    }
    if !required && nullable(&schema) {
        schema.entry("default").or_insert(Value::Null);
    }
    sorted(schema)
}

fn branches(schema: &Map<String, Value>) -> Option<&Vec<Value>> {
    ["anyOf", "oneOf"]
        .iter()
        .find_map(|k| schema.get(*k))
        .and_then(Value::as_array)
}

fn is_null(schema: &Value) -> bool {
    schema.get("type").is_some_and(|t| t == "null")
}

fn nullable(schema: &Map<String, Value>) -> bool {
    branches(schema).is_some_and(|b| b.iter().any(is_null))
}

fn only_references(schema: &Map<String, Value>) -> bool {
    if schema.contains_key("$ref") {
        return true;
    }
    branches(schema).is_some_and(|b| {
        b.iter().any(|s| !is_null(s)) && b.iter().all(|s| is_null(s) || s.get("$ref").is_some())
    })
}

/// Python's `name.title().replace("_", " ")`, how Pydantic titles a field.
fn title_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut in_word = false;
    for c in name.chars() {
        if c.is_alphabetic() {
            if in_word {
                out.extend(c.to_lowercase());
            } else {
                out.extend(c.to_uppercase());
            }
            in_word = true;
        } else {
            out.push(if c == '_' { ' ' } else { c });
            in_word = false;
        }
    }
    out
}

/// The error payload schemas, as Python chanx's PROBLEM_SCHEMAS lists them.
pub(super) fn problems() -> Map<String, Value> {
    serde_json::from_str(PROBLEMS).unwrap_or_default()
}

pub(super) const PROBLEM_NAMES: [&str; 2] = ["ProblemDetails", "ValidationFailure"];

const PROBLEMS: &str = r##"{
  "ProblemDetails": {
    "description": "An RFC 9457 problem details object, the payload of an error frame. See https://python.chanx.dev/en/latest/protocol.html#protocol-errors",
    "properties": {
      "type": {
        "description": "A URI reference that identifies the problem type.",
        "format": "uri-reference",
        "type": "string"
      },
      "title": {
        "description": "A short, human-readable summary of the problem type.",
        "type": "string"
      },
      "status": {
        "description": "The HTTP status code generated by the origin server for this occurrence of the problem.",
        "maximum": 599,
        "minimum": 100,
        "type": "integer"
      },
      "detail": {
        "description": "A human-readable explanation specific to this occurrence of the problem.",
        "type": "string"
      },
      "instance": {
        "description": "A URI reference that identifies the specific occurrence of the problem. It may or may not yield further information if dereferenced.",
        "format": "uri-reference",
        "type": "string"
      },
      "errors": {
        "description": "The validation failures, when type is validation-failed.",
        "items": {
          "$ref": "#/components/schemas/ValidationFailure"
        },
        "type": "array"
      }
    },
    "required": ["type", "title", "detail"],
    "title": "ProblemDetails",
    "type": "object"
  },
  "ValidationFailure": {
    "description": "One validation failure, shaped like RFC 9457's validation example.",
    "properties": {
      "keyword": {
        "description": "The JSON Schema keyword that failed, or custom.",
        "type": "string"
      },
      "pointer": {
        "description": "A JSON Pointer to the failing value in the frame; for required, the object lacking the member.",
        "type": "string"
      },
      "detail": {
        "description": "A human-readable message.",
        "type": "string"
      },
      "property": {
        "anyOf": [{"type": "string"}, {"type": "integer"}],
        "description": "For required only: the missing member."
      }
    },
    "required": ["keyword", "pointer", "detail"],
    "title": "ValidationFailure",
    "type": "object"
  }
}"##;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn titles_like_python() {
        assert_eq!(title_case("status_code"), "Status Code");
        assert_eq!(title_case("userName"), "Username");
        assert_eq!(title_case("a1b"), "A1B");
    }

    #[test]
    fn nullable_types_become_any_of() {
        let schema = json!({"type": "object", "required": ["id"], "properties": {
            "id": {"type": "integer", "format": "uint32", "minimum": 0},
            "nick": {"type": ["string", "null"], "maxLength": 8, "description": "Shown name"},
            "extra": true,
            "owner": {"anyOf": [{"$ref": "#/components/schemas/User"}, {"type": "null"}]},
        }});
        assert_eq!(
            sorted(normalize(schema)),
            json!({"type": "object", "required": ["id"], "properties": {
                "id": {"type": "integer", "minimum": 0, "title": "Id"},
                "nick": {
                    "anyOf": [{"type": "string", "maxLength": 8}, {"type": "null"}],
                    "default": null,
                    "description": "Shown name",
                    "title": "Nick",
                },
                "extra": {"title": "Extra"},
                "owner": {"anyOf": [{"$ref": "#/components/schemas/User"}, {"type": "null"}], "default": null},
            }})
        );
    }

    #[test]
    fn a_list_of_anything_has_an_empty_items_schema() {
        let schema = json!({"type": "array", "items": true});
        assert_eq!(sorted(normalize(schema)), json!({"type": "array", "items": {}}));
    }

    #[test]
    fn problem_schemas_parse() {
        let problems = problems();
        assert_eq!(problems.keys().collect::<Vec<_>>(), PROBLEM_NAMES);
    }
}
