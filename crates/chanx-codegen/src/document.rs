use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// The parts of an AsyncAPI 3 document the generator reads.
#[derive(Deserialize)]
pub(crate) struct Document {
    #[serde(default)]
    pub asyncapi: String,
    #[serde(default)]
    pub info: Info,
    #[serde(default)]
    pub channels: BTreeMap<String, Channel>,
    #[serde(default)]
    pub operations: BTreeMap<String, Operation>,
    #[serde(default)]
    pub components: Components,
}

#[derive(Deserialize, Default)]
pub(crate) struct Info {
    #[serde(default)]
    pub title: String,
}

#[derive(Deserialize, Default)]
pub(crate) struct Components {
    #[serde(default)]
    pub messages: BTreeMap<String, MessageObject>,
    #[serde(default)]
    pub schemas: BTreeMap<String, Schema>,
}

#[derive(Deserialize)]
pub(crate) struct MessageObject {
    #[serde(default)]
    pub payload: Ref,
}

#[derive(Deserialize, Default)]
pub(crate) struct Channel {
    #[serde(default)]
    pub address: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub messages: BTreeMap<String, Ref>,
    #[serde(rename = "x-topic")]
    pub topic: Option<TopicInfo>,
}

#[derive(Deserialize)]
pub(crate) struct TopicInfo {
    pub name: String,
    pub pattern: String,
}

#[derive(Deserialize)]
pub(crate) struct Operation {
    #[serde(default)]
    pub action: String,
    #[serde(default)]
    pub channel: Ref,
    #[serde(default)]
    pub messages: Vec<Ref>,
    pub reply: Option<Reply>,
}

#[derive(Deserialize)]
pub(crate) struct Reply {
    #[serde(default)]
    pub messages: Vec<Ref>,
}

#[derive(Deserialize, Default)]
pub(crate) struct Ref {
    #[serde(rename = "$ref", default)]
    pub reference: String,
}

impl Ref {
    pub fn name(&self) -> &str {
        last_segment(&self.reference)
    }
}

pub(crate) fn last_segment(reference: &str) -> &str {
    reference.rsplit('/').next().unwrap_or(reference)
}

/// The JSON Schema subset Pydantic and schemars write.
#[derive(Deserialize, Default, Clone)]
pub(crate) struct Schema {
    #[serde(rename = "$ref")]
    pub reference: Option<String>,
    #[serde(rename = "type", default, deserialize_with = "type_list")]
    pub types: Vec<String>,
    pub format: Option<String>,
    pub description: Option<String>,
    /// In the document's order, which becomes the field order.
    #[serde(default, deserialize_with = "ordered")]
    pub properties: Vec<(String, Schema)>,
    #[serde(default)]
    pub required: Vec<String>,
    #[serde(default, deserialize_with = "additional")]
    pub items: Option<Box<Schema>>,
    #[serde(rename = "additionalProperties", default, deserialize_with = "additional")]
    pub additional_properties: Option<Box<Schema>>,
    #[serde(rename = "anyOf", default)]
    pub any_of: Vec<Schema>,
    #[serde(rename = "oneOf", default)]
    pub one_of: Vec<Schema>,
    #[serde(rename = "allOf", default)]
    pub all_of: Vec<Schema>,
    #[serde(rename = "enum", default)]
    pub values: Vec<Value>,
    #[serde(rename = "const")]
    pub constant: Option<Value>,
    pub default: Option<Value>,
}

impl Schema {
    pub fn property(&self, key: &str) -> Option<&Schema> {
        self.properties
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, schema)| schema)
    }

    pub fn is_null(&self) -> bool {
        self.types == ["null"]
    }

    pub fn is_object(&self) -> bool {
        !self.properties.is_empty() && self.types.first().is_none_or(|t| t == "object")
    }

    /// The action of a message schema: the const of its `action` property.
    pub fn action(&self) -> Option<&Value> {
        self.property("action")?.constant.as_ref()
    }
}

fn type_list<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        One(String),
        Many(Vec<String>),
    }
    Ok(match OneOrMany::deserialize(deserializer)? {
        OneOrMany::One(one) => vec![one],
        OneOrMany::Many(many) => many,
    })
}

fn ordered<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<(String, Schema)>, D::Error> {
    struct Ordered;

    impl<'de> serde::de::Visitor<'de> for Ordered {
        type Value = Vec<(String, Schema)>;

        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("an object of schemas")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut properties = Vec::new();
            while let Some(entry) = map.next_entry()? {
                properties.push(entry);
            }
            Ok(properties)
        }
    }

    deserializer.deserialize_map(Ordered)
}

/// `additionalProperties` and `items` are a schema or a boolean; only a schema types the values.
fn additional<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Box<Schema>>, D::Error> {
    match Option::<Value>::deserialize(deserializer)? {
        Some(schema @ Value::Object(_)) => serde_json::from_value(schema)
            .map(Some)
            .map_err(serde::de::Error::custom),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::Schema;

    #[test]
    fn boolean_subschemas_are_untyped() {
        let schema: Schema = serde_json::from_str(
            r#"{"type": "object", "properties": {"tags": {"type": "array", "items": true}}, "additionalProperties": false}"#,
        )
        .unwrap();
        assert!(schema.property("tags").unwrap().items.is_none());
        assert!(schema.additional_properties.is_none());
    }
}
