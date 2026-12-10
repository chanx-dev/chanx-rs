use serde_json::Value;

pub(super) fn to_yaml(document: &Value) -> String {
    document.to_string()
}
