use serde_json::{Value, json};

use super::Info;
use crate::engine::Engine;

pub(super) fn generate(_engine: &Engine, info: &Info) -> Value {
    json!({"asyncapi": "3.0.0", "info": {"title": info.title, "version": info.version}})
}

pub(super) fn html(title: &str, json_url: &str) -> String {
    format!("<!doctype html><title>{title}</title><a href=\"{json_url}\">{json_url}</a>")
}
