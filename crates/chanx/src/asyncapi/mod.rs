//! AsyncAPI 3.0 documents generated from the mounted routes, the same
//! document Python chanx emits, so the existing client generators read it.

mod generate;
mod yaml;

use serde_json::Value;

use crate::engine::Engine;

/// A server entry of the document.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Server {
    /// The key under `servers`, such as "production".
    pub name: String,
    /// Host and optional port: "api.example.com".
    pub host: String,
    /// "ws" or "wss".
    pub protocol: String,
    pub description: Option<String>,
}

/// The document's `info` and servers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Info {
    pub title: String,
    pub version: String,
    pub description: Option<String>,
    pub servers: Vec<Server>,
}

impl Default for Info {
    fn default() -> Self {
        Self {
            title: "AsyncAPI Documentation".to_string(),
            version: "1.0.0".to_string(),
            description: None,
            servers: Vec::new(),
        }
    }
}

impl Info {
    pub fn new(title: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            version: version.into(),
            ..Self::default()
        }
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn server(mut self, server: Server) -> Self {
        self.servers.push(server);
        self
    }
}

/// The AsyncAPI documentation of an engine, in the formats adapters serve.
#[derive(Clone)]
pub struct AsyncApi {
    engine: Engine,
    info: Info,
}

impl AsyncApi {
    pub fn new(engine: &Engine, info: Info) -> Self {
        Self {
            engine: engine.clone(),
            info,
        }
    }

    /// The document, generated from the routes mounted right now.
    pub fn document(&self) -> Value {
        generate::generate(&self.engine, &self.info)
    }

    pub fn json(&self) -> String {
        serde_json::to_string_pretty(&self.document()).unwrap_or_default()
    }

    pub fn yaml(&self) -> String {
        yaml::to_yaml(&self.document())
    }

    /// An HTML page rendering the document served at json_url with the
    /// AsyncAPI React component.
    pub fn html(&self, json_url: &str) -> String {
        generate::html(&self.info.title, json_url)
    }
}
