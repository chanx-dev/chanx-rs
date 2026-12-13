//! AsyncAPI 3.0 documents generated from the mounted routes, the same
//! document Python chanx emits, so the existing client generators read it.

mod generate;
mod schema;
mod yaml;

use serde_json::Value;

use crate::engine::Engine;

/// A server entry of the document.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Server {
    /// The key under `servers`, such as "production".
    pub name: String,
    /// Host and optional port: "api.example.com".
    pub host: String,
    /// "ws" or "wss".
    pub protocol: String,
    pub description: Option<String>,
}

impl Server {
    pub fn new(name: impl Into<String>, host: impl Into<String>, protocol: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            host: host.into(),
            protocol: protocol.into(),
            description: None,
        }
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }
}

/// The document's `info` and servers.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Info {
    pub title: String,
    pub version: String,
    pub description: Option<String>,
    /// Without servers the document lists `localhost:8000` over `ws`.
    pub servers: Vec<Server>,
    /// Camelizes channel, operation and message names and schema properties,
    /// for an engine that camelizes its frames.
    pub camelize: bool,
    /// AsyncAPI Security Scheme Objects by name, added to the ones derived from the
    /// consumers' credentials. A declared scheme wins over a derived one of the same name.
    pub security_schemes: Vec<(String, serde_json::Value)>,
}

impl Default for Info {
    fn default() -> Self {
        Self {
            title: "AsyncAPI Documentation".to_string(),
            version: "1.0.0".to_string(),
            description: None,
            servers: Vec::new(),
            camelize: false,
            security_schemes: Vec::new(),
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

    pub fn camelize(mut self, on: bool) -> Self {
        self.camelize = on;
        self
    }

    /// Declares a security scheme, such as an OAuth flow the credentials cannot express.
    pub fn security_scheme(mut self, name: impl Into<String>, scheme: serde_json::Value) -> Self {
        self.security_schemes.push((name.into(), scheme));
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
