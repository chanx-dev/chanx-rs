//! Builds the document from what the mounted routes declare.

use std::any::TypeId;
use std::collections::{HashMap, HashSet};

use chanx_protocol::{camelize, camelize_keys, decamelize};
use serde_json::{Map, Value, json};

use super::schema::{self, unique};
use super::{Info, Server};
use crate::engine::Engine;
use crate::introspect::{ConsumerInfo, HandlerInfo, RouteInfo, TopicInfo};
use crate::message::MessageInfo;
use crate::payloads::ErrorFormat;

/// One documented channel: a consumer, or a topic on a route.
struct Entry<'a> {
    route: &'a RouteInfo,
    consumer: &'a ConsumerInfo,
    topic: Option<&'a TopicInfo>,
    /// The snake name of the consumer hosting the topic.
    host: Option<&'a str>,
    channel: String,
}

fn entries(routes: &[RouteInfo]) -> Vec<Entry<'_>> {
    let mut out = Vec::new();
    for route in routes {
        let entry = |consumer, topic, host| Entry {
            route,
            consumer,
            topic,
            host,
            channel: String::new(),
        };
        if let Some(topic) = &route.standalone {
            out.push(entry(&topic.consumer, Some(topic), None));
            continue;
        }
        if route.topics.is_empty() || !route.consumer.handlers.is_empty() {
            out.push(entry(&route.consumer, None, None));
        }
        for topic in &route.topics {
            out.push(entry(
                &topic.consumer,
                Some(topic),
                Some(&route.consumer.snake_name),
            ));
        }
    }
    out
}

/// The messages the channels list, titled once each.
#[derive(Default)]
struct Messages {
    titles: HashMap<TypeId, String>,
    taken: HashSet<String>,
    order: Vec<(String, MessageInfo)>,
    by_consumer: HashMap<String, Vec<TypeId>>,
}

impl Messages {
    /// Handler inputs and replies, event outputs and emits; event inputs only
    /// travel between servers.
    fn register(&mut self, consumer: &ConsumerInfo) {
        for handler in &consumer.handlers {
            self.add(consumer, &handler.input);
        }
        let outputs = consumer
            .handlers
            .iter()
            .chain(&consumer.events)
            .flat_map(|h| &h.outputs);
        for info in outputs.chain(&consumer.emits) {
            self.add(consumer, info);
        }
    }

    fn add(&mut self, consumer: &ConsumerInfo, info: &MessageInfo) {
        let listed = self.by_consumer.entry(consumer.type_name.clone()).or_default();
        if !listed.contains(&info.type_id) {
            listed.push(info.type_id);
        }
        if self.titles.contains_key(&info.type_id) {
            return;
        }
        // Another type with the same name takes its consumer's name as a prefix.
        let title = if self.taken.contains(&info.name) {
            let prefix = consumer
                .type_name
                .strip_suffix("Consumer")
                .unwrap_or(&consumer.type_name);
            unique(&mut self.taken, &format!("{prefix}{}", info.name))
        } else {
            unique(&mut self.taken, &info.name)
        };
        self.titles.insert(info.type_id, title.clone());
        self.order.push((title, info.clone()));
    }

    fn key(&self, info: &MessageInfo) -> String {
        decamelize(self.titles.get(&info.type_id).unwrap_or(&info.name))
    }
}

#[derive(Default)]
struct Generator {
    messages: Messages,
    operation_names: HashSet<String>,
    /// Component messages of request/reply operations.
    correlated: HashSet<String>,
    schemes: Map<String, Value>,
    /// Scheme references by channel.
    security: HashMap<String, Vec<Value>>,
}

fn reference(target: String) -> Value {
    json!({"$ref": target})
}

fn tags(names: &[String]) -> Value {
    names.iter().map(|name| json!({"name": name})).collect()
}

impl Generator {
    fn channel(&mut self, entry: &Entry) -> (String, Value) {
        let route = entry.route;
        let name = match (entry.host, &route.name) {
            (Some(host), _) => format!("{host}_{}", entry.consumer.snake_name),
            (None, Some(name)) => name.clone(),
            (None, None) => entry.consumer.snake_name.clone(),
        };
        let own = entry.topic.and_then(|t| t.description.as_ref());
        let description = if entry.host.is_some() {
            own
        } else {
            route.description.as_ref().or(own)
        };

        let mut channel = Map::new();
        channel.insert("address".into(), json!(route.path));
        channel.insert("title".into(), json!(name));
        if let Some(description) = description {
            channel.insert("description".into(), json!(description));
        }
        if !route.param_names.is_empty() {
            let parameters: Map<String, Value> = route
                .param_names
                .iter()
                .map(|p| {
                    (
                        p.clone(),
                        json!({"description": format!("Path parameter for {p} (str)")}),
                    )
                })
                .collect();
            channel.insert("parameters".into(), parameters.into());
        }
        if let Some(topic) = entry.topic {
            channel.insert(
                "x-topic".into(),
                json!({"name": decamelize(&topic.namespace), "pattern": topic.pattern, "parameters": topic.params}),
            );
        }

        let mut keys: Vec<String> = self
            .messages
            .order
            .iter()
            .filter(|(_, info)| {
                let listed = self.messages.by_consumer.get(&entry.consumer.type_name);
                listed.is_some_and(|ids| ids.contains(&info.type_id))
            })
            .map(|(title, _)| decamelize(title))
            .collect();
        keys.sort();
        let messages: Map<String, Value> = keys
            .into_iter()
            .map(|key| {
                let target = reference(format!("#/components/messages/{key}"));
                (key, target)
            })
            .collect();
        channel.insert("messages".into(), messages.into());

        if !route.credentials.is_empty() {
            let mut security = Vec::new();
            let (mut query, mut headers) = (Map::new(), Map::new());
            for credential in &route.credentials {
                let scheme = format!("{}_{}", credential.location, credential.name)
                    .to_lowercase()
                    .replace('-', "_");
                let mut object =
                    json!({"type": "httpApiKey", "name": credential.name, "in": credential.location});
                let mut handshake = json!({"type": "string"});
                if !credential.description.is_empty() {
                    object["description"] = json!(credential.description);
                    handshake["description"] = json!(credential.description);
                }
                security.push(reference(format!("#/components/securitySchemes/{scheme}")));
                self.schemes.entry(scheme).or_insert(object);
                match credential.location.as_str() {
                    "query" => query.insert(credential.name.clone(), handshake),
                    "header" => headers.insert(credential.name.clone(), handshake),
                    _ => None,
                };
            }
            self.security.insert(name.clone(), security);
            let mut binding = Map::new();
            for (key, properties) in [("query", query), ("headers", headers)] {
                if !properties.is_empty() {
                    binding.insert(key.into(), json!({"type": "object", "properties": properties}));
                }
            }
            if !binding.is_empty() {
                binding.insert("bindingVersion".into(), json!("0.1.0"));
                channel.insert("bindings".into(), json!({"ws": binding}));
            }
        }
        if entry.host.is_none() && !route.tags.is_empty() {
            channel.insert("tags".into(), tags(&route.tags));
        }
        (name, channel.into())
    }

    /// The name unless an earlier operation has it: then prefixed with the
    /// consumer's name, and with the channel's when that is taken too.
    fn operation_name(&mut self, entry: &Entry, name: &str) -> String {
        let candidates = [
            name.to_string(),
            format!("{}_{name}", entry.consumer.snake_name),
            format!("{}_{name}", entry.channel),
        ];
        let free = candidates.iter().find(|c| !self.operation_names.contains(*c));
        unique(&mut self.operation_names, free.unwrap_or(&candidates[1]))
    }

    fn operation(
        &mut self,
        operations: &mut Map<String, Value>,
        entry: &Entry,
        handler: &HandlerInfo,
        event: bool,
    ) {
        let name = self.operation_name(entry, &handler.operation);
        let channel = reference(format!("#/channels/{}", entry.channel));
        let message = |info: &MessageInfo| {
            reference(format!(
                "#/channels/{}/messages/{}",
                entry.channel,
                self.messages.key(info)
            ))
        };
        let outputs: Vec<Value> = handler.outputs.iter().map(message).collect();

        let mut operation = Map::new();
        operation.insert("action".into(), json!(if event { "send" } else { "receive" }));
        operation.insert("channel".into(), channel.clone());
        operation.insert(
            "description".into(),
            json!(handler.description.as_deref().unwrap_or_default()),
        );
        operation.insert(
            "summary".into(),
            json!(handler.summary.as_deref().unwrap_or_default()),
        );
        if let Some(security) = self.security.get(&entry.channel) {
            operation.insert("security".into(), json!(security));
        }
        if !handler.tags.is_empty() {
            operation.insert("tags".into(), tags(&handler.tags));
        }
        if event {
            if !outputs.is_empty() {
                operation.insert("messages".into(), outputs.into());
            }
        } else {
            operation.insert("messages".into(), json!([message(&handler.input)]));
            if !outputs.is_empty() {
                operation.insert("reply".into(), json!({"channel": channel, "messages": outputs}));
                let correlated = std::iter::once(&handler.input).chain(&handler.outputs);
                self.correlated
                    .extend(correlated.map(|info| self.messages.key(info)));
            }
        }
        operations.insert(name, operation.into());
    }

    /// What a consumer sends outside its handlers.
    fn emits(&mut self, operations: &mut Map<String, Value>, entry: &Entry) {
        if entry.consumer.emits.is_empty() {
            return;
        }
        let name = self.operation_name(entry, &format!("{}_emits", entry.channel));
        let messages: Vec<Value> = entry
            .consumer
            .emits
            .iter()
            .map(|info| {
                reference(format!(
                    "#/channels/{}/messages/{}",
                    entry.channel,
                    self.messages.key(info)
                ))
            })
            .collect();
        let mut operation = json!({
            "action": "send",
            "channel": {"$ref": format!("#/channels/{}", entry.channel)},
            "description": "",
            "summary": "Messages the server pushes",
            "messages": messages,
        });
        if let Some(security) = self.security.get(&entry.channel) {
            operation["security"] = json!(security);
        }
        operations.insert(name, operation);
    }
}

/// Python lists handlers by method name, and synthesises passthroughs last.
fn by_name(handlers: &[HandlerInfo]) -> Vec<&HandlerInfo> {
    let mut sorted: Vec<&HandlerInfo> = handlers.iter().collect();
    sorted.sort_by_key(|h| {
        (
            h.passthrough,
            if h.passthrough { "" } else { h.operation.as_str() },
        )
    });
    sorted
}

fn servers(servers: &[Server]) -> Value {
    if servers.is_empty() {
        return json!({"development": {"host": "localhost:8000", "protocol": "ws"}});
    }
    let mut out = Map::new();
    for server in servers {
        let mut object = json!({"host": server.host, "protocol": server.protocol});
        if let Some(description) = &server.description {
            object["description"] = json!(description);
        }
        out.insert(server.name.clone(), object);
    }
    out.into()
}

pub(super) fn generate(engine: &Engine, info: &Info) -> Value {
    let routes: Vec<RouteInfo> = engine.routes().iter().map(|route| route.info()).collect();
    let mut entries = entries(&routes);
    let mut generator = Generator::default();
    for (name, scheme) in &info.security_schemes {
        generator.schemes.insert(name.clone(), scheme.clone());
    }
    let problems = engine.config().error_format != ErrorFormat::Pydantic;
    if problems {
        generator
            .messages
            .taken
            .extend(schema::PROBLEM_NAMES.map(str::to_string));
    }
    for entry in &entries {
        generator.messages.register(entry.consumer);
    }

    let mut channels = Map::new();
    for entry in &mut entries {
        let (name, channel) = generator.channel(entry);
        entry.channel = name.clone();
        channels.insert(name, channel);
    }
    let mut operations = Map::new();
    for entry in &entries {
        for handler in by_name(&entry.consumer.handlers) {
            generator.operation(&mut operations, entry, handler, false);
        }
        for handler in by_name(&entry.consumer.events) {
            generator.operation(&mut operations, entry, handler, true);
        }
        generator.emits(&mut operations, entry);
    }

    let mut keys: Vec<(String, &String)> = generator
        .messages
        .order
        .iter()
        .map(|(title, _)| (decamelize(title), title))
        .collect();
    keys.sort();
    let mut messages = Map::new();
    for (key, title) in keys {
        let mut message = json!({"payload": {"$ref": format!("#/components/schemas/{title}")}});
        if generator.correlated.contains(&key) {
            message["correlationId"] = json!({"$ref": "#/components/correlationIds/ref"});
        }
        messages.insert(key, message);
    }
    let mut schemas = schema::components(&generator.messages.order, &mut generator.messages.taken);
    if problems {
        // Error frames are not channel messages, so only their payload is listed.
        schemas.extend(schema::problems());
    }

    let mut components = Map::new();
    components.insert("messages".into(), messages.into());
    components.insert(
        "schemas".into(),
        schemas.into_iter().collect::<Map<_, _>>().into(),
    );
    if !generator.correlated.is_empty() {
        components.insert(
            "correlationIds".into(),
            json!({"ref": {
                "description": "A reply carries the `ref` of the request it answers.",
                "location": "$message.payload#/ref",
            }}),
        );
    }
    if !generator.schemes.is_empty() {
        components.insert("securitySchemes".into(), generator.schemes.into());
    }

    let mut meta = json!({"title": info.title, "version": info.version});
    if let Some(description) = &info.description {
        meta["description"] = json!(description);
    }
    let mut document = json!({
        "asyncapi": "3.0.0",
        "info": meta,
        "servers": servers(&info.servers),
        "channels": channels,
        "operations": operations,
        "components": components,
    });
    if info.camelize || engine.config().camelize {
        camelize_document(&mut document);
    }
    document
}

fn rename_keys(value: &mut Value) {
    if let Value::Object(map) = value {
        *map = std::mem::take(map)
            .into_iter()
            .map(|(key, value)| (camelize(&key), value))
            .collect();
    }
}

/// Camelizes names and schema properties; schema names stay type names.
fn camelize_document(document: &mut Value) {
    rename_keys(&mut document["channels"]);
    if let Value::Object(channels) = &mut document["channels"] {
        for channel in channels.values_mut() {
            rename_keys(&mut channel["messages"]);
        }
    }
    rename_keys(&mut document["operations"]);
    rename_keys(&mut document["components"]["messages"]);
    if let Value::Object(schemas) = &mut document["components"]["schemas"] {
        for schema in schemas.values_mut() {
            *schema = camelize_keys(schema.take());
            camelize_required(schema);
        }
    }
    camelize_references(document);
}

fn camelize_required(schema: &mut Value) {
    match schema {
        Value::Object(map) => {
            for (key, value) in map.iter_mut() {
                match value {
                    Value::Array(names) if key == "required" => {
                        for name in names {
                            if let Value::String(name) = name {
                                *name = camelize(name);
                            }
                        }
                    }
                    other => camelize_required(other),
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(camelize_required),
        _ => {}
    }
}

fn camelize_references(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, value) in map.iter_mut() {
                match value {
                    Value::String(target) if key == "$ref" => *target = camelize_reference(target),
                    other => camelize_references(other),
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(camelize_references),
        _ => {}
    }
}

fn camelize_reference(target: &str) -> String {
    const SECTIONS: [&str; 6] = [
        "channels",
        "messages",
        "operations",
        "components",
        "schemas",
        "securitySchemes",
    ];
    const DECLARED: [&str; 2] = ["schemas", "securitySchemes"];
    let parts: Vec<&str> = target.split('/').collect();
    let renamed: Vec<String> = parts
        .iter()
        .enumerate()
        .map(|(i, part)| {
            if i <= 1 || SECTIONS.contains(part) || DECLARED.contains(&parts[i - 1]) {
                (*part).to_string()
            } else {
                camelize(part)
            }
        })
        .collect();
    renamed.join("/")
}

const DOCS_CDN: &str = "https://unpkg.com/@asyncapi/react-component@3.2.2";
const DOCS_JS_INTEGRITY: &str = "sha384-/OTzBCE2fCs+wXFZecqj96eHeOnof8fcoSA2OVEHTmV/BeGnpOpolyhDGduFU9xE";
const DOCS_CSS_INTEGRITY: &str = "sha384-oo9RoQcacP++XdMX6CjTucTvASEORHX3chFik0/V2kHcsHiVboGyWZztGeq/0bum";

fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Python's docs page, loading the document from json_url instead of inlining it.
pub(super) fn html(title: &str, json_url: &str) -> String {
    // Inside <script>, "</" must not end the element.
    let url = Value::from(json_url).to_string().replace("</", "<\\/");
    let title = escape_html(title);
    format!(
        r#"<!DOCTYPE html>
<html>
<head>
    <title>{title}</title>
    <link rel="stylesheet" href="{DOCS_CDN}/styles/default.min.css" integrity="{DOCS_CSS_INTEGRITY}" crossorigin="anonymous">
</head>
<body>
    <div id="asyncapi"></div>

    <script src="{DOCS_CDN}/browser/standalone/index.js" integrity="{DOCS_JS_INTEGRITY}" crossorigin="anonymous"></script>
    <script>
        AsyncApiStandalone.render({{
            schema: {{
                url: {url},
            }},
            config: {{
                show: {{
                    sidebar: true,
                }}
            }},
        }}, document.getElementById('asyncapi'));
    </script>
</body>
</html>
"#
    )
}
