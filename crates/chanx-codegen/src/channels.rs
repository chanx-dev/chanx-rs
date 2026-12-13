//! Channels to typed wrappers over chanx-client.

use std::collections::BTreeMap;
use std::fmt::Write;

use chanx_protocol::path_params;
use serde_json::Value;

use crate::document::{Channel, Ref};
use crate::naming::{method_name, param_name, type_name};
use crate::{Error, Generator, HEADER, fail};

/// A channel the client connects to, with the topics multiplexed over it.
pub(crate) struct Conn {
    key: String,
    name: String,
    address: String,
    flow: Flow,
    topics: Vec<TopicChannel>,
}

struct TopicChannel {
    key: String,
    name: String,
    method: String,
    pattern: String,
    flow: Flow,
}

/// What travels on a channel, as schema names.
#[derive(Default, Clone)]
struct Flow {
    to_server: Vec<String>,
    to_client: Vec<String>,
    /// Request schema to reply schemas.
    replies: BTreeMap<String, Vec<String>>,
}

/// The frames chanx itself sends, offered by every incoming enum.
const BUILTINS: &[(&str, &str, &str)] = &[
    ("authentication", "Authentication", "AuthenticationMessage"),
    ("error", "Error", "ErrorMessage"),
    ("complete", "Complete", "CompleteMessage"),
    ("event_complete", "EventComplete", "EventCompleteMessage"),
    ("group_complete", "GroupComplete", "GroupCompleteMessage"),
    ("subscribed", "Subscribed", "SubscribedMessage"),
    ("unsubscribed", "Unsubscribed", "UnsubscribedMessage"),
];

const CLIENT_METHODS: &[&str] = &[
    "connect",
    "connect_with",
    "client",
    "close",
    "send",
    "receive",
    "receive_frame",
];

fn title<'a>(key: &'a str, channel: &'a Channel) -> &'a str {
    if channel.title.is_empty() {
        key
    } else {
        &channel.title
    }
}

/// The consumer hosting a topic channel when it has no channel of its own:
/// chanx titles the topic's channel `{host}_{topic}`, and lists no channel
/// for a consumer without handlers.
fn bare_host<'a>(key: &'a str, channel: &'a Channel) -> Option<&'a str> {
    let topic = channel.topic.as_ref()?;
    let host = title(key, channel)
        .strip_suffix(topic.name.as_str())?
        .strip_suffix('_')?;
    (!host.is_empty()).then_some(host)
}

fn push_new(list: &mut Vec<String>, name: &str) {
    if !name.is_empty() && !list.iter().any(|have| have == name) {
        list.push(name.to_string());
    }
}

impl Generator<'_> {
    /// Resolves an operation's message to its payload schema's name.
    fn schema_of(&self, reference: &Ref) -> &str {
        self.doc
            .components
            .messages
            .get(reference.name())
            .map_or("", |message| message.payload.name())
    }

    fn action_of(&self, schema: &str) -> Result<&str, Error> {
        match self.doc.components.schemas.get(schema).and_then(|s| s.action()) {
            Some(Value::String(action)) => Ok(action),
            _ => fail(format!("{schema} travels on a channel but has no action")),
        }
    }

    pub(crate) fn analyze(&self) -> Vec<Conn> {
        let doc = self.doc;
        let mut flows: BTreeMap<&str, Flow> = BTreeMap::new();
        for operation in doc.operations.values() {
            let flow = flows.entry(operation.channel.name()).or_default();
            match operation.action.as_str() {
                "receive" => {
                    for message in &operation.messages {
                        let request = self.schema_of(message);
                        push_new(&mut flow.to_server, request);
                        for reply in operation.reply.iter().flat_map(|reply| &reply.messages) {
                            let reply = self.schema_of(reply);
                            push_new(&mut flow.to_client, reply);
                            push_new(flow.replies.entry(request.to_string()).or_default(), reply);
                        }
                    }
                }
                "send" => {
                    for message in &operation.messages {
                        push_new(&mut flow.to_client, self.schema_of(message));
                    }
                }
                _ => {}
            }
        }
        // A message the channel lists but no operation names, such as a
        // broadcast declared with emits, still reaches the client.
        for (key, channel) in &doc.channels {
            let flow = flows.entry(key).or_default();
            for name in channel.messages.keys() {
                let schema = self.schema_of(&Ref {
                    reference: name.clone(),
                });
                if !flow.to_server.iter().any(|have| have == schema) {
                    push_new(&mut flow.to_client, schema);
                }
            }
        }

        let plain: BTreeMap<&str, &str> = doc
            .channels
            .iter()
            .filter(|(_, channel)| channel.topic.is_none())
            .map(|(key, channel)| (channel.address.as_str(), key.as_str()))
            .collect();
        let bare: BTreeMap<&str, &str> = doc
            .channels
            .iter()
            .filter(|(_, channel)| !plain.contains_key(channel.address.as_str()))
            .filter_map(|(key, channel)| Some((channel.address.as_str(), bare_host(key, channel)?)))
            .collect();
        // A topic on a plain channel's address or under a bare host is
        // multiplexed over that connection; any other is a dedicated route.
        let host = |key: &str| {
            let channel = &doc.channels[key];
            let address = channel.address.as_str();
            plain
                .get(address)
                .or_else(|| bare.get(address))
                .copied()
                .filter(|_| channel.topic.is_some())
        };
        let named = |key: &str| {
            let name = type_name(title(key, &doc.channels[key]));
            (name, flows.get(key).cloned().unwrap_or_default())
        };
        let mut conns: Vec<Conn> = Vec::new();
        for (key, channel) in &doc.channels {
            if host(key).is_none() {
                let (name, flow) = named(key);
                conns.push(Conn {
                    key: key.clone(),
                    name,
                    address: channel.address.clone(),
                    flow,
                    topics: Vec::new(),
                });
            }
        }
        for (address, host) in &bare {
            conns.push(Conn {
                key: host.to_string(),
                name: type_name(host),
                address: address.to_string(),
                flow: Flow::default(),
                topics: Vec::new(),
            });
        }
        for (key, channel) in &doc.channels {
            let (Some(host), Some(topic)) = (host(key), &channel.topic) else {
                continue;
            };
            let (name, flow) = named(key);
            let method = method_name(&topic.name);
            let handle = TopicChannel {
                key: key.clone(),
                name,
                method,
                pattern: topic.pattern.clone(),
                flow,
            };
            let hosting = |conn: &&mut Conn| conn.key == host && conn.address == channel.address;
            if let Some(conn) = conns.iter_mut().find(hosting) {
                conn.topics.push(handle);
            }
        }
        conns
    }

    pub(crate) fn claim_channel_names(&mut self, conns: &[Conn]) -> Result<(), Error> {
        for conn in conns {
            let by = format!("channel {}", conn.key);
            for suffix in ["Client", "ToServer", "Incoming"] {
                self.claim(&format!("{}{suffix}", conn.name), &by)?;
            }
            let mut methods: BTreeMap<String, String> = CLIENT_METHODS
                .iter()
                .map(|method| (method.to_string(), "a method".to_string()))
                .collect();
            for request in &conn.flow.to_server {
                methods.insert(
                    format!("request_{}", method_name(self.action_of(request)?)),
                    "a method".to_string(),
                );
            }
            for topic in &conn.topics {
                let by = format!("topic {}", topic.key);
                for suffix in ["", "ToServer", "Incoming"] {
                    self.claim(&format!("{}{suffix}", topic.name), &by)?;
                }
                if let Some(taken) = methods.insert(topic.method.clone(), by.clone()) {
                    return fail(format!(
                        "generated names would clash: {}Client::{} is both {taken} and {by}. Rename the topic on the server",
                        conn.name, topic.method
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn emit_channels(&self, conns: &[Conn]) -> Result<String, Error> {
        let mut out = format!("{HEADER}\nuse super::messages::*;\n");
        for conn in conns {
            self.emit_conn(&mut out, conn)?;
        }
        Ok(out)
    }

    fn emit_conn(&self, out: &mut String, conn: &Conn) -> Result<(), Error> {
        let (name, address) = (&conn.name, &conn.address);
        self.emit_flow(out, name, address, &conn.flow)?;

        let params = path_params(address);
        let args: String = params
            .iter()
            .map(|p| format!(", {}: impl std::fmt::Display", param_name(p)))
            .collect();
        let pass: String = params.iter().map(|p| format!(", {}", param_name(p))).collect();
        let fill: String = params
            .iter()
            .map(|p| format!(".param({p:?}, {}.to_string())", param_name(p)))
            .collect();
        let _ = write!(
            out,
            r#"
/// A connection to {address}.
#[derive(Clone)]
pub struct {name}Client {{
    client: chanx_client::Client,
}}

impl {name}Client {{
    /// The route's address.
    pub const ADDRESS: &'static str = {address:?};

    /// Connects to {address} on a server: ws, wss, http, https or a bare host.
    pub async fn connect(base_url: &str{args}) -> chanx_client::Result<Self> {{
        Self::connect_with(chanx_client::Client::builder(base_url){pass}).await
    }}

    /// Connects with a builder that carries headers, a token or query parameters.
    pub async fn connect_with(builder: chanx_client::ClientBuilder{args}) -> chanx_client::Result<Self> {{
        let client = builder.path(Self::ADDRESS){fill}.connect().await?;
        Ok(Self {{ client }})
    }}

    /// The untyped connection.
    pub fn client(&self) -> &chanx_client::Client {{
        &self.client
    }}

    pub async fn close(&self) -> chanx_client::Closed {{
        self.client.close().await
    }}
"#
        );
        self.emit_methods(out, name, "client", &conn.flow)?;
        for topic in &conn.topics {
            let (method, handle, pattern) = (&topic.method, &topic.name, &topic.pattern);
            let (format, names) = topic_format(pattern);
            let args: Vec<String> = names
                .iter()
                .map(|p| format!("{}: impl std::fmt::Display", param_name(p)))
                .collect();
            let topic_name = if names.is_empty() {
                format!("{pattern:?}")
            } else {
                format!("format!({format:?})")
            };
            let _ = write!(
                out,
                r#"
    /// The {pattern} topic.
    pub fn {method}(&self, {args}) -> {handle} {{
        {handle} {{ topic: self.client.topic({topic_name}) }}
    }}
"#,
                args = args.join(", "),
            );
        }
        out.push_str("}\n");

        for topic in &conn.topics {
            let (handle, pattern) = (&topic.name, &topic.pattern);
            self.emit_flow(out, handle, &format!("the {pattern} topic"), &topic.flow)?;
            let _ = write!(
                out,
                r#"
/// The {pattern} topic on {address}.
#[derive(Clone)]
pub struct {handle} {{
    topic: chanx_client::Topic,
}}

impl {handle} {{
    /// The untyped topic.
    pub fn topic(&self) -> &chanx_client::Topic {{
        &self.topic
    }}

    /// Waits for the confirmation; a refusal is `chanx_client::Error::Request`.
    pub async fn subscribe(&self) -> chanx_client::Result<()> {{
        self.topic.subscribe().await
    }}

    pub async fn unsubscribe(&self) -> chanx_client::Result<()> {{
        self.topic.unsubscribe().await
    }}
"#
            );
            self.emit_methods(out, handle, "topic", &topic.flow)?;
            out.push_str("}\n");
        }
        Ok(())
    }

    /// The marker trait of the messages a channel accepts and the enum of
    /// those it sends.
    fn emit_flow(&self, out: &mut String, name: &str, what: &str, flow: &Flow) -> Result<(), Error> {
        if !flow.to_server.is_empty() {
            let _ = write!(
                out,
                "\n/// A message {what} accepts.\npub trait {name}ToServer: chanx_client::IntoOutgoing {{}}\n\n"
            );
            for schema in &flow.to_server {
                let _ = writeln!(out, "impl {name}ToServer for {} {{}}", type_name(schema));
            }
        }

        let mut variants: Vec<(String, String, String)> = Vec::new();
        for schema in &flow.to_client {
            let action = self.action_of(schema)?;
            let message = type_name(schema);
            if let Some((_, _, other)) = variants.iter().find(|(taken, ..)| taken == action) {
                return fail(format!(
                    "{name}: the action {action:?} is both {other} and {message}"
                ));
            }
            let taken =
                |variant: &str| variant == "Other" || variants.iter().any(|(_, have, _)| have == variant);
            let variant = [type_name(action), message.clone()]
                .into_iter()
                .find(|v| !taken(v));
            let Some(variant) = variant else {
                return fail(format!("{name}Incoming: no free variant name for {message}"));
            };
            variants.push((action.to_string(), variant, message));
        }
        for (action, variant, message) in BUILTINS {
            if !variants.iter().any(|(a, v, _)| a == action || v == variant) {
                variants.push((
                    action.to_string(),
                    variant.to_string(),
                    format!("chanx_client::{message}"),
                ));
            }
        }
        let _ = write!(
            out,
            "\n/// A message {what} sends.\n#[derive(Debug, Clone, PartialEq)]\n#[allow(clippy::large_enum_variant)]\npub enum {name}Incoming {{\n"
        );
        for (_, variant, message) in &variants {
            let _ = writeln!(out, "    {variant}({message}),");
        }
        let _ = write!(
            out,
            r#"    /// A frame with an action the document does not declare here.
    Other(chanx_client::Frame),
}}

impl chanx_client::Decode for {name}Incoming {{
    fn decode(frame: chanx_client::Frame) -> Result<Self, chanx_client::DecodeError> {{
        match frame.action() {{
"#
        );
        for (action, variant, _) in &variants {
            let _ = writeln!(
                out,
                "            {action:?} => frame.into_message().map(Self::{variant}),"
            );
        }
        out.push_str("            _ => Ok(Self::Other(frame)),\n        }\n    }\n}\n");
        Ok(())
    }

    /// send, receive and one request method per message that has a reply.
    fn emit_methods(&self, out: &mut String, name: &str, target: &str, flow: &Flow) -> Result<(), Error> {
        if !flow.to_server.is_empty() {
            let _ = write!(
                out,
                r#"
    pub async fn send(&self, message: impl {name}ToServer) -> chanx_client::Result<()> {{
        self.{target}.send(message).await
    }}
"#
            );
        }
        let _ = write!(
            out,
            r#"
    /// Returns the next pushed message.
    pub async fn receive(&self) -> chanx_client::Result<{name}Incoming> {{
        Ok(self.{target}.receive().await?.into_decoded()?)
    }}

    /// Returns the next pushed frame with its envelope; `decode` types it.
    pub async fn receive_frame(&self) -> chanx_client::Result<chanx_client::Frame> {{
        self.{target}.receive().await
    }}
"#
        );
        let mut methods = Vec::new();
        for request in &flow.to_server {
            let Some(replies) = flow.replies.get(request).filter(|replies| !replies.is_empty()) else {
                continue;
            };
            let method = format!("request_{}", method_name(self.action_of(request)?));
            if methods.contains(&method) {
                return fail(format!("{name}: two messages would both be the method {method}"));
            }
            let reply = match replies.as_slice() {
                [only] => type_name(only),
                _ => format!("{name}Incoming"),
            };
            let _ = write!(
                out,
                r#"
    pub async fn {method}(&self, message: {message}) -> chanx_client::Result<{reply}> {{
        self.{target}.request(message).await
    }}
"#,
                message = type_name(request),
            );
            methods.push(method);
        }
        Ok(())
    }
}

/// Turns "room:{room_name}" into a format string over the method's arguments,
/// and lists its parameters.
fn topic_format(pattern: &str) -> (String, Vec<String>) {
    let mut format = String::new();
    let mut names = Vec::new();
    let mut rest = pattern;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let close = after.find('}');
        let name = close
            .map(|close| &after[..close])
            .filter(|name| !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_'));
        match (name, close) {
            (Some(name), Some(close)) => {
                format.push_str(&rest[..open].replace('}', "}}"));
                let _ = write!(format, "{{{}}}", param_name(name));
                names.push(name.to_string());
                rest = &after[close + 1..];
            }
            _ => {
                format.push_str(&rest[..open].replace('}', "}}"));
                format.push_str("{{");
                rest = after;
            }
        }
    }
    format.push_str(&rest.replace('}', "}}"));
    (format, names)
}

#[cfg(test)]
mod tests {
    use super::topic_format;

    #[test]
    fn topic_patterns() {
        assert_eq!(
            topic_format("room:{room_name}"),
            ("room:{room_name}".to_string(), vec!["room_name".to_string()])
        );
        assert_eq!(topic_format("feed:{type}:{n}").0, "feed:{type_}:{n}");
        assert_eq!(topic_format("news"), ("news".to_string(), Vec::new()));
        assert_eq!(topic_format("a{b").0, "a{{b");
    }
}
