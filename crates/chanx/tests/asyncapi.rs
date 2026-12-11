//! The AsyncAPI document, case by case. examples/twin/tests/asyncapi.rs pins a
//! whole document against Python.

use std::collections::HashMap;

use chanx::asyncapi::{AsyncApi, Info, Server};
use chanx::{
    AuthError, Context, Credential, Engine, ErrorFormat, Message, PingMessage, PongMessage, Request,
    RouteOptions,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Mood {
    #[default]
    Calm,
    VeryHappy,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
struct Author {
    name: String,
    mood: Mood,
}

/// What a client posts.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
struct PostPayload {
    /// The text of the post.
    body: String,
    author: Author,
    editor: Option<Author>,
    nick_name: Option<String>,
    #[serde(default)]
    likes: u32,
    score: f64,
    tags: Vec<String>,
    counts: HashMap<String, i64>,
    #[serde(default)]
    extra: Value,
}

/// Publish a post
#[derive(Debug, Clone, Message)]
#[message(action = "post")]
struct PostMessage {
    payload: PostPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "draft")]
struct DraftMessage {
    payload: Option<PostPayload>,
}

#[derive(Debug, Clone, Message)]
#[message(action = "rename")]
struct RenameMessage {
    payload: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "nick")]
struct NickMessage {
    payload: Option<String>,
}

#[derive(Debug, Clone, Message)]
#[message(action = "posted")]
struct PostedMessage;

#[derive(Debug, Clone, Message)]
#[message(action = "room_event")]
struct RoomEvent {
    payload: Author,
}

#[derive(Debug, Clone, Message)]
#[message(action = "roster")]
struct RosterMessage {
    payload: Author,
}

struct BlogConsumer;

#[chanx::consumer]
impl BlogConsumer {
    #[ws_handler(summary = "Publish", description = "Publishes a post", tags("posts", "write"))]
    async fn handle_post(&self, _ctx: &Context, _message: PostMessage) -> chanx::Result<PostedMessage> {
        Ok(PostedMessage)
    }

    #[ws_handler]
    async fn handle_draft(&self, _ctx: &Context, _message: DraftMessage) -> chanx::Result<()> {
        Ok(())
    }

    #[ws_handler]
    async fn handle_rename(&self, _ctx: &Context, _message: RenameMessage) -> chanx::Result<()> {
        Ok(())
    }

    #[ws_handler]
    async fn handle_nick(&self, _ctx: &Context, _message: NickMessage) -> chanx::Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct RoomTopic;

#[chanx::topic(
    pattern = "room:{room_name}",
    description = "A room's stream.",
    passthrough(RoomEvent),
    emits(RosterMessage)
)]
impl RoomTopic {
    #[ws_handler]
    async fn handle_ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

struct HubConsumer;

#[chanx::consumer(topics(RoomTopic))]
impl HubConsumer {
    #[ws_handler]
    async fn handle_ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

/// Hosts topics and handles nothing itself.
struct RelayConsumer;

#[chanx::consumer(topics(RoomTopic))]
impl RelayConsumer {}

struct SecureConsumer;

#[chanx::consumer]
impl SecureConsumer {
    #[authenticate]
    async fn authenticate(&self, _ctx: &Context, _request: &Request) -> Result<String, AuthError> {
        Ok("user".to_string())
    }

    #[credentials]
    fn credentials(&self) -> Vec<Credential> {
        vec![
            Credential::header("X-Api-Key", "The API key"),
            Credential::query("token", ""),
            Credential::cookie("session", "The session cookie"),
        ]
    }

    #[ws_handler]
    async fn handle_ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

fn document(mount: impl FnOnce(&Engine)) -> Value {
    let engine = Engine::new();
    mount(&engine);
    AsyncApi::new(&engine, Info::default()).document()
}

fn keys(value: &Value) -> Vec<&str> {
    value
        .as_object()
        .map(|map| map.keys().map(String::as_str).collect())
        .unwrap_or_default()
}

fn reference(target: &str) -> Value {
    json!({"$ref": target})
}

#[test]
fn hosted_topics() {
    let doc = document(|e| {
        e.route("/ws/hub", HubConsumer).unwrap();
        e.route("/ws/relay", RelayConsumer).unwrap();
    });
    // A consumer without handlers of its own is only its topics.
    assert_eq!(
        keys(&doc["channels"]),
        ["hub", "hub_room_topic", "relay_room_topic"]
    );
    assert_eq!(
        doc["channels"]["hub_room_topic"],
        json!({
            "address": "/ws/hub",
            "title": "hub_room_topic",
            "description": "A room's stream.",
            "x-topic": {"name": "room_topic", "pattern": "room:{room_name}", "parameters": ["room_name"]},
            "messages": {
                "ping_message": {"$ref": "#/components/messages/ping_message"},
                "pong_message": {"$ref": "#/components/messages/pong_message"},
                "room_event": {"$ref": "#/components/messages/room_event"},
                "roster_message": {"$ref": "#/components/messages/roster_message"},
            },
        })
    );
    assert_eq!(doc["channels"]["hub"]["messages"].as_object().unwrap().len(), 2);
    assert_eq!(
        doc["operations"]["handle_passthrough_room_event"],
        json!({
            "action": "send",
            "channel": {"$ref": "#/channels/hub_room_topic"},
            "description": "Passthrough handler for RoomEvent",
            "summary": "",
            "messages": [{"$ref": "#/channels/hub_room_topic/messages/room_event"}],
        })
    );
    assert_eq!(
        doc["operations"]["hub_room_topic_emits"],
        json!({
            "action": "send",
            "channel": {"$ref": "#/channels/hub_room_topic"},
            "description": "",
            "summary": "Messages the server pushes",
            "messages": [{"$ref": "#/channels/hub_room_topic/messages/roster_message"}],
        })
    );
    // An event's input only travels between servers, so pushes are not correlated.
    assert_eq!(
        doc["components"]["messages"]["room_event"],
        json!({"payload": {"$ref": "#/components/schemas/RoomEvent"}})
    );
}

#[test]
fn dedicated_topic_route() {
    let doc = document(|e| {
        e.topic_route("/ws/room/{room_name}", RoomTopic).unwrap();
        let options = RouteOptions::new()
            .name("lobby")
            .description("The lobby")
            .tags(["rooms"]);
        e.topic_route_with("/ws/lobby/{room_name}/{seat}", RoomTopic, options)
            .unwrap();
    });
    assert_eq!(keys(&doc["channels"]), ["room_topic", "lobby"]);
    let room = &doc["channels"]["room_topic"];
    assert_eq!(
        keys(room),
        [
            "address",
            "title",
            "description",
            "parameters",
            "x-topic",
            "messages"
        ]
    );
    assert_eq!(room["address"], "/ws/room/{room_name}");
    assert_eq!(room["description"], "A room's stream.");
    assert_eq!(
        room["parameters"],
        json!({"room_name": {"description": "Path parameter for room_name (str)"}})
    );
    assert_eq!(
        room["x-topic"],
        json!({"name": "room_topic", "pattern": "room:{room_name}", "parameters": ["room_name"]})
    );

    let lobby = &doc["channels"]["lobby"];
    assert_eq!(lobby["title"], "lobby");
    assert_eq!(lobby["description"], "The lobby");
    assert_eq!(keys(&lobby["parameters"]), ["room_name", "seat"]);
    assert_eq!(lobby["tags"], json!([{"name": "rooms"}]));
    assert_eq!(
        doc["operations"]["lobby_emits"]["channel"],
        reference("#/channels/lobby")
    );
}

#[test]
fn duplicate_actions_take_the_consumer_name() {
    let doc = document(|e| {
        e.route("/ws/hub", HubConsumer).unwrap();
        e.route("/ws/secure", SecureConsumer).unwrap();
        e.route("/ws/relay", RelayConsumer).unwrap();
        e.topic_route("/ws/room/{room_name}", RoomTopic).unwrap();
    });
    assert_eq!(
        keys(&doc["operations"]),
        [
            "handle_ping",
            "room_topic_handle_ping",
            "handle_passthrough_room_event",
            "hub_room_topic_emits",
            "secure_handle_ping",
            // The same topic again: the channel's name tells them apart.
            "relay_room_topic_handle_ping",
            "room_topic_handle_passthrough_room_event",
            "relay_room_topic_emits",
            "room_topic_handle_ping2",
            "room_topic_handle_passthrough_room_event2",
            "room_topic_emits",
        ]
    );
    let operation = &doc["operations"]["relay_room_topic_handle_ping"];
    assert_eq!(operation["channel"], reference("#/channels/relay_room_topic"));
    assert_eq!(
        operation["messages"],
        json!([reference("#/channels/relay_room_topic/messages/ping_message")])
    );
    // Shared by every channel that lists it.
    assert_eq!(
        keys(&doc["components"]["messages"]),
        ["ping_message", "pong_message", "room_event", "roster_message"]
    );
}

#[test]
fn operations() {
    let doc = document(|e| {
        e.route("/ws/blog", BlogConsumer).unwrap();
    });
    // By name, as Python lists a consumer's methods.
    assert_eq!(
        keys(&doc["operations"]),
        ["handle_draft", "handle_nick", "handle_post", "handle_rename"]
    );
    assert_eq!(
        doc["operations"]["handle_post"],
        json!({
            "action": "receive",
            "channel": {"$ref": "#/channels/blog"},
            "description": "Publishes a post",
            "summary": "Publish",
            "tags": [{"name": "posts"}, {"name": "write"}],
            "messages": [{"$ref": "#/channels/blog/messages/post_message"}],
            "reply": {
                "channel": {"$ref": "#/channels/blog"},
                "messages": [{"$ref": "#/channels/blog/messages/posted_message"}],
            },
        })
    );
    assert_eq!(
        keys(&doc["operations"]["handle_post"]),
        [
            "action",
            "channel",
            "description",
            "summary",
            "tags",
            "messages",
            "reply"
        ]
    );
    assert!(doc["operations"]["handle_draft"].get("reply").is_none());

    let components = &doc["components"];
    assert_eq!(keys(components), ["messages", "schemas", "correlationIds"]);
    assert_eq!(
        components["messages"]["post_message"],
        json!({
            "payload": {"$ref": "#/components/schemas/PostMessage"},
            "correlationId": {"$ref": "#/components/correlationIds/ref"},
        })
    );
    assert_eq!(
        components["messages"]["posted_message"]["correlationId"],
        reference("#/components/correlationIds/ref")
    );
    assert_eq!(
        components["messages"]["draft_message"],
        json!({"payload": {"$ref": "#/components/schemas/DraftMessage"}})
    );
    assert_eq!(
        components["correlationIds"],
        json!({"ref": {
            "description": "A reply carries the `ref` of the request it answers.",
            "location": "$message.payload#/ref",
        }})
    );
}

#[test]
fn security_schemes() {
    let doc = document(|e| {
        e.route("/ws/secure", SecureConsumer).unwrap();
        e.route("/ws/hub", HubConsumer).unwrap();
    });
    assert_eq!(
        doc["components"]["securitySchemes"],
        json!({
            "header_x_api_key": {"type": "httpApiKey", "name": "X-Api-Key", "in": "header", "description": "The API key"},
            "query_token": {"type": "httpApiKey", "name": "token", "in": "query"},
            "cookie_session": {"type": "httpApiKey", "name": "session", "in": "cookie", "description": "The session cookie"},
        })
    );
    assert_eq!(
        doc["operations"]["handle_ping"]["security"],
        json!([
            {"$ref": "#/components/securitySchemes/header_x_api_key"},
            {"$ref": "#/components/securitySchemes/query_token"},
            {"$ref": "#/components/securitySchemes/cookie_session"},
        ])
    );
    // The handshake binding has no place for a cookie.
    assert_eq!(
        doc["channels"]["secure"]["bindings"],
        json!({"ws": {
            "query": {"type": "object", "properties": {"token": {"type": "string"}}},
            "headers": {"type": "object", "properties": {"X-Api-Key": {"type": "string", "description": "The API key"}}},
            "bindingVersion": "0.1.0",
        }})
    );
    assert!(doc["channels"]["hub"].get("bindings").is_none());
    assert!(doc["operations"]["hub_handle_ping"].get("security").is_none());
    assert_eq!(
        keys(&doc["components"]),
        ["messages", "schemas", "correlationIds", "securitySchemes"]
    );
}

#[test]
fn message_schemas() {
    let doc = document(|e| {
        e.route("/ws/blog", BlogConsumer).unwrap();
    });
    let schemas = &doc["components"]["schemas"];
    assert_eq!(
        schemas["PostMessage"],
        json!({
            "description": "Publish a post",
            "properties": {
                "action": {"const": "post", "default": "post", "title": "Action", "type": "string"},
                "payload": {"$ref": "#/components/schemas/PostPayload"},
            },
            "required": ["payload"],
            "title": "PostMessage",
            "type": "object",
        })
    );
    assert_eq!(
        keys(&schemas["PostMessage"]),
        ["description", "properties", "required", "title", "type"]
    );
    // An optional payload is nullable and may be left out.
    assert_eq!(
        schemas["DraftMessage"],
        json!({
            "properties": {
                "action": {"const": "draft", "default": "draft", "title": "Action", "type": "string"},
                "payload": {"anyOf": [{"$ref": "#/components/schemas/PostPayload"}, {"type": "null"}], "default": null},
            },
            "title": "DraftMessage",
            "type": "object",
        })
    );
    assert_eq!(
        schemas["PostedMessage"],
        json!({
            "properties": {
                "action": {"const": "posted", "default": "posted", "title": "Action", "type": "string"},
                "payload": {"default": null, "title": "Payload", "type": "null"},
            },
            "title": "PostedMessage",
            "type": "object",
        })
    );
    // A payload that is not a model is written in place, titled like any field.
    assert_eq!(
        schemas["RenameMessage"]["properties"]["payload"],
        json!({"title": "Payload", "type": "string"})
    );
    assert_eq!(schemas["RenameMessage"]["required"], json!(["payload"]));
    assert_eq!(
        schemas["NickMessage"]["properties"]["payload"],
        json!({"anyOf": [{"type": "string"}, {"type": "null"}], "default": null, "title": "Payload"})
    );
}

#[test]
fn payload_schemas() {
    let doc = document(|e| {
        e.route("/ws/blog", BlogConsumer).unwrap();
    });
    let schemas = &doc["components"]["schemas"];
    assert_eq!(
        keys(schemas),
        [
            "Author",
            "DraftMessage",
            "Mood",
            "NickMessage",
            "PostMessage",
            "PostPayload",
            "PostedMessage",
            "ProblemDetails",
            "RenameMessage",
            "ValidationFailure",
        ]
    );
    assert_eq!(
        schemas["Mood"],
        json!({"enum": ["calm", "very_happy"], "title": "Mood", "type": "string"})
    );
    assert_eq!(
        schemas["Author"],
        json!({
            "properties": {
                "name": {"title": "Name", "type": "string"},
                "mood": {"$ref": "#/components/schemas/Mood"},
            },
            "required": ["name", "mood"],
            "title": "Author",
            "type": "object",
        })
    );
    assert_eq!(
        schemas["PostPayload"],
        json!({
            "description": "What a client posts.",
            "properties": {
                "body": {"description": "The text of the post.", "title": "Body", "type": "string"},
                "author": {"$ref": "#/components/schemas/Author"},
                "editor": {"anyOf": [{"$ref": "#/components/schemas/Author"}, {"type": "null"}], "default": null},
                "nick_name": {"anyOf": [{"type": "string"}, {"type": "null"}], "default": null, "title": "Nick Name"},
                "likes": {"default": 0, "minimum": 0, "title": "Likes", "type": "integer"},
                "score": {"title": "Score", "type": "number"},
                "tags": {"items": {"type": "string"}, "title": "Tags", "type": "array"},
                "counts": {"additionalProperties": {"type": "integer"}, "title": "Counts", "type": "object"},
                "extra": {"default": null, "title": "Extra"},
            },
            "required": ["body", "author", "score", "tags", "counts"],
            "title": "PostPayload",
            "type": "object",
        })
    );
    // Fields as declared, keywords in Pydantic's alphabetical order.
    assert_eq!(
        keys(&schemas["PostPayload"]["properties"]),
        [
            "body",
            "author",
            "editor",
            "nick_name",
            "likes",
            "score",
            "tags",
            "counts",
            "extra"
        ]
    );
    assert_eq!(
        keys(&schemas["PostPayload"]["properties"]["nick_name"]),
        ["anyOf", "default", "title"]
    );
    assert_eq!(
        schemas["ProblemDetails"]["properties"]["errors"]["items"],
        reference("#/components/schemas/ValidationFailure")
    );
}

// A payload type named like a chanx error schema.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[schemars(rename = "ProblemDetails")]
struct Clash {
    inner: Option<Box<Clash>>,
}

#[derive(Debug, Clone, Message)]
#[message(action = "clash")]
struct ClashMessage {
    payload: Clash,
}

mod other {
    use super::*;

    /// Another message with the name of [`super::PostedMessage`].
    #[derive(Debug, Clone, Message)]
    #[message(action = "posted_elsewhere")]
    pub struct PostedMessage;
}

struct ClashConsumer;

#[chanx::consumer]
impl ClashConsumer {
    #[ws_handler]
    async fn handle_clash(
        &self,
        _ctx: &Context,
        _message: ClashMessage,
    ) -> chanx::Result<other::PostedMessage> {
        Ok(other::PostedMessage)
    }
}

#[test]
fn clashing_names() {
    let mount = |e: &Engine| {
        e.route("/ws/blog", BlogConsumer).unwrap();
        e.route("/ws/clash", ClashConsumer).unwrap();
    };
    let doc = document(mount);
    let schemas = &doc["components"]["schemas"];
    assert_eq!(
        schemas["ProblemDetails"]["required"],
        json!(["type", "title", "detail"])
    );
    assert_eq!(
        schemas["ClashMessage"]["properties"]["payload"],
        reference("#/components/schemas/ProblemDetailsPayload")
    );
    assert_eq!(
        schemas["ProblemDetailsPayload"],
        json!({
            "properties": {
                "inner": {"anyOf": [{"$ref": "#/components/schemas/ProblemDetailsPayload"}, {"type": "null"}], "default": null},
            },
            "title": "ProblemDetailsPayload",
            "type": "object",
        })
    );
    // The second message of a name takes its consumer's, as in Python.
    assert_eq!(
        schemas["ClashPostedMessage"]["properties"]["action"]["const"],
        "posted_elsewhere"
    );
    assert_eq!(
        doc["operations"]["handle_clash"]["reply"]["messages"],
        json!([reference("#/channels/clash/messages/clash_posted_message")])
    );
    assert_eq!(
        doc["components"]["messages"]["clash_posted_message"]["payload"],
        reference("#/components/schemas/ClashPostedMessage")
    );

    // Pydantic's error payloads are not documented, so the name is free.
    let engine = Engine::builder().error_format(ErrorFormat::Pydantic).build();
    mount(&engine);
    let doc = AsyncApi::new(&engine, Info::default()).document();
    let schemas = &doc["components"]["schemas"];
    assert_eq!(keys(&schemas["ProblemDetails"]["properties"]), ["inner"]);
    assert!(schemas.get("ValidationFailure").is_none());
}

#[test]
fn info_and_servers() {
    let engine = Engine::new();
    engine.route("/ws/hub", HubConsumer).unwrap();
    let doc = AsyncApi::new(&engine, Info::default()).document();
    assert_eq!(
        keys(&doc),
        [
            "asyncapi",
            "info",
            "servers",
            "channels",
            "operations",
            "components"
        ]
    );
    assert_eq!(doc["asyncapi"], "3.0.0");
    assert_eq!(
        doc["info"],
        json!({"title": "AsyncAPI Documentation", "version": "1.0.0"})
    );
    assert_eq!(
        doc["servers"],
        json!({"development": {"host": "localhost:8000", "protocol": "ws"}})
    );

    let info = Info::new("Blog", "2.1.0")
        .description("The blog's sockets")
        .server(Server::new("production", "api.example.com", "wss").description("Live"))
        .server(Server::new("local", "localhost:3000", "ws"));
    let doc = AsyncApi::new(&engine, info).document();
    assert_eq!(
        doc["info"],
        json!({"title": "Blog", "version": "2.1.0", "description": "The blog's sockets"})
    );
    assert_eq!(
        doc["servers"],
        json!({
            "production": {"host": "api.example.com", "protocol": "wss", "description": "Live"},
            "local": {"host": "localhost:3000", "protocol": "ws"},
        })
    );
    assert_eq!(keys(&doc["servers"]), ["production", "local"]);
}

#[test]
fn camelized() {
    let engine = Engine::new();
    engine.route("/ws/blog", BlogConsumer).unwrap();
    engine.route("/ws/hub", HubConsumer).unwrap();
    let doc = AsyncApi::new(&engine, Info::default().camelize(true)).document();
    assert_eq!(keys(&doc["channels"]), ["blog", "hub", "hubRoomTopic"]);
    assert_eq!(
        doc["channels"]["hubRoomTopic"]["messages"]["pingMessage"],
        reference("#/components/messages/pingMessage")
    );
    let operation = &doc["operations"]["roomTopicHandlePing"];
    assert_eq!(operation["channel"], reference("#/channels/hubRoomTopic"));
    assert_eq!(
        operation["reply"]["messages"],
        json!([reference("#/channels/hubRoomTopic/messages/pongMessage")])
    );
    assert_eq!(
        doc["components"]["messages"]["postMessage"]["payload"],
        reference("#/components/schemas/PostMessage")
    );
    let payload = &doc["components"]["schemas"]["PostPayload"];
    assert_eq!(payload["properties"]["nickName"]["title"], "Nick Name");
    assert_eq!(
        payload["properties"]["editor"]["anyOf"][0],
        reference("#/components/schemas/Author")
    );
    assert_eq!(
        doc["components"]["schemas"]["ValidationFailure"]["required"],
        json!(["keyword", "pointer", "detail"])
    );
}

#[test]
fn formats() {
    let engine = Engine::new();
    engine.route("/ws/hub", HubConsumer).unwrap();
    let docs = AsyncApi::new(&engine, Info::new("Hub <docs>", "1.0.0"));
    assert_eq!(
        serde_json::from_str::<Value>(&docs.json()).unwrap(),
        docs.document()
    );

    let yaml = docs.yaml();
    assert!(
        yaml.starts_with("asyncapi: \"3.0.0\"\ninfo:\n  title: Hub <docs>\n  version: \"1.0.0\"\nservers:\n")
    );
    assert!(yaml.contains("\n        $ref: \"#/components/messages/ping_message\"\n"));
    assert!(yaml.contains("\n      - room_name\n"));

    let html = docs.html("/asyncapi.json?a=\"</script>");
    assert!(html.contains("<title>Hub &lt;docs&gt;</title>"));
    assert!(html.contains(r#"url: "/asyncapi.json?a=\"<\/script>","#));
    assert!(html.contains("@asyncapi/react-component@3.2.2/browser/standalone/index.js"));
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
struct Paging {
    page: u32,
    size: u32,
}

#[derive(Message)]
#[message(action = "list")]
struct ListMessage {
    #[message(default)]
    payload: Paging,
}

#[test]
fn declared_security_schemes_and_default_payloads() {
    let engine = Engine::new();
    let consumer = chanx::ConsumerBuilder::new("ListConsumer")
        .credentials([chanx::Credential::query("token", "A token")])
        .on(|_: Context, _: ListMessage| async { Ok::<_, chanx::Error>(()) });
    engine.route("/ws/list", consumer).unwrap();
    let info = Info::new("Lists", "1.0.0")
        .security_scheme("oauth", json!({"type": "oauth2", "flows": {}}))
        .security_scheme(
            "query_token",
            json!({"type": "httpApiKey", "name": "token", "in": "query", "description": "Declared"}),
        );
    let document = AsyncApi::new(&engine, info).document();
    let schemes = &document["components"]["securitySchemes"];
    assert_eq!(schemes["oauth"]["type"], "oauth2");
    assert_eq!(
        schemes["query_token"]["description"], "Declared",
        "a declared scheme wins"
    );
    let payload = &document["components"]["schemas"]["ListMessage"]["properties"]["payload"];
    assert_eq!(payload["default"], json!({"page": 0, "size": 0}));
    assert!(
        document["components"]["schemas"]["ListMessage"]
            .get("required")
            .is_none_or(|r| !r.as_array().unwrap().contains(&json!("payload")))
    );
}
