//! The suite every framework adapter passes. An adapter's test mounts
//! [`engine`] on its framework, listens on a local port and calls [`run`].
//!
//! The adapter's app must also:
//!
//! - serve the docs of [`docs`] at `/asyncapi`;
//! - run a middleware on `/ws/mw` that stores [`MwUser`] from the `x-user`
//!   header in the request's extensions (skip with [`Options::middleware`]);
//! - report the peer address as the client IP (skip with [`Options::client_ip`]).

use std::time::Duration;

use chanx::asyncapi::{AsyncApi, Info};
use chanx::{AuthError, Conn, Context, Engine, Message, PingMessage, PongMessage, Request, RouteOptions};
use futures_util::{SinkExt, StreamExt};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{self, Message as WsMessage};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

/// What the `/ws/mw` middleware stores for `user_from_extension`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MwUser(pub String);

#[derive(Debug, Clone, Message)]
#[message(action = "whoami")]
pub struct WhoAmI;

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct IdentityPayload {
    pub room: String,
    pub q: Option<String>,
    pub header: Option<String>,
    pub cookie: Option<String>,
    pub client_ip: Option<String>,
    pub user: Option<String>,
}

#[derive(Debug, Clone, Message)]
#[message(action = "identity")]
pub struct Identity {
    pub payload: IdentityPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct TextPayload {
    pub text: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "say")]
pub struct Say {
    pub payload: TextPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "said")]
pub struct Said {
    pub payload: TextPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "notice_event")]
pub struct NoticeEvent {
    pub payload: TextPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "notice")]
pub struct Notice {
    pub payload: TextPayload,
}

fn identity(ctx: &Context) -> Identity {
    let request = ctx.conn().request();
    Identity {
        payload: IdentityPayload {
            room: ctx.conn().param("room").to_string(),
            q: request.query.get("q").map(str::to_string),
            header: request.header("x-test").map(str::to_string),
            cookie: request.cookie("session"),
            client_ip: request.client_ip.clone(),
            user: ctx.user::<MwUser>().map(|u| u.0.clone()),
        },
    }
}

pub struct RoomConsumer;

#[chanx::consumer]
impl RoomConsumer {
    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("adapter.{}", conn.param("room"))]
    }

    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }

    #[ws_handler]
    async fn whoami(&self, ctx: &Context, _message: WhoAmI) -> chanx::Result<Identity> {
        Ok(identity(ctx))
    }

    #[ws_handler(replies(Said))]
    async fn say(&self, ctx: &Context, message: Say) -> chanx::Result<()> {
        ctx.broadcast(Said {
            payload: message.payload,
        })
        .exclude_self()
        .await
    }

    #[event_handler]
    async fn notice(&self, _ctx: &Context, event: NoticeEvent) -> chanx::Result<Notice> {
        Ok(Notice {
            payload: event.payload,
        })
    }
}

pub struct SecureConsumer;

#[chanx::consumer]
impl SecureConsumer {
    #[authenticate]
    async fn authenticate(&self, _ctx: &Context, request: &Request) -> Result<MwUser, AuthError> {
        match chanx::auth::require_token(request)?.as_str() {
            "good" => Ok(MwUser("token-user".into())),
            "banned" => Err(AuthError::forbidden("Banned")),
            _ => Err(AuthError::unauthenticated("Invalid token.")),
        }
    }

    #[ws_handler]
    async fn whoami(&self, ctx: &Context, _message: WhoAmI) -> chanx::Result<Identity> {
        Ok(identity(ctx))
    }
}

pub struct MwConsumer;

#[chanx::consumer]
impl MwConsumer {
    #[ws_handler]
    async fn whoami(&self, ctx: &Context, _message: WhoAmI) -> chanx::Result<Identity> {
        Ok(identity(ctx))
    }
}

#[derive(Default)]
pub struct FeedTopic;

#[chanx::topic(pattern = "feed:{name}", passthrough(Notice))]
impl FeedTopic {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

/// The engine every adapter mounts.
pub fn engine() -> Engine {
    let engine = Engine::builder().max_frame_size(Some(MAX_FRAME)).build();
    let mount = || -> chanx::Result<()> {
        engine.route("/ws/room/{room}", RoomConsumer)?;
        // Authenticates after the upgrade: an authentication message, then a close.
        engine.route_with(
            "/ws/secure",
            SecureConsumer,
            RouteOptions::new().subprotocols(["bearer"]),
        )?;
        engine.route_with(
            "/ws/guarded",
            SecureConsumer,
            RouteOptions::new().reject_before_upgrade(true),
        )?;
        engine.route_with(
            "/ws/mw",
            MwConsumer,
            RouteOptions::new().user_from_extension::<MwUser>(),
        )?;
        engine.topic_route("/ws/feed/{name}", FeedTopic)?;
        Ok(())
    };
    mount().expect("the adapter suite mounts");
    engine
}

/// The docs the adapter serves at `/asyncapi`.
pub fn docs(engine: &Engine) -> AsyncApi {
    AsyncApi::new(engine, Info::new("Adapter suite", "1.0.0"))
}

/// What the suite checks beyond the basics.
#[derive(Debug, Clone, Copy)]
pub struct Options {
    /// The app has the `/ws/mw` middleware.
    pub middleware: bool,
    /// The adapter knows the peer address.
    pub client_ip: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            middleware: true,
            client_ip: true,
        }
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

const WAIT: Duration = Duration::from_secs(3);

/// Small, so the suite can send a frame beyond it.
const MAX_FRAME: usize = 64 * 1024;

async fn open(addr: &str, path: &str, headers: &[(&str, &str)]) -> Result<Socket, tungstenite::Error> {
    let mut request = format!("ws://{addr}{path}").into_client_request()?;
    for (name, value) in headers {
        let name: tungstenite::http::HeaderName = name.parse().expect("header name");
        request
            .headers_mut()
            .insert(name, value.parse().expect("header value"));
    }
    connect_async(request).await.map(|(socket, _)| socket)
}

async fn send(socket: &mut Socket, frame: Value) {
    socket
        .send(WsMessage::Text(frame.to_string().into()))
        .await
        .expect("frame sent");
}

/// The next JSON frame, or the close code.
async fn next(socket: &mut Socket) -> Result<Value, u16> {
    loop {
        let message = tokio::time::timeout(WAIT, socket.next())
            .await
            .expect("a frame in time");
        match message {
            Some(Ok(WsMessage::Text(text))) => {
                return Ok(serde_json::from_str(text.as_str()).expect("JSON frame"));
            }
            Some(Ok(WsMessage::Close(frame))) => return Err(frame.map_or(1005, |f| u16::from(f.code))),
            Some(Ok(_)) => {}
            Some(Err(_)) | None => return Err(1006),
        }
    }
}

async fn frame(socket: &mut Socket) -> Value {
    next(socket).await.expect("a frame, not a close")
}

async fn quiet(socket: &mut Socket) {
    let got = tokio::time::timeout(Duration::from_millis(150), socket.next()).await;
    assert!(got.is_err(), "expected no frame, got {got:?}");
}

/// A plain HTTP GET: status and body.
async fn http_get(addr: &str, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("http connect");
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.expect("http request");
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(WAIT, stream.read_to_end(&mut raw)).await;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body)
}

fn handshake_status(result: Result<Socket, tungstenite::Error>) -> u16 {
    match result {
        Err(tungstenite::Error::Http(response)) => response.status().as_u16(),
        Ok(_) => panic!("the handshake was accepted"),
        Err(other) => panic!("the handshake failed without an HTTP status: {other}"),
    }
}

/// Runs every check against the app listening on addr ("127.0.0.1:port"),
/// then shuts the engine down. Panics on the first failed check.
pub async fn run(addr: &str, engine: &Engine, options: Options) {
    // Replies echo the ref; path params, query, headers and cookies reach the consumer.
    let mut a = open(
        addr,
        "/ws/room/lobby?q=hello%20there",
        &[("x-test", "yes"), ("cookie", "session=abc")],
    )
    .await
    .expect("connect to /ws/room/lobby");
    send(&mut a, json!({"action": "ping", "ref": "1"})).await;
    assert_eq!(
        frame(&mut a).await,
        json!({"action": "pong", "payload": null, "version": 1, "ref": "1"})
    );
    send(&mut a, json!({"action": "whoami"})).await;
    let me = frame(&mut a).await;
    assert_eq!(me["payload"]["room"], "lobby", "path parameter");
    assert_eq!(me["payload"]["q"], "hello there", "query parameter");
    assert_eq!(me["payload"]["header"], "yes", "header");
    assert_eq!(me["payload"]["cookie"], "abc", "cookie");
    if options.client_ip {
        assert_eq!(me["payload"]["client_ip"], "127.0.0.1", "client IP");
    }

    // Malformed frames are answered and the connection kept.
    a.send(WsMessage::Text("not json".into()))
        .await
        .expect("text sent");
    assert_eq!(
        frame(&mut a).await["payload"]["type"],
        "https://chanx.dev/errors/invalid-json"
    );
    a.send(WsMessage::Binary(vec![1, 2].into()))
        .await
        .expect("binary sent");
    assert_eq!(
        frame(&mut a).await["payload"]["detail"],
        "Invalid JSON: binary frames are not supported"
    );

    // Groups and events across connections.
    let mut b = open(addr, "/ws/room/lobby", &[])
        .await
        .expect("second connection");
    let mut c = open(addr, "/ws/room/other", &[]).await.expect("third connection");
    send(&mut b, json!({"action": "ping"})).await;
    frame(&mut b).await;
    send(&mut c, json!({"action": "ping"})).await;
    frame(&mut c).await;
    send(&mut a, json!({"action": "say", "payload": {"text": "hi"}})).await;
    assert_eq!(
        frame(&mut b).await,
        json!({"action": "said", "payload": {"text": "hi"}})
    );
    quiet(&mut a).await;
    quiet(&mut c).await;
    let event = NoticeEvent {
        payload: TextPayload {
            text: "deploy".into(),
        },
    };
    engine
        .publisher()
        .broadcast_event(event, ["adapter.lobby"])
        .await
        .expect("event published");
    for socket in [&mut a, &mut b] {
        assert_eq!(
            frame(socket).await,
            json!({"action": "notice", "payload": {"text": "deploy"}})
        );
    }
    quiet(&mut c).await;

    // A dedicated topic route subscribes on connect and receives broadcasts.
    let mut feed = open(addr, "/ws/feed/news", &[]).await.expect("topic route");
    assert_eq!(
        frame(&mut feed).await,
        json!({"action": "subscribed", "payload": null, "version": 1, "topic": "feed:news"})
    );
    let notice = Notice {
        payload: TextPayload { text: "fresh".into() },
    };
    engine
        .publisher()
        .broadcast_topic::<FeedTopic>("feed:news", notice)
        .seq(3)
        .await
        .expect("topic broadcast");
    assert_eq!(
        frame(&mut feed).await,
        json!({"action": "notice", "payload": {"text": "fresh"}, "version": 1, "topic": "feed:news", "seq": 3})
    );

    // Authentication after the upgrade: the message, then a close code.
    let mut ok = open(addr, "/ws/secure?token=good", &[])
        .await
        .expect("authenticated connection");
    assert_eq!(
        frame(&mut ok).await,
        json!({"action": "authentication", "payload": {"status_code": 200, "status_text": "OK", "data": null}})
    );
    send(&mut ok, json!({"action": "whoami"})).await;
    assert_eq!(frame(&mut ok).await["payload"]["user"], "token-user");
    let mut bearer = open(addr, "/ws/secure", &[("authorization", "Bearer banned")])
        .await
        .expect("upgraded");
    assert_eq!(frame(&mut bearer).await["payload"]["status_code"], 403);
    assert_eq!(
        next(&mut bearer).await,
        Err(4403),
        "close code of a forbidden connection"
    );
    let mut anonymous = open(addr, "/ws/secure", &[]).await.expect("upgraded");
    assert_eq!(
        frame(&mut anonymous).await["payload"]["status_text"],
        "Authentication credentials were not provided."
    );
    assert_eq!(next(&mut anonymous).await, Err(4401));

    // Authentication before the upgrade: an HTTP status, no socket.
    assert_eq!(
        handshake_status(open(addr, "/ws/guarded?token=bad", &[]).await),
        401
    );
    assert_eq!(
        handshake_status(open(addr, "/ws/guarded?token=banned", &[]).await),
        403
    );
    let mut guarded = open(addr, "/ws/guarded?token=good", &[])
        .await
        .expect("guarded connection");
    assert_eq!(frame(&mut guarded).await["payload"]["status_code"], 200);

    // A token offered as a subprotocol: the accepted one is echoed, as a browser requires.
    let mut request = format!("ws://{addr}/ws/secure")
        .into_client_request()
        .expect("request");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        "bearer, good".parse().expect("header value"),
    );
    let (mut sub, response) = connect_async(request).await.expect("subprotocol handshake");
    assert_eq!(
        response
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("bearer"),
        "the selected subprotocol"
    );
    assert_eq!(frame(&mut sub).await["payload"]["status_code"], 200);

    // A path parameter arrives percent-decoded, as ASGI's path is.
    let mut encoded = open(addr, "/ws/room/a%2Db", &[])
        .await
        .expect("connect to /ws/room/a%2Db");
    send(&mut encoded, json!({"action": "whoami"})).await;
    assert_eq!(
        frame(&mut encoded).await["payload"]["room"],
        "a-b",
        "decoded path parameter"
    );

    // A frame beyond max_frame_size closes with 1009.
    let mut big = open(addr, "/ws/room/big", &[])
        .await
        .expect("connect to /ws/room/big");
    big.send(WsMessage::Text("x".repeat(2 * MAX_FRAME).into()))
        .await
        .expect("big frame sent");
    assert_eq!(
        next(&mut big).await,
        Err(1009),
        "close code for a frame too large"
    );

    // A user set by framework middleware.
    if options.middleware {
        let mut mw = open(addr, "/ws/mw", &[("x-user", "ann")])
            .await
            .expect("middleware connection");
        assert_eq!(frame(&mut mw).await["payload"]["status_code"], 200);
        send(&mut mw, json!({"action": "whoami"})).await;
        assert_eq!(frame(&mut mw).await["payload"]["user"], "ann");
        let mut nobody = open(addr, "/ws/mw", &[]).await.expect("upgraded");
        assert_eq!(frame(&mut nobody).await["payload"]["status_code"], 401);
        assert_eq!(next(&mut nobody).await, Err(4401));
    }

    // Unknown paths are the framework's 404; docs are routes too.
    assert_eq!(handshake_status(open(addr, "/ws/nowhere", &[]).await), 404);
    let (status, body) = http_get(addr, "/asyncapi.json").await;
    assert_eq!(status, 200, "GET /asyncapi.json");
    assert!(body.contains("\"asyncapi\""), "the JSON document: {body}");
    let (status, body) = http_get(addr, "/asyncapi.yaml").await;
    assert_eq!(status, 200, "GET /asyncapi.yaml");
    assert!(body.contains("asyncapi"), "the YAML document: {body}");
    let (status, body) = http_get(addr, "/asyncapi").await;
    assert_eq!(status, 200, "GET /asyncapi");
    assert!(
        body.to_lowercase().contains("<!doctype html") || body.contains("<html"),
        "the HTML page"
    );

    // Shutdown closes every socket with 1001 and waits for the cleanup.
    assert!(engine.connection_count() >= 5, "connections are tracked");
    assert!(
        engine.shutdown_timeout(Duration::from_secs(5)).await,
        "shutdown finished"
    );
    assert_eq!(next(&mut a).await, Err(1001), "close code at shutdown");
    assert_eq!(next(&mut feed).await, Err(1001));
    assert_eq!(engine.connection_count(), 0);
}
