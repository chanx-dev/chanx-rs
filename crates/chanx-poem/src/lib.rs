//! Mounts chanx consumers on a [poem] route. Routes live in poem's router, so
//! its middleware, nesting and error handling apply to the handshake as to any
//! HTTP request.
//! The first subprotocol a client offers that the route accepts is echoed in the
//! handshake response.
//!
//! ```no_run
//! use chanx::asyncapi::{AsyncApi, Info};
//! use chanx::Engine;
//! use poem::listener::TcpListener;
//!
//! # async fn run() -> std::io::Result<()> {
//! let engine = Engine::new();
//! // engine.route("/ws/chat/{room}", ChatConsumer)?;
//! let app = chanx_poem::mount(poem::Route::new(), &engine);
//! let app = chanx_poem::mount_docs(app, AsyncApi::new(&engine, Info::default()), "/asyncapi");
//! let shutdown = async move {
//!     let _ = tokio::signal::ctrl_c().await;
//!     engine.shutdown().await;
//! };
//! poem::Server::new(TcpListener::bind("127.0.0.1:8000"))
//!     .run_with_graceful_shutdown(app, shutdown, None)
//!     .await
//! # }
//! ```

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chanx::asyncapi::AsyncApi;
use chanx::protocol::colon_path;
use chanx::{Engine, Incoming, Params, Query, Request, Route, Transport, TransportError};
use futures_util::{SinkExt, StreamExt};
use poem::http::header::SEC_WEBSOCKET_PROTOCOL;
use poem::http::{HeaderValue, StatusCode};
use poem::web::Html;
use poem::web::websocket::{Message, WebSocket, WebSocketConfig, WebSocketStream};
use poem::{FromRequest, IntoResponse, Response, endpoint, get};

/// Adds one GET route per mounted consumer to app, "/ws/chat/{room}" as
/// poem's "/ws/chat/:room". Middleware added around the result runs before
/// the upgrade.
///
/// Values middleware stores in the request's extensions reach
/// [`chanx::Request::extension`]. The client IP is poem's remote address.
pub fn mount(app: poem::Route, engine: &Engine) -> poem::Route {
    engine.routes().into_iter().fold(app, |app, route| {
        let engine = engine.clone();
        let path = colon_path(route.path());
        let upgrade = move |request: poem::Request| upgrade(engine.clone(), route.clone(), request);
        app.at(path, get(endpoint::make(upgrade)))
    })
}

async fn upgrade(engine: Engine, route: Arc<Route>, http: poem::Request) -> poem::Result<Response> {
    let ws = WebSocket::from_request_without_body(&http).await?;
    let params: Params = route
        .param_names()
        .into_iter()
        .filter_map(|name| {
            let value = http.raw_path_param(&name)?.to_string();
            Some((name, value))
        })
        .collect();
    let mut request = Request::new(http.original_uri().path())
        .with_params(params)
        .with_query(Query::parse(http.uri().query().unwrap_or_default()))
        .with_headers(http.headers().clone());
    request.extensions = http.extensions().clone();
    request.client_ip = http
        .remote_addr()
        .as_socket_addr()
        .map(|addr| addr.ip().to_string());
    let request = Arc::new(request);
    if let Err(err) = engine.preflight(&route, &request).await {
        let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        return Ok(Response::builder()
            .status(status)
            .content_type("application/json")
            .body(err.body()));
    }
    let max = engine.config().max_frame_size;
    let config = WebSocketConfig::default()
        .max_message_size(max)
        .max_frame_size(max);
    let config = match engine.config().read_buffer_size {
        Some(size) => config.read_buffer_size(size),
        None => config,
    };
    let protocol = route.select_subprotocol(&request);
    let upgraded = ws.config(config).on_upgrade(move |socket| async move {
        engine.serve(&route, PoemTransport(socket), request).await;
    });
    let mut response = upgraded.into_response();
    // Not `WebSocket::protocols`: poem reads only the first Sec-WebSocket-Protocol
    // header line, chanx all of them.
    if let Some(protocol) = protocol.and_then(|protocol| HeaderValue::from_str(&protocol).ok()) {
        response.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, protocol);
    }
    Ok(response)
}

/// Adds the AsyncAPI page to app at path, the JSON document at `{path}.json`
/// and YAML at `{path}.yaml`.
pub fn mount_docs(app: poem::Route, docs: AsyncApi, path: &str) -> poem::Route {
    let json_url = format!("{path}.json");
    let (html, json, yaml) = (docs.clone(), docs.clone(), docs);
    let page_url = json_url.clone();
    app.at(
        path,
        get(endpoint::make_sync(move |_| Html(html.html(&page_url)))),
    )
    .at(
        json_url,
        get(endpoint::make_sync(move |_| {
            json.json().with_content_type("application/json")
        })),
    )
    .at(
        format!("{path}.yaml"),
        get(endpoint::make_sync(move |_| {
            yaml.yaml().with_content_type("application/yaml")
        })),
    )
}

/// A poem WebSocket as a chanx transport, for serving an engine from a
/// hand-written upgrade handler.
pub struct PoemTransport(pub WebSocketStream);

#[async_trait]
impl Transport for PoemTransport {
    async fn recv(&mut self) -> Result<Incoming, TransportError> {
        loop {
            match self.0.next().await {
                Some(Ok(Message::Text(text))) => return Ok(Incoming::Text(text)),
                Some(Ok(Message::Binary(data))) => return Ok(Incoming::Binary(data)),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                Some(Ok(Message::Close(Some((code, reason))))) => {
                    return Err(TransportError::Closed {
                        code: code.into(),
                        reason,
                    });
                }
                Some(Ok(Message::Close(None))) => return Err(TransportError::closed_without_status()),
                Some(Err(err)) => return Err(TransportError::Io(err.to_string())),
                None => {
                    return Err(TransportError::Closed {
                        code: 1006,
                        reason: String::new(),
                    });
                }
            }
        }
    }

    async fn send(&mut self, text: String) -> Result<(), TransportError> {
        self.0
            .send(Message::Text(text))
            .await
            .map_err(|err| TransportError::Io(err.to_string()))
    }

    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError> {
        let sent = self.0.send(Message::close_with(code, reason)).await;
        // Wait for the peer's close, so the socket is not reset under its frame.
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(Ok(_)) = self.0.next().await {}
        })
        .await;
        sent.map_err(|err| TransportError::Io(err.to_string()))
    }
}
