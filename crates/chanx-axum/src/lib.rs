//! Mounts chanx consumers on an [axum] router. Routes live in axum's router,
//! so its middleware, extractors, nesting and fallbacks apply to the handshake
//! as to any HTTP request.
//!
//! ```no_run
//! use chanx::asyncapi::{AsyncApi, Info};
//! use chanx::Engine;
//!
//! # async fn run() -> std::io::Result<()> {
//! let engine = Engine::new();
//! // engine.route("/ws/chat/{room}", ChatConsumer)?;
//! let app = axum::Router::new()
//!     .merge(chanx_axum::router(&engine))
//!     .merge(chanx_axum::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"));
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
//! axum::serve(listener, app.into_make_service_with_connect_info::<std::net::SocketAddr>())
//!     .with_graceful_shutdown(async move {
//!         let _ = tokio::signal::ctrl_c().await;
//!         // axum does not track upgraded sockets, so the engine closes them.
//!         engine.shutdown().await;
//!     })
//!     .await
//! # }
//! ```

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, OriginalUri, RawPathParams, Request as HttpRequest};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use chanx::asyncapi::AsyncApi;
use chanx::{Engine, Incoming, Params, Request, Route, Transport, TransportError};

/// A router with one GET route per mounted consumer. Merge or nest it; layers
/// added around it run before the upgrade.
///
/// Values middleware stores in the request's extensions reach
/// [`chanx::Request::extension`]. The client IP is read from
/// `ConnectInfo<SocketAddr>` when the app is served with it.
pub fn router<S>(engine: &Engine) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let mut router = Router::new();
    for route in engine.routes() {
        let engine = engine.clone();
        let path = route.path().to_string();
        router = router.route(
            &path,
            get(
                move |params: RawPathParams, ws: WebSocketUpgrade, request: HttpRequest| {
                    upgrade(engine.clone(), route.clone(), params, ws, request)
                },
            ),
        );
    }
    router
}

async fn upgrade(
    engine: Engine,
    route: Arc<Route>,
    params: RawPathParams,
    ws: WebSocketUpgrade,
    request: HttpRequest,
) -> Response {
    let (parts, _) = request.into_parts();
    let params: Params = params.iter().collect();
    let mut request = Request::from_parts(&parts, params);
    // Under `nest`, axum hands the handler the path without the prefix.
    if let Some(OriginalUri(uri)) = parts.extensions.get::<OriginalUri>() {
        request.path = uri.path().to_string();
    }
    if let Some(ConnectInfo(addr)) = parts.extensions.get::<ConnectInfo<SocketAddr>>() {
        request.client_ip = Some(addr.ip().to_string());
    }
    let request = Arc::new(request);
    if let Err(err) = engine.preflight(&route, &request).await {
        let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        return (status, [(header::CONTENT_TYPE, "application/json")], err.body()).into_response();
    }
    let ws = match engine.config().max_frame_size {
        Some(max) => ws.max_message_size(max).max_frame_size(max),
        None => ws.max_message_size(usize::MAX).max_frame_size(usize::MAX),
    };
    let ws = match engine.config().read_buffer_size {
        Some(size) => ws.read_buffer_size(size),
        None => ws,
    };
    let ws = match route.select_subprotocol(&request) {
        Some(protocol) => ws.protocols([protocol]),
        None => ws,
    };
    ws.on_upgrade(move |socket| async move {
        engine.serve(&route, AxumTransport(socket), request).await;
    })
}

/// Serves the AsyncAPI page at path, the JSON document at `{path}.json` and
/// YAML at `{path}.yaml`.
pub fn docs<S>(docs: AsyncApi, path: &str) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let json_url = format!("{path}.json");
    let (html, json, yaml) = (docs.clone(), docs.clone(), docs);
    let page_url = json_url.clone();
    Router::new()
        .route(path, get(move || async move { Html(html.html(&page_url)) }))
        .route(
            &json_url,
            get(move || async move { ([(header::CONTENT_TYPE, "application/json")], json.json()) }),
        )
        .route(
            &format!("{path}.yaml"),
            get(move || async move { ([(header::CONTENT_TYPE, "application/yaml")], yaml.yaml()) }),
        )
}

/// An axum WebSocket as a chanx transport, for serving an engine from a
/// hand-written upgrade handler.
pub struct AxumTransport(pub WebSocket);

#[async_trait]
impl Transport for AxumTransport {
    async fn recv(&mut self) -> Result<Incoming, TransportError> {
        loop {
            match self.0.recv().await {
                Some(Ok(Message::Text(text))) => return Ok(Incoming::Text(text.as_str().to_owned())),
                Some(Ok(Message::Binary(data))) => return Ok(Incoming::Binary(data.to_vec())),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                Some(Ok(Message::Close(Some(frame)))) => {
                    return Err(TransportError::Closed {
                        code: frame.code,
                        reason: frame.reason.as_str().to_owned(),
                    });
                }
                Some(Ok(Message::Close(None))) => return Err(TransportError::closed_without_status()),
                Some(Err(err)) => return Err(TransportError::read(err)),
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
            .send(Message::Text(text.into()))
            .await
            .map_err(|err| TransportError::Io(err.to_string()))
    }

    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError> {
        let frame = CloseFrame {
            code,
            reason: reason.into(),
        };
        let sent = self.0.send(Message::Close(Some(frame))).await;
        // Wait for the peer's close, so the socket is not reset under its frame.
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(Ok(_)) = self.0.recv().await {}
        })
        .await;
        sent.map_err(|err| TransportError::Io(err.to_string()))
    }
}

/// Compiles the README's quick start.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct ReadmeDoctests;
