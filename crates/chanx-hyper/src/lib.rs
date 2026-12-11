//! Serves chanx consumers on [hyper] alone, for apps without a web framework.
//! The service answers the engine's WebSocket routes, the AsyncAPI docs when
//! configured, and 404 for everything else. HTTP/1 only.
//! The first subprotocol a client offers that the route accepts is echoed in the
//! handshake response.
//!
//! ```no_run
//! use chanx::asyncapi::{AsyncApi, Info};
//! use chanx::Engine;
//!
//! # async fn run() -> std::io::Result<()> {
//! let engine = Engine::new();
//! // engine.route("/ws/chat/{room}", ChatConsumer)?;
//! let service = chanx_hyper::service(&engine)
//!     .docs(AsyncApi::new(&engine, Info::default()), "/asyncapi");
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
//! chanx_hyper::serve(listener, service, async {
//!     let _ = tokio::signal::ctrl_c().await;
//! })
//! .await;
//! # Ok(())
//! # }
//! ```

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chanx::asyncapi::AsyncApi;
use chanx::{Engine, Incoming, Request, Transport, TransportError};
use futures_util::{SinkExt, StreamExt};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::{
    CONNECTION, CONTENT_TYPE, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_PROTOCOL, UPGRADE,
};
use hyper::http::HeaderValue;
use hyper::http::request::Parts;
use hyper::server::conn::http1;
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper::{Method, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, WebSocketConfig};

type MapRequest = Arc<dyn Fn(&mut Parts) + Send + Sync>;

/// A hyper service for the engine's routes, matched with [`Engine::lookup`].
pub fn service(engine: &Engine) -> ChanxService {
    ChanxService {
        engine: engine.clone(),
        docs: None,
        map_request: None,
        remote_addr: None,
    }
}

/// What [`service`] returns: a [`hyper::service::Service`] for requests of
/// any body type. Cheap to clone, one clone per connection.
#[derive(Clone)]
pub struct ChanxService {
    engine: Engine,
    docs: Option<Arc<(AsyncApi, String)>>,
    map_request: Option<MapRequest>,
    remote_addr: Option<SocketAddr>,
}

impl ChanxService {
    /// Serves the AsyncAPI page at path, the JSON document at `{path}.json`
    /// and YAML at `{path}.yaml`.
    pub fn docs(mut self, docs: AsyncApi, path: &str) -> Self {
        self.docs = Some(Arc::new((docs, path.to_string())));
        self
    }

    /// Runs map on every request head before chanx reads it: the place of
    /// middleware. Values it inserts into the extensions reach
    /// [`chanx::Request::extension`].
    pub fn map_request(mut self, map: impl Fn(&mut Parts) + Send + Sync + 'static) -> Self {
        self.map_request = Some(Arc::new(map));
        self
    }

    /// Sets the peer address, reported as the client IP. [`serve`] sets it for
    /// each connection.
    pub fn remote_addr(mut self, addr: SocketAddr) -> Self {
        self.remote_addr = Some(addr);
        self
    }

    async fn handle(self, mut parts: Parts) -> Response<Full<Bytes>> {
        if let Some(map) = &self.map_request {
            map(&mut parts);
        }
        if parts.method == Method::GET
            && let Some((docs, base)) = self.docs.as_deref()
        {
            match parts.uri.path().strip_prefix(base.as_str()) {
                Some("") => {
                    return respond(
                        StatusCode::OK,
                        "text/html; charset=utf-8",
                        docs.html(&format!("{base}.json")),
                    );
                }
                Some(".json") => return respond(StatusCode::OK, "application/json", docs.json()),
                Some(".yaml") => return respond(StatusCode::OK, "application/yaml", docs.yaml()),
                _ => {}
            }
        }
        let Some((route, params)) = self.engine.lookup(parts.uri.path()) else {
            return respond(StatusCode::NOT_FOUND, "text/plain; charset=utf-8", "Not Found");
        };
        let Some((accept, on_upgrade)) = accept_key(&parts).zip(parts.extensions.remove::<OnUpgrade>())
        else {
            return respond(
                StatusCode::UPGRADE_REQUIRED,
                "text/plain; charset=utf-8",
                "WebSocket upgrade required",
            );
        };
        let mut request = Request::from_parts(&parts, params);
        request.client_ip = self.remote_addr.map(|addr| addr.ip().to_string());
        let request = Arc::new(request);
        if let Err(err) = self.engine.preflight(&route, &request).await {
            let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            return respond(status, "application/json", err.body());
        }
        let max = self.engine.config().max_frame_size;
        let config = WebSocketConfig::default()
            .max_message_size(max)
            .max_frame_size(max);
        let config = match self.engine.config().read_buffer_size {
            Some(size) => config.read_buffer_size(size),
            None => config,
        };
        let protocol = route
            .select_subprotocol(&request)
            .and_then(|protocol| HeaderValue::from_str(&protocol).ok());
        let engine = self.engine;
        tokio::spawn(async move {
            if let Ok(upgraded) = on_upgrade.await {
                let socket =
                    WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(config))
                        .await;
                engine.serve(&route, HyperTransport(socket), request).await;
            }
        });
        let mut response = Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(CONNECTION, "upgrade")
            .header(UPGRADE, "websocket")
            .header(SEC_WEBSOCKET_ACCEPT, accept)
            .body(Full::default())
            .expect("static response head");
        if let Some(protocol) = protocol {
            response.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, protocol);
        }
        response
    }
}

impl<B> hyper::service::Service<hyper::Request<B>> for ChanxService {
    type Response = Response<Full<Bytes>>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn call(&self, request: hyper::Request<B>) -> Self::Future {
        let (parts, _) = request.into_parts();
        let service = self.clone();
        Box::pin(async move { Ok(service.handle(parts).await) })
    }
}

/// The Sec-WebSocket-Accept value when the request is a WebSocket handshake.
fn accept_key(parts: &Parts) -> Option<String> {
    let upgrade = parts.headers.get(UPGRADE)?.to_str().ok()?;
    let key = parts.headers.get(SEC_WEBSOCKET_KEY)?;
    (parts.method == Method::GET && upgrade.eq_ignore_ascii_case("websocket"))
        .then(|| derive_accept_key(key.as_bytes()))
}

fn respond(status: StatusCode, content_type: &'static str, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, content_type)
        .body(Full::new(body.into()))
        .expect("static response head")
}

/// Accepts connections on listener and serves them with service until
/// shutdown resolves. Then it stops accepting, shuts the engine down (every
/// socket closes with 1001) and waits for open HTTP requests to finish.
///
/// Pass [`std::future::pending`] to serve forever.
pub async fn serve(listener: TcpListener, service: ChanxService, shutdown: impl Future<Output = ()>) {
    let (stop, stopped) = watch::channel(());
    let mut shutdown = pin!(shutdown);
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((stream, addr)) = accepted else {
                    // Out of file descriptors, most likely: let some close.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                };
                let service = service.clone().remote_addr(addr);
                let mut stopped = stopped.clone();
                tokio::spawn(async move {
                    let connection = http1::Builder::new().serve_connection(TokioIo::new(stream), service);
                    let mut connection = pin!(connection.with_upgrades());
                    tokio::select! {
                        _ = connection.as_mut() => return,
                        _ = stopped.changed() => connection.as_mut().graceful_shutdown(),
                    }
                    let _ = connection.await;
                });
            }
            () = &mut shutdown => break,
        }
    }
    drop((listener, stopped));
    let _ = stop.send(());
    service.engine.shutdown().await;
    // Every connection task holds a receiver until its requests are answered.
    stop.closed().await;
}

/// A tungstenite WebSocket as a chanx transport. The service builds it over
/// hyper's upgraded connection; any other stream works for a hand-written
/// accept loop.
pub struct HyperTransport<S = TokioIo<Upgraded>>(pub WebSocketStream<S>);

#[async_trait]
impl<S> Transport for HyperTransport<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn recv(&mut self) -> Result<Incoming, TransportError> {
        loop {
            match self.0.next().await {
                Some(Ok(Message::Text(text))) => return Ok(Incoming::Text(text.as_str().to_owned())),
                Some(Ok(Message::Binary(data))) => return Ok(Incoming::Binary(data.to_vec())),
                Some(Ok(Message::Close(Some(frame)))) => {
                    return Err(TransportError::Closed {
                        code: frame.code.into(),
                        reason: frame.reason.as_str().to_owned(),
                    });
                }
                Some(Ok(Message::Close(None))) => return Err(TransportError::closed_without_status()),
                Some(Ok(_)) => {}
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
            .send(Message::Text(text.into()))
            .await
            .map_err(|err| TransportError::Io(err.to_string()))
    }

    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError> {
        let frame = CloseFrame {
            code: code.into(),
            reason: reason.into(),
        };
        let sent = self.0.send(Message::Close(Some(frame))).await;
        // Wait for the peer's close, so the socket is not reset under its frame.
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(Ok(_)) = self.0.next().await {}
        })
        .await;
        sent.map_err(|err| TransportError::Io(err.to_string()))
    }
}
