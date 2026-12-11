//! Mounts chanx consumers on a [salvo] router. Routes live in salvo's router,
//! so its hoops, filters and nesting apply to the handshake as to any HTTP
//! request.
//! The first subprotocol a client offers that the route accepts is echoed in the
//! handshake response.
//!
//! ```no_run
//! use chanx::asyncapi::{AsyncApi, Info};
//! use chanx::Engine;
//! use salvo::prelude::*;
//!
//! # async fn run() {
//! let engine = Engine::new();
//! // engine.route("/ws/chat/{room}", ChatConsumer)?;
//! let router = Router::new()
//!     .push(chanx_salvo::router(&engine))
//!     .push(chanx_salvo::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"));
//! let acceptor = TcpListener::new("127.0.0.1:8000").bind().await;
//! Server::new(acceptor).serve(router).await;
//! # }
//! ```

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chanx::asyncapi::AsyncApi;
use chanx::{Engine, Incoming, Params, Query, Request, Route, Transport, TransportError};
use salvo::http::StatusCode;
use salvo::http::header::CONTENT_TYPE;
use salvo::websocket::{Message, WebSocket, WebSocketUpgrade};
use salvo::writing::Text;
use salvo::{Depot, FlowCtrl, Handler, Response, Router};

type CopyExtension = Arc<dyn Fn(&Depot, &mut http::Extensions) + Send + Sync>;

/// A router with one GET route per mounted consumer. Push it into the app's
/// router; hoops on the routers above it run before the upgrade.
///
/// Values a hoop stores in the request's extensions reach
/// [`chanx::Request::extension`]; for values in the depot, see
/// [`Routes::depot`]. The client IP is the remote address of the connection.
pub fn router(engine: &Engine) -> Router {
    routes(engine).router()
}

/// As [`router`], with options to set before building it.
pub fn routes(engine: &Engine) -> Routes {
    Routes {
        engine: engine.clone(),
        extensions: Vec::new(),
    }
}

/// The options of [`routes`].
#[derive(Clone)]
pub struct Routes {
    engine: Engine,
    extensions: Vec<CopyExtension>,
}

impl Routes {
    /// Copies the `T` that a hoop stored in the depot with `insert_typed` into
    /// [`chanx::Request::extensions`], where [`chanx::Request::extension`] and
    /// `user_from_extension` find it.
    pub fn depot<T: Clone + Send + Sync + 'static>(mut self) -> Self {
        self.extensions.push(Arc::new(|depot, to| {
            if let Ok(value) = depot.get_typed::<T>() {
                to.insert(value.clone());
            }
        }));
        self
    }

    /// The router to push into the app's.
    pub fn router(self) -> Router {
        self.engine
            .routes()
            .into_iter()
            .fold(Router::new(), |router, route| {
                let path = route.path().to_string();
                let upgrade = Upgrade {
                    routes: self.clone(),
                    route,
                };
                router.push(Router::with_path(path).get(upgrade))
            })
    }
}

struct Upgrade {
    routes: Routes,
    route: Arc<Route>,
}

#[async_trait]
impl Handler for Upgrade {
    async fn handle(
        &self,
        http: &mut salvo::Request,
        depot: &mut Depot,
        res: &mut Response,
        _ctrl: &mut FlowCtrl,
    ) {
        let engine = self.routes.engine.clone();
        let route = self.route.clone();
        let params: Params = http.params().iter().collect();
        let mut request = Request::new(http.uri().path())
            .with_params(params)
            .with_query(Query::parse(http.uri().query().unwrap_or_default()))
            .with_headers(http.headers().clone());
        request.client_ip = http.remote_addr().ip().map(|ip| ip.to_string());
        request.extensions = http.extensions().clone();
        for copy in &self.routes.extensions {
            copy(depot, &mut request.extensions);
        }
        let request = Arc::new(request);
        if let Err(err) = engine.preflight(&route, &request).await {
            let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            res.render_with_status(status, Text::Json(err.body()));
            return;
        }
        let max = engine.config().max_frame_size.unwrap_or(usize::MAX);
        let upgrade = WebSocketUpgrade::new().max_message_size(max).max_frame_size(max);
        // salvo echoes the first offered protocol found in this list: the selected one.
        let upgrade = match route.select_subprotocol(&request) {
            Some(protocol) => upgrade.protocols(&[&protocol]),
            None => upgrade,
        };
        let upgraded = upgrade
            .upgrade(http, res, move |socket| async move {
                engine.serve(&route, SalvoTransport(socket), request).await;
            })
            .await;
        if let Err(err) = upgraded {
            res.render(err);
        }
    }
}

/// Serves the AsyncAPI page at path, the JSON document at `{path}.json` and
/// YAML at `{path}.yaml`.
pub fn docs(docs: AsyncApi, path: &str) -> Router {
    let json_url = format!("{path}.json");
    let page = |render: fn(&AsyncApi, &str, &mut Response)| Page {
        docs: docs.clone(),
        json_url: json_url.clone(),
        render,
    };
    Router::new()
        .push(Router::with_path(path).get(page(|docs, json_url, res| {
            res.render(Text::Html(docs.html(json_url)))
        })))
        .push(Router::with_path(&json_url).get(page(|docs, _, res| res.render(Text::Json(docs.json())))))
        .push(
            Router::with_path(format!("{path}.yaml")).get(page(|docs, _, res| {
                let _ = res.add_header(CONTENT_TYPE, "application/yaml", true);
                res.body(docs.yaml());
            })),
        )
}

struct Page {
    docs: AsyncApi,
    json_url: String,
    render: fn(&AsyncApi, &str, &mut Response),
}

#[async_trait]
impl Handler for Page {
    async fn handle(
        &self,
        _req: &mut salvo::Request,
        _depot: &mut Depot,
        res: &mut Response,
        _ctrl: &mut FlowCtrl,
    ) {
        (self.render)(&self.docs, &self.json_url, res);
    }
}

/// A salvo WebSocket as a chanx transport, for serving an engine from a
/// hand-written upgrade handler.
pub struct SalvoTransport(pub WebSocket);

#[async_trait]
impl Transport for SalvoTransport {
    async fn recv(&mut self) -> Result<Incoming, TransportError> {
        loop {
            let message = match self.0.recv().await {
                Some(Ok(message)) => message,
                Some(Err(err)) => return Err(TransportError::Io(err.to_string())),
                None => {
                    return Err(TransportError::Closed {
                        code: 1006,
                        reason: String::new(),
                    });
                }
            };
            if let Ok(text) = message.as_str() {
                return Ok(Incoming::Text(text.to_owned()));
            } else if message.is_binary() {
                return Ok(Incoming::Binary(message.into()));
            } else if let Some((code, reason)) = message.close_frame() {
                return Err(TransportError::Closed {
                    code,
                    reason: reason.to_owned(),
                });
            } else if message.is_close() {
                return Err(TransportError::closed_without_status());
            }
        }
    }

    async fn send(&mut self, text: String) -> Result<(), TransportError> {
        self.0
            .send(Message::text(text))
            .await
            .map_err(|err| TransportError::Io(err.to_string()))
    }

    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError> {
        let sent = self.0.send(Message::close_with(code, reason)).await;
        // Wait for the peer's close, so the socket is not reset under its frame.
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(Ok(_)) = self.0.recv().await {}
        })
        .await;
        sent.map_err(|err| TransportError::Io(err.to_string()))
    }
}
