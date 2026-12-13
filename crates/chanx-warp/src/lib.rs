//! Mounts chanx consumers as [warp] filters. Each route becomes a path filter
//! built from its pattern, so the filters compose like any other: under a
//! prefix, next to other routes, behind `or`.
//! The first subprotocol a client offers that the route accepts is echoed in the
//! handshake response.
//!
//! ```no_run
//! use chanx::asyncapi::{AsyncApi, Info};
//! use chanx::Engine;
//! use warp::Filter;
//!
//! # async fn run() {
//! let engine = Engine::new();
//! // engine.route("/ws/chat/{room}", ChatConsumer)?;
//! let app = chanx_warp::routes(&engine)
//!     .or(chanx_warp::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"));
//! warp::serve(app)
//!     .bind(([127, 0, 0, 1], 8000))
//!     .await
//!     .graceful(async move {
//!         let _ = tokio::signal::ctrl_c().await;
//!         engine.shutdown().await;
//!     })
//!     .run()
//!     .await;
//! # }
//! ```

use std::cmp::Reverse;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chanx::asyncapi::AsyncApi;
use chanx::{Engine, Incoming, Params, Query, Request, Route, Transport, TransportError};
use futures_util::{SinkExt, StreamExt};
use warp::filters::BoxedFilter;
use warp::filters::path::FullPath;
use warp::filters::ws::{Message, WebSocket, Ws};
use warp::http::header::{CONTENT_TYPE, SEC_WEBSOCKET_PROTOCOL};
use warp::http::{Extensions, HeaderValue, StatusCode};
use warp::reply::{Reply, Response};
use warp::{Filter, Rejection};

/// A filter serving every mounted consumer, rejecting with not found for
/// other paths. The client IP is the peer address warp's server reports.
pub fn routes(engine: &Engine) -> BoxedFilter<(Response,)> {
    routes_with(engine, warp::any().map(Extensions::new))
}

/// Like [`routes`], with a filter in the place of middleware: it runs on a
/// matched route before the upgrade, may reject, and the extensions it
/// extracts reach [`chanx::Request::extension`]. warp does not expose a
/// request's own extensions as a whole; read single values from them with
/// `warp::ext::optional`.
///
/// ```
/// use warp::Filter;
/// use warp::http::Extensions;
///
/// #[derive(Clone)]
/// struct UserId(String);
///
/// # let engine = chanx::Engine::new();
/// let user = warp::header::optional::<String>("x-user").map(|user: Option<String>| {
///     let mut extensions = Extensions::new();
///     if let Some(user) = user {
///         extensions.insert(UserId(user));
///     }
///     extensions
/// });
/// let routes = chanx_warp::routes_with(&engine, user);
/// ```
pub fn routes_with<F>(engine: &Engine, extensions: F) -> BoxedFilter<(Response,)>
where
    F: Filter<Extract = (Extensions,)> + Clone + Send + Sync + 'static,
    F::Error: Into<Rejection>,
{
    let extensions = extensions.boxed();
    // First match wins in warp: order as Engine::lookup does, most specific first.
    let mut routes = engine.routes();
    routes.sort_by_key(|route| (route.param_names().len(), Reverse(route.path().len())));
    let none = warp::any().and_then(|| async { Err::<Response, _>(warp::reject::not_found()) });
    routes.into_iter().fold(none.boxed(), |all, route| {
        let engine = engine.clone();
        let filter = path(route.path())
            .and(extensions.clone())
            .and(warp::ws())
            .and(warp::addr::remote())
            .and(warp::path::full())
            .and(warp::header::headers_cloned())
            .and(warp::query::raw().or(warp::any().map(String::new)).unify())
            .then(
                move |values: Vec<String>,
                      extensions,
                      ws,
                      addr: Option<SocketAddr>,
                      path: FullPath,
                      headers,
                      query: String| {
                    let params: Params = route.param_names().into_iter().zip(values).collect();
                    // warp hands the segments as written in the URL.
                    let params = params.percent_decoded();
                    let mut request = Request::new(path.as_str())
                        .with_params(params)
                        .with_query(Query::parse(&query))
                        .with_headers(headers);
                    request.extensions = extensions;
                    request.client_ip = addr.map(|addr| addr.ip().to_string());
                    upgrade(engine.clone(), route.clone(), ws, request)
                },
            );
        all.or(filter).unify().boxed()
    })
}

/// Matches a route pattern to its end and extracts the parameter values in order.
fn path(pattern: &str) -> BoxedFilter<(Vec<String>,)> {
    let start = warp::any().map(Vec::new).boxed();
    let segments = pattern.split('/').filter(|segment| !segment.is_empty());
    let all = segments.fold(start, |all, segment| {
        if segment.starts_with('{') {
            all.and(warp::path::param::<String>())
                .map(|mut values: Vec<String>, value| {
                    values.push(value);
                    values
                })
                .boxed()
        } else {
            all.and(warp::path(segment.to_string())).boxed()
        }
    });
    all.and(warp::path::end()).boxed()
}

async fn upgrade(engine: Engine, route: Arc<Route>, ws: Ws, request: Request) -> Response {
    let request = Arc::new(request);
    if let Err(err) = engine.preflight(&route, &request).await {
        let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let body = warp::reply::with_header(err.body(), CONTENT_TYPE, "application/json");
        return warp::reply::with_status(body, status).into_response();
    }
    let max = engine.config().max_frame_size.unwrap_or(usize::MAX);
    let protocol = route.select_subprotocol(&request);
    let mut response = ws
        .max_message_size(max)
        .max_frame_size(max)
        .on_upgrade(move |socket| async move {
            engine.serve(&route, WarpTransport(socket), request).await;
        })
        .into_response();
    // warp's upgrade has no subprotocol setting: the header goes on its reply.
    if let Some(protocol) = protocol.and_then(|protocol| HeaderValue::from_str(&protocol).ok()) {
        response.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, protocol);
    }
    response
}

/// Serves the AsyncAPI page at path, the JSON document at `{path}.json` and
/// YAML at `{path}.yaml`.
pub fn docs(docs: AsyncApi, path: &str) -> BoxedFilter<(Response,)> {
    let json_url = format!("{path}.json");
    let (html, json, yaml) = (docs.clone(), docs.clone(), docs);
    let page_url = json_url.clone();
    let page = self::path(path).map(move |_| warp::reply::html(html.html(&page_url)).into_response());
    let json = self::path(&json_url).map(move |_| {
        warp::reply::with_header(json.json(), CONTENT_TYPE, "application/json").into_response()
    });
    let yaml = self::path(&format!("{path}.yaml")).map(move |_| {
        warp::reply::with_header(yaml.yaml(), CONTENT_TYPE, "application/yaml").into_response()
    });
    warp::get().and(page.or(json).unify().or(yaml).unify()).boxed()
}

/// A warp WebSocket as a chanx transport, for serving an engine from a
/// hand-written `ws` filter.
pub struct WarpTransport(pub WebSocket);

#[async_trait]
impl Transport for WarpTransport {
    async fn recv(&mut self) -> Result<Incoming, TransportError> {
        loop {
            match self.0.next().await {
                Some(Ok(message)) => {
                    if let Ok(text) = message.to_str() {
                        return Ok(Incoming::Text(text.to_owned()));
                    } else if message.is_binary() {
                        return Ok(Incoming::Binary(message.into_bytes().to_vec()));
                    } else if let Some((code, reason)) = message.close_frame() {
                        return Err(TransportError::Closed {
                            code,
                            reason: reason.to_owned(),
                        });
                    } else if message.is_close() {
                        return Err(TransportError::closed_without_status());
                    }
                }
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
            .send(Message::text(text))
            .await
            .map_err(|err| TransportError::Io(err.to_string()))
    }

    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError> {
        let sent = self.0.send(Message::close_with(code, reason.to_owned())).await;
        // Wait for the peer's close, so the socket is not reset under its frame.
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(Ok(_)) = self.0.next().await {}
        })
        .await;
        sent.map_err(|err| TransportError::Io(err.to_string()))
    }
}
