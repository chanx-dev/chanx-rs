//! Mounts chanx consumers on an [actix-web](actix_web) app. Routes are actix
//! resources, so its middleware, guards and scopes apply to the handshake as
//! to any HTTP request.
//! The first subprotocol a client offers that the route accepts is echoed in the
//! handshake response.
//!
//! ```no_run
//! use actix_web::{App, HttpServer};
//! use chanx::asyncapi::{AsyncApi, Info};
//! use chanx::Engine;
//!
//! # async fn run() -> std::io::Result<()> {
//! let engine = Engine::new();
//! // engine.route("/ws/chat/{room}", ChatConsumer)?;
//! HttpServer::new(move || {
//!     App::new()
//!         .service(chanx_actix::routes(&engine))
//!         .service(chanx_actix::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"))
//! })
//! .bind("127.0.0.1:8000")?
//! .run()
//! .await
//! # }
//! ```

use std::sync::Arc;
use std::time::Duration;

use actix_web::dev::{AppService, Extensions, HttpServiceFactory};
use actix_web::http::StatusCode;
use actix_web::http::header::{ContentType, HeaderValue, SEC_WEBSOCKET_PROTOCOL};
use actix_web::{HttpMessage, HttpRequest, HttpResponse, Resource, web};
use actix_ws::{AggregatedMessage, AggregatedMessageStream, CloseReason, Session};
use async_trait::async_trait;
use chanx::asyncapi::AsyncApi;
use chanx::{Engine, Incoming, Params, Query, Request, Route, Transport, TransportError};
use futures_util::StreamExt;
use tokio::sync::mpsc;

type CopyExtension = Arc<dyn Fn(&Extensions, &mut http::Extensions) + Send + Sync>;

/// One GET resource per mounted consumer, for `App::service`,
/// `Scope::service` or `ServiceConfig::service`. Middleware wrapped around it
/// runs before the upgrade.
///
/// The client IP is the peer address of the connection.
pub fn routes(engine: &Engine) -> Routes {
    Routes {
        engine: engine.clone(),
        extensions: Vec::new(),
    }
}

/// The service returned by [`routes`].
#[derive(Clone)]
pub struct Routes {
    engine: Engine,
    extensions: Vec<CopyExtension>,
}

impl Routes {
    /// Copies the `T` that middleware stored in actix's request extensions
    /// into [`chanx::Request::extensions`], where
    /// [`chanx::Request::extension`] and `user_from_extension` find it.
    pub fn extension<T: Clone + Send + Sync + 'static>(mut self) -> Self {
        self.extensions.push(Arc::new(|from, to| {
            if let Some(value) = from.get::<T>() {
                to.insert(value.clone());
            }
        }));
        self
    }
}

impl HttpServiceFactory for Routes {
    fn register(self, config: &mut AppService) {
        let resources: Vec<Resource> = self
            .engine
            .routes()
            .into_iter()
            .map(|route| {
                let routes = self.clone();
                web::resource(route.path()).route(web::get().to(
                    move |request: HttpRequest, body: web::Payload| {
                        upgrade(routes.clone(), route.clone(), request, body)
                    },
                ))
            })
            .collect();
        resources.register(config);
    }
}

async fn upgrade(
    routes: Routes,
    route: Arc<Route>,
    http: HttpRequest,
    body: web::Payload,
) -> actix_web::Result<HttpResponse> {
    let engine = routes.engine;
    let params: Params = http.match_info().iter().collect();
    let mut request = Request::new(http.path())
        .with_params(params)
        .with_query(Query::parse(http.query_string()));
    // actix-web 4 is on http 0.2, chanx on http 1.
    for (name, value) in http.headers() {
        if let (Ok(name), Ok(value)) = (
            http::HeaderName::from_bytes(name.as_str().as_bytes()),
            http::HeaderValue::from_bytes(value.as_bytes()),
        ) {
            request.headers.append(name, value);
        }
    }
    request.client_ip = http.peer_addr().map(|addr| addr.ip().to_string());
    for copy in &routes.extensions {
        copy(&http.extensions(), &mut request.extensions);
    }
    let request = Arc::new(request);
    if let Err(err) = engine.preflight(&route, &request).await {
        let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        return Ok(HttpResponse::build(status)
            .content_type(ContentType::json())
            .body(err.body()));
    }
    let (mut response, session, stream) = actix_ws::handle(&http, body)?;
    if let Some(protocol) = route.select_subprotocol(&request)
        && let Ok(protocol) = HeaderValue::from_str(&protocol)
    {
        response.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, protocol);
    }
    let max = engine.config().max_frame_size.unwrap_or(usize::MAX);
    let stream = stream
        .max_frame_size(max)
        .aggregate_continuations()
        .max_continuation_size(max);
    let transport = ActixTransport::new(session, stream);
    actix_web::rt::spawn(async move { engine.serve(&route, transport, request).await });
    Ok(response)
}

/// Serves the AsyncAPI page at path, the JSON document at `{path}.json` and
/// YAML at `{path}.yaml`.
pub fn docs(docs: AsyncApi, path: &str) -> impl HttpServiceFactory + 'static {
    let json_url = format!("{path}.json");
    let (html, json, yaml) = (docs.clone(), docs.clone(), docs);
    let page_url = json_url.clone();
    (
        web::resource(path).route(web::get().to(move || {
            let page = html.html(&page_url);
            async move { HttpResponse::Ok().content_type(ContentType::html()).body(page) }
        })),
        web::resource(json_url).route(web::get().to(move || {
            let body = json.json();
            async move { HttpResponse::Ok().content_type(ContentType::json()).body(body) }
        })),
        web::resource(format!("{path}.yaml")).route(web::get().to(move || {
            let body = yaml.yaml();
            async move { HttpResponse::Ok().content_type("application/yaml").body(body) }
        })),
    )
}

/// An actix-ws connection as a chanx transport, for serving an engine from a
/// hand-written upgrade handler.
///
/// The message stream of actix-ws is not `Send`, so a task on the worker
/// thread reads it and hands the frames over a channel.
pub struct ActixTransport {
    session: Session,
    frames: mpsc::Receiver<Result<Incoming, TransportError>>,
}

impl ActixTransport {
    /// Must be called on an actix worker, as handlers are: it spawns the
    /// reading task there.
    pub fn new(session: Session, stream: AggregatedMessageStream) -> Self {
        let (tx, frames) = mpsc::channel(16);
        actix_web::rt::spawn(forward(stream, session.clone(), tx));
        Self { session, frames }
    }
}

/// Reads the socket until it closes or the transport is dropped.
async fn forward(
    mut stream: AggregatedMessageStream,
    mut session: Session,
    tx: mpsc::Sender<Result<Incoming, TransportError>>,
) {
    loop {
        let message = tokio::select! {
            () = tx.closed() => return,
            message = stream.next() => message,
        };
        let frame = match message {
            Some(Ok(AggregatedMessage::Text(text))) => Ok(Incoming::Text(text.to_string())),
            Some(Ok(AggregatedMessage::Binary(data))) => Ok(Incoming::Binary(data.to_vec())),
            Some(Ok(AggregatedMessage::Ping(data))) => {
                let _ = session.pong(&data).await;
                continue;
            }
            Some(Ok(AggregatedMessage::Pong(_))) => continue,
            Some(Ok(AggregatedMessage::Close(Some(reason)))) => Err(TransportError::Closed {
                code: reason.code.into(),
                reason: reason.description.unwrap_or_default(),
            }),
            Some(Ok(AggregatedMessage::Close(None))) => Err(TransportError::closed_without_status()),
            Some(Err(err)) => Err(TransportError::Io(err.to_string())),
            None => Err(TransportError::Closed {
                code: 1006,
                reason: String::new(),
            }),
        };
        let last = frame.is_err();
        if tx.send(frame).await.is_err() || last {
            return;
        }
    }
}

#[async_trait]
impl Transport for ActixTransport {
    async fn recv(&mut self) -> Result<Incoming, TransportError> {
        self.frames.recv().await.unwrap_or_else(|| {
            Err(TransportError::Closed {
                code: 1006,
                reason: String::new(),
            })
        })
    }

    async fn send(&mut self, text: String) -> Result<(), TransportError> {
        self.session
            .text(text)
            .await
            .map_err(|err| TransportError::Io(err.to_string()))
    }

    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError> {
        let frame = CloseReason {
            code: code.into(),
            description: Some(reason.to_string()),
        };
        let sent = self.session.clone().close(Some(frame)).await;
        // Wait for the peer's close, so the socket is not reset under its frame.
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(Ok(_)) = self.frames.recv().await {}
        })
        .await;
        sent.map_err(|err| TransportError::Io(err.to_string()))
    }
}
