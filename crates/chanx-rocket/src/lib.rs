//! Mounts chanx consumers on a [Rocket](rocket) instance. Routes are Rocket
//! routes, so its fairings, catchers and mount points apply to the handshake
//! as to any HTTP request.
//! The first subprotocol a client offers that the route accepts is echoed in the
//! handshake response.
//!
//! ```no_run
//! use chanx::asyncapi::{AsyncApi, Info};
//! use chanx::Engine;
//!
//! # async fn run() -> Result<(), rocket::Error> {
//! let engine = Engine::new();
//! // engine.route("/ws/chat/{room}", ChatConsumer)?;
//! rocket::build()
//!     .mount("/", chanx_rocket::routes(&engine))
//!     .mount("/", chanx_rocket::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"))
//!     .launch()
//!     .await?;
//! # Ok(())
//! # }
//! ```

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chanx::asyncapi::AsyncApi;
use chanx::{Engine, Incoming, Params, Query, Request, Route, Transport, TransportError};
use rocket::futures::{SinkExt, StreamExt};
use rocket::http::{ContentType, Method, Status};
use rocket::request::FromRequest;
use rocket::response::Responder;
use rocket::route::{Handler, Outcome};
use rocket::{Data, request};
use rocket_ws::frame::CloseFrame;
use rocket_ws::stream::DuplexStream;
use rocket_ws::{Message, WebSocket};

type CopyExtension = Arc<dyn Fn(&rocket::Request<'_>, &mut http::Extensions) + Send + Sync>;

/// One GET route per mounted consumer, for `Rocket::mount`. Fairings run
/// before the upgrade.
///
/// The client IP is the remote address of the connection.
pub fn routes(engine: &Engine) -> Routes {
    Routes {
        engine: engine.clone(),
        extensions: Vec::new(),
    }
}

/// The routes returned by [`routes`].
#[derive(Clone)]
pub struct Routes {
    engine: Engine,
    extensions: Vec<CopyExtension>,
}

impl Routes {
    /// Copies the `T` that a fairing cached on the request into
    /// [`chanx::Request::extensions`], where [`chanx::Request::extension`] and
    /// `user_from_extension` find it.
    ///
    /// Rocket's request-local cache cannot be read without filling it, so the
    /// fairing caches an `Option<T>`: `request.local_cache(|| Some(user))`.
    pub fn local_cache<T: Clone + Send + Sync + 'static>(mut self) -> Self {
        self.extensions.push(Arc::new(|request, to| {
            if let Some(value) = request.local_cache(|| None::<T>) {
                to.insert(value.clone());
            }
        }));
        self
    }
}

impl From<Routes> for Vec<rocket::Route> {
    fn from(routes: Routes) -> Self {
        let mount = |route: Arc<Route>| {
            // Rocket reads parameters by the position of their segment.
            let segments = route.path().split('/').filter(|s| !s.is_empty());
            let params = segments
                .enumerate()
                .filter_map(|(at, segment)| {
                    Some((at, segment.strip_prefix('{')?.strip_suffix('}')?.to_string()))
                })
                .collect();
            let path = route.path().replace('{', "<").replace('}', ">");
            let upgrade = Upgrade {
                routes: routes.clone(),
                route,
                params,
            };
            rocket::Route::new(Method::Get, &path, upgrade)
        };
        routes.engine.routes().into_iter().map(mount).collect()
    }
}

#[derive(Clone)]
struct Upgrade {
    routes: Routes,
    route: Arc<Route>,
    params: Vec<(usize, String)>,
}

#[async_trait]
impl Handler for Upgrade {
    async fn handle<'r>(&self, http: &'r rocket::Request<'_>, data: Data<'r>) -> Outcome<'r> {
        let engine = self.routes.engine.clone();
        let route = self.route.clone();
        let params: Params = self
            .params
            .iter()
            .filter_map(|(at, name)| Some((name.as_str(), http.param::<&str>(*at)?.ok()?)))
            .collect();
        let query = http.uri().query().map(|q| q.as_str()).unwrap_or_default();
        let mut request = Request::new(http.uri().path().as_str())
            .with_params(params)
            .with_query(Query::parse(query));
        for header in http.headers().iter() {
            if let (Ok(name), Ok(value)) = (
                http::HeaderName::from_bytes(header.name().as_str().as_bytes()),
                http::HeaderValue::from_str(header.value()),
            ) {
                request.headers.append(name, value);
            }
        }
        request.client_ip = http.remote().map(|addr| addr.ip().to_string());
        for copy in &self.routes.extensions {
            copy(http, &mut request.extensions);
        }
        let request = Arc::new(request);
        if let Err(err) = engine.preflight(&route, &request).await {
            let status = Status::new(err.status);
            return Outcome::from(http, (status, (ContentType::JSON, err.body())));
        }
        let ws = match WebSocket::from_request(http).await {
            request::Outcome::Success(ws) => ws,
            request::Outcome::Forward(status) => return Outcome::Forward((data, status)),
            request::Outcome::Error((status, _)) => return Outcome::Error(status),
        };
        let max = engine.config().max_frame_size;
        let config = rocket_ws::Config {
            max_message_size: max,
            max_frame_size: max,
            ..Default::default()
        };
        let protocol = route.select_subprotocol(&request);
        let channel = ws.config(config).channel(move |socket| {
            Box::pin(async move {
                engine.serve(&route, RocketTransport(socket), request).await;
                Ok(())
            })
        });
        // rocket_ws has no subprotocol setting: the header goes on its response.
        let mut response = match channel.respond_to(http) {
            Ok(response) => response,
            Err(status) => return Outcome::Error(status),
        };
        if let Some(protocol) = protocol {
            response.set_raw_header("Sec-WebSocket-Protocol", protocol);
        }
        Outcome::Success(response)
    }
}

/// Routes serving the AsyncAPI page at path, the JSON document at
/// `{path}.json` and YAML at `{path}.yaml`.
pub fn docs(docs: AsyncApi, path: &str) -> Vec<rocket::Route> {
    let json_url = format!("{path}.json");
    let page = |path: &str, content_type: ContentType, render: fn(&AsyncApi, &str) -> String| {
        let page = Page {
            docs: docs.clone(),
            json_url: json_url.clone(),
            content_type,
            render,
        };
        rocket::Route::new(Method::Get, path, page)
    };
    vec![
        page(path, ContentType::HTML, |docs, json_url| docs.html(json_url)),
        page(&json_url, ContentType::JSON, |docs, _| docs.json()),
        page(
            &format!("{path}.yaml"),
            ContentType::new("application", "yaml"),
            |docs, _| docs.yaml(),
        ),
    ]
}

#[derive(Clone)]
struct Page {
    docs: AsyncApi,
    json_url: String,
    content_type: ContentType,
    render: fn(&AsyncApi, &str) -> String,
}

#[async_trait]
impl Handler for Page {
    async fn handle<'r>(&self, http: &'r rocket::Request<'_>, _data: Data<'r>) -> Outcome<'r> {
        Outcome::from(
            http,
            (
                self.content_type.clone(),
                (self.render)(&self.docs, &self.json_url),
            ),
        )
    }
}

/// A rocket_ws stream as a chanx transport, for serving an engine from a
/// hand-written `WebSocket::channel` route.
pub struct RocketTransport(pub DuplexStream);

#[async_trait]
impl Transport for RocketTransport {
    async fn recv(&mut self) -> Result<Incoming, TransportError> {
        loop {
            match self.0.next().await {
                Some(Ok(Message::Text(text))) => return Ok(Incoming::Text(text)),
                Some(Ok(Message::Binary(data))) => return Ok(Incoming::Binary(data)),
                Some(Ok(Message::Close(Some(frame)))) => {
                    return Err(TransportError::Closed {
                        code: frame.code.into(),
                        reason: frame.reason.into_owned(),
                    });
                }
                Some(Ok(Message::Close(None))) => {
                    return Err(TransportError::closed_without_status());
                }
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
            .send(Message::Text(text))
            .await
            .map_err(|err| TransportError::Io(err.to_string()))
    }

    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError> {
        let frame = CloseFrame {
            code: code.into(),
            reason: reason.to_string().into(),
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
