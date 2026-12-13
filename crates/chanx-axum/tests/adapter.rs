use std::net::SocketAddr;

use axum::extract::Request;
use axum::middleware::{self, Next};
use axum::response::Response;
use chanx_adapter_tests::{MwUser, Options};

async fn user_from_header(mut request: Request, next: Next) -> Response {
    let user = request
        .headers()
        .get("x-user")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if let Some(user) = user {
        request.extensions_mut().insert(MwUser(user));
    }
    next.run(request).await
}

#[tokio::test]
async fn axum_passes_the_adapter_suite() {
    let engine = chanx_adapter_tests::engine();
    let app = axum::Router::new()
        .merge(chanx_axum::router(&engine))
        .layer(middleware::from_fn(user_from_header))
        .merge(chanx_axum::docs(chanx_adapter_tests::docs(&engine), "/asyncapi"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .unwrap();
    });
    chanx_adapter_tests::run(&addr, &engine, Options::default()).await;
}

struct PathConsumer;

#[chanx::consumer]
impl PathConsumer {
    #[authenticate]
    async fn authenticate(
        &self,
        _ctx: &chanx::Context,
        request: &chanx::Request,
    ) -> Result<(), chanx::AuthError> {
        Err(chanx::AuthError::unauthenticated(request.path.clone()))
    }

    #[ws_handler]
    async fn ping(
        &self,
        _ctx: &chanx::Context,
        _message: chanx::PingMessage,
    ) -> chanx::Result<chanx::PongMessage> {
        Ok(chanx::PongMessage)
    }
}

#[tokio::test]
async fn a_nested_router_reports_the_full_path() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let engine = chanx::Engine::new();
    let options = chanx::RouteOptions::new().reject_before_upgrade(true);
    engine.route_with("/ws/{room}", PathConsumer, options).unwrap();
    let app = axum::Router::new().nest("/api", chanx_axum::router(&engine));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET /api/ws/lobby HTTP/1.1\r\nHost: {addr}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nConnection: close\r\n\r\n"
    );
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 401"), "{response}");
    assert!(response.contains("/api/ws/lobby"), "{response}");
}
