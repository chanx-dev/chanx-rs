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
