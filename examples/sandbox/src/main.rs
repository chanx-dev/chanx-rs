//! Run it, then open http://127.0.0.1:8000/asyncapi:
//!
//! ```text
//! cargo run -p chanx-example-sandbox
//! websocat "ws://127.0.0.1:8000/ws/chat/lobby?name=ann"
//! curl -X POST localhost:8000/announce/lobby -H 'content-type: application/json' -d '{"text":"hello"}'
//! ```

use std::net::SocketAddr;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Engine, Publisher};
use chanx_example_sandbox::{AnnouncementEvent, AnnouncementPayload, mount};

async fn announce(
    State(publisher): State<Publisher>,
    Path(room): Path<String>,
    Json(payload): Json<AnnouncementPayload>,
) -> StatusCode {
    let event = AnnouncementEvent { payload };
    match publisher.broadcast_event(event, [format!("room.{room}")]).await {
        Ok(()) => StatusCode::ACCEPTED,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let engine = Engine::builder()
        .log_messages(true)
        .log_ignored(["ping", "pong"])
        .build();
    mount(&engine)?;

    let docs = AsyncApi::new(&engine, Info::new("chanx sandbox", "1.0.0"));
    let app = Router::new()
        .route("/announce/{room}", post(announce))
        .with_state(engine.publisher())
        .merge(chanx_axum::router(&engine))
        .merge(chanx_axum::docs(docs, "/asyncapi"));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    println!("listening on http://127.0.0.1:8000 (docs at /asyncapi)");
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            engine.shutdown().await;
        })
        .await?;
    Ok(())
}
