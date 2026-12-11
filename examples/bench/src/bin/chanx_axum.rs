//! The scenarios of `bench-raw-axum` on chanx-rs, the counterpart of
//! `servers/chanx_fastapi.py` in python-websocket-benchmark.

use std::sync::Arc;

use axum::routing::get;
use axum::{Json, Router};
use chanx::layers::redis::{RedisPubSubLayer, RedisPubSubOptions};
use chanx::{Conn, Context, Engine, Message};
use chanx_example_bench::{BROADCAST_GROUP, EchoPayload, LayerKind, Options, serve};
use serde_json::json;

#[derive(Debug, Clone, Message)]
#[message(action = "echo")]
struct EchoMessage {
    payload: EchoPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "echo_response")]
struct EchoResponseMessage {
    payload: EchoPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "broadcast")]
struct BroadcastMessage {
    payload: EchoPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "broadcast_event")]
struct BroadcastEventMessage {
    payload: EchoPayload,
}

struct EchoConsumer;

#[chanx::consumer]
impl EchoConsumer {
    #[ws_handler]
    async fn handle_echo(&self, _ctx: &Context, message: EchoMessage) -> chanx::Result<EchoResponseMessage> {
        Ok(EchoResponseMessage {
            payload: message.payload,
        })
    }
}

struct BroadcastConsumer;

#[chanx::consumer]
impl BroadcastConsumer {
    #[groups]
    fn groups(&self, _conn: &Conn) -> Vec<String> {
        vec![BROADCAST_GROUP.to_string()]
    }

    #[ws_handler(replies(BroadcastEventMessage))]
    async fn handle_broadcast(&self, ctx: &Context, message: BroadcastMessage) -> chanx::Result<()> {
        ctx.broadcast(BroadcastEventMessage {
            payload: message.payload,
        })
        .await
    }
}

async fn engine(options: &Options) -> Result<Engine, Box<dyn std::error::Error>> {
    let mut builder = Engine::builder().log_messages(options.log_messages);
    if options.layer == LayerKind::Redis {
        let layer = RedisPubSubLayer::new(RedisPubSubOptions {
            hosts: vec![options.redis_url.clone()],
            ..RedisPubSubOptions::default()
        })
        .await?;
        builder = builder.layer(Arc::new(layer));
    }
    let engine = builder.build();
    engine.route("/ws/echo", EchoConsumer)?;
    engine.route("/ws/broadcast", BroadcastConsumer)?;
    Ok(engine)
}

async fn run(options: Options) -> Result<(), Box<dyn std::error::Error>> {
    let engine = engine(&options).await?;
    let health = json!({
        "status": "ok",
        "chanx_cfg": if options.log_messages { "logging" } else { "default" },
        "layer": options.layer.as_str(),
        "threads": options.threads_label(),
    });
    let app = Router::new()
        .route("/health", get(move || async move { Json(health) }))
        .merge(chanx_axum::router(&engine));
    serve(options.port, app).await?;
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_env()?;
    if options.log_messages {
        tracing_subscriber::fmt::init();
    }
    options.runtime()?.block_on(run(options))
}
