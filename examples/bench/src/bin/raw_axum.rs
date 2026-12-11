//! The baseline: hand-written axum WebSocket handlers, without chanx. It is
//! the counterpart of `servers/raw_fastapi.py` in python-websocket-benchmark.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use axum::routing::get;
use axum::{Json, Router};
use chanx_example_bench::{BROADCAST_EVENT_ACTION, ECHO_RESPONSE_ACTION, EchoPayload, Options, serve};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::mpsc;

/// The frames a subscriber's writer may hold before a publisher waits for it,
/// the default of chanx's `outbox_size`.
const OUTBOX_SIZE: usize = 256;

#[derive(Deserialize)]
struct Incoming {
    payload: EchoPayload,
}

#[derive(Serialize)]
struct Outgoing<'a> {
    action: &'static str,
    payload: &'a EchoPayload,
}

fn reply(action: &'static str, text: &str) -> Option<Utf8Bytes> {
    let incoming: Incoming = serde_json::from_str(text).ok()?;
    let outgoing = Outgoing {
        action,
        payload: &incoming.payload,
    };
    Some(serde_json::to_string(&outgoing).ok()?.into())
}

async fn echo(mut socket: WebSocket) {
    while let Some(Ok(message)) = socket.recv().await {
        let Message::Text(text) = message else { continue };
        let Some(frame) = reply(ECHO_RESPONSE_ACTION, &text) else {
            break;
        };
        if socket.send(Message::Text(frame)).await.is_err() {
            break;
        }
    }
}

/// No channel layer: the subscribers of this process, each behind its writer's queue.
#[derive(Clone, Default)]
struct Subscribers {
    next_id: Arc<AtomicU64>,
    outboxes: Arc<Mutex<HashMap<u64, mpsc::Sender<Utf8Bytes>>>>,
}

impl Subscribers {
    fn add(&self, outbox: mpsc::Sender<Utf8Bytes>) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.outboxes.lock().unwrap().insert(id, outbox);
        id
    }

    fn remove(&self, id: u64) {
        self.outboxes.lock().unwrap().remove(&id);
    }

    fn snapshot(&self) -> Vec<mpsc::Sender<Utf8Bytes>> {
        self.outboxes.lock().unwrap().values().cloned().collect()
    }
}

async fn broadcast(socket: WebSocket, subscribers: Subscribers) {
    let (mut sink, mut stream) = socket.split();
    let (outbox, mut queued) = mpsc::channel::<Utf8Bytes>(OUTBOX_SIZE);
    let id = subscribers.add(outbox);
    let writer = tokio::spawn(async move {
        while let Some(frame) = queued.recv().await {
            if sink.send(Message::Text(frame)).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(message)) = stream.next().await {
        let Message::Text(text) = message else { continue };
        let Some(frame) = reply(BROADCAST_EVENT_ACTION, &text) else {
            break;
        };
        for peer in subscribers.snapshot() {
            let _ = peer.send(frame.clone()).await;
        }
    }

    subscribers.remove(id);
    writer.abort();
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_env()?;
    let health = json!({"status": "ok", "threads": options.threads_label()});
    let app = Router::new()
        .route("/health", get(move || async move { Json(health) }))
        .route(
            "/ws/echo",
            get(|ws: WebSocketUpgrade| async move { ws.on_upgrade(echo) }),
        )
        .route(
            "/ws/broadcast",
            get(
                |ws: WebSocketUpgrade, State(subscribers): State<Subscribers>| async move {
                    let response: Response = ws.on_upgrade(move |socket| broadcast(socket, subscribers));
                    response
                },
            ),
        )
        .with_state(Subscribers::default());
    options.runtime()?.block_on(serve(options.port, app))?;
    Ok(())
}
