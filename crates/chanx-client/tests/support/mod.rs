use std::net::SocketAddr;
use std::time::Duration;

use chanx::{Context, Engine, PingMessage, PongMessage};

/// Serves the engine's sockets on a free port and returns the address.
pub async fn listen(engine: &Engine) -> String {
    let app = axum::Router::new().merge(chanx_axum::router(engine));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .unwrap();
    });
    addr
}

pub const SLOW: Duration = Duration::from_millis(300);

/// Answers a ping after [`SLOW`].
pub struct SlowConsumer;

#[chanx::consumer]
impl SlowConsumer {
    #[ws_handler]
    async fn handle_ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        tokio::time::sleep(SLOW).await;
        Ok(PongMessage)
    }
}
