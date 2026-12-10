use std::time::Duration;

use chanx_adapter_tests::{MwUser, Options};
use futures_util::StreamExt;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test]
async fn hyper_passes_the_adapter_suite() {
    let engine = chanx_adapter_tests::engine();
    let service = chanx_hyper::service(&engine)
        .docs(chanx_adapter_tests::docs(&engine), "/asyncapi")
        .map_request(|parts| {
            let user = parts
                .headers
                .get("x-user")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            if let Some(user) = user {
                parts.extensions.insert(MwUser(user));
            }
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(chanx_hyper::serve(listener, service, std::future::pending()));
    chanx_adapter_tests::run(&addr, &engine, Options::default()).await;
}

#[tokio::test]
async fn serve_returns_after_the_shutdown_signal() {
    let engine = chanx_adapter_tests::engine();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(chanx_hyper::serve(
        listener,
        chanx_hyper::service(&engine),
        async {
            let _ = stopped.await;
        },
    ));
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws/room/lobby"))
        .await
        .unwrap();
    let idle = tokio::net::TcpStream::connect(addr).await.unwrap();
    stop.send(()).unwrap();
    let closed = socket.next().await.unwrap().unwrap();
    assert!(matches!(closed, Message::Close(Some(frame)) if u16::from(frame.code) == 1001));
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("serve returned")
        .unwrap();
    drop(idle);
}
