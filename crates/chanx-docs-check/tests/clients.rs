//! docs/reference/clients.md against a real server: the page's snippets
//! (extracted by build.rs) drive the tutorial's server over TCP, and the
//! generated client they use is what chanx-codegen writes for it today.
//! `CHANX_UPDATE_GENERATED=1 cargo test -p chanx-docs-check --test clients`
//! rewrites tests/chat_client.

#![allow(dead_code, unused_imports)]

use std::path::PathBuf;

use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Engine, RouteOptions};
use chanx_docs_check::tutorial::ChatConsumer;

#[rustfmt::skip]
#[path = "chat_client/mod.rs"]
mod chat_client;

const PAGE: &str = include_str!("../../../docs/reference/clients.md");

fn engine() -> Engine {
    let engine = Engine::new();
    let options = RouteOptions::new().description("A chat room").tags(["chat"]);
    engine
        .route_with("/ws/chat/{room}", ChatConsumer, options)
        .unwrap();
    engine
}

/// Serves the tutorial's sockets on a free port and returns the base URL.
async fn serve() -> String {
    let app: axum::Router = chanx_axum::router(&engine());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    base
}

#[test]
fn the_generated_client_is_current() {
    let document = AsyncApi::new(&engine(), Info::new("Chat", "1.0.0")).json();
    let files = chanx_codegen::generate(&document, &chanx_codegen::Options::default()).unwrap();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/chat_client");
    if std::env::var_os("CHANX_UPDATE_GENERATED").is_some() {
        chanx_codegen::write(&directory, &files).unwrap();
    }
    let names: Vec<&str> = files.keys().map(String::as_str).collect();
    assert_eq!(names, ["channels.rs", "messages.rs", "mod.rs"]);
    for (name, source) in &files {
        let committed = std::fs::read_to_string(directory.join(name)).unwrap_or_default();
        assert!(committed == *source, "tests/chat_client/{name} is stale");
    }
    // What the page says is generated.
    let channels = &files["channels.rs"];
    for item in [
        "pub struct ChatClient {",
        "pub const ADDRESS: &'static str = \"/ws/chat/{room}\";",
        "pub async fn connect(base_url: &str, room: impl std::fmt::Display)",
        "pub async fn connect_with(",
        "pub async fn send(&self, message: impl ChatToServer)",
        "pub async fn receive(&self) -> chanx_client::Result<ChatIncoming>",
        "pub async fn receive_frame(&self)",
        "pub async fn request_ping(&self, message: PingMessage) -> chanx_client::Result<PongMessage>",
        "pub fn thread_topic(&self, thread_id: impl std::fmt::Display) -> ChatThreadTopic",
        "pub fn client(&self) -> &chanx_client::Client",
        "Other(chanx_client::Frame),",
    ] {
        assert!(channels.contains(item), "channels.rs lacks {item}");
    }
    // A handler that only broadcasts has no reply to wait for.
    assert!(!channels.contains("fn request_chat"));
}

#[test]
fn the_command_line_is_as_the_page_says() {
    let usage = include_str!("../../chanx-codegen/src/main.rs");
    for flag in [
        "\"-o\" | \"--out\"",
        "\"--no-rustfmt\"",
        "let mut out = \"chanx_gen\".to_string();",
    ] {
        assert!(usage.contains(flag), "{flag}");
    }
    assert!(PAGE.contains("| `-o dir`, `--out dir` | the output directory | `chanx_gen` |"));
}

mod typed {
    include!(concat!(env!("OUT_DIR"), "/clients_typed.rs"));

    #[tokio::test]
    async fn the_snippets_drive_the_server() {
        let base = super::serve().await;
        let ann = connect(&base, "ann").await.unwrap();
        let bob = connect(&base, "bob").await.unwrap();
        say_hi(&ann).await.unwrap();
        let notification = next_chat(&bob).await.unwrap();
        assert_eq!(
            (
                notification.payload.user.as_str(),
                notification.payload.message.as_str()
            ),
            ("ann", "hi")
        );

        assert_eq!(follow_thread(&ann).await.unwrap().payload.text, "first");
        an_empty_message_is_refused(&ann).await;
        a_visitor_without_a_name_is_turned_away(&base).await.unwrap();

        let url = Client::builder("http://example.com")
            .path("/ws/chat/{room}")
            .param("room", "a b")
            .query("name", "ann")
            .url()
            .unwrap();
        assert_eq!(url, "ws://example.com/ws/chat/a%20b?name=ann");
        assert_eq!(ann.close().await.code, Some(1000));
        assert!(bob.close_status().is_none());
    }
}

mod generated {
    use crate::chat_client;
    include!(concat!(env!("OUT_DIR"), "/clients_generated.rs"));

    #[tokio::test]
    async fn the_snippet_drives_the_server() {
        run(&super::serve().await).await.unwrap();
    }
}
