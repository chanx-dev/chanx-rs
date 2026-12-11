//! The test of docs/: every Rust snippet of the pages compiles (and the
//! runnable ones run) as a doctest, and tests/ assert the frames the pages show.
//!
//! ```text
//! cargo test -p chanx-docs-check
//! ```

pub mod tutorial;

/// What the tutorial's snippets have in scope: the imports of its `main.rs`
/// and the items earlier steps defined.
pub mod tutorial_prelude {
    pub use axum::extract::{Path, State};
    pub use axum::http::StatusCode;
    pub use axum::routing::post;
    pub use axum::{Json, Router};
    pub use chanx::asyncapi::{AsyncApi, Info};
    pub use chanx::{
        AuthError, Conn, Context, Engine, Message, Params, PingMessage, PongMessage, Publisher, Request,
        RouteOptions,
    };
    pub use schemars::JsonSchema;
    pub use serde::{Deserialize, Serialize};

    pub use crate::tutorial::*;
}

macro_rules! pages {
    ($($name:ident = $path:literal),* $(,)?) => {$(
        #[cfg(doctest)]
        #[doc = include_str!(concat!("../../../docs/", $path))]
        #[allow(dead_code)]
        struct $name;
    )*};
}

pages! {
    Index = "index.md",
    QuickStart = "introduction/quick-start.md",
    Why = "introduction/why.md",
    Tutorial = "tutorial/chat-server.md",
    GuideMessages = "guide/messages.md",
    GuideConsumers = "guide/consumers.md",
    GuideTopics = "guide/topics.md",
    GuideGroupsAndEvents = "guide/groups-and-events.md",
    GuideAuthentication = "guide/authentication.md",
    GuideErrors = "guide/errors.md",
    GuideTesting = "guide/testing.md",
    GuideAsyncApi = "guide/asyncapi.md",
    GuideConfiguration = "guide/configuration.md",
    GuideConcurrency = "guide/concurrency.md",
    GuideStreaming = "guide/streaming.md",
    GuideLogging = "guide/logging.md",
    FrameworkAxum = "frameworks/axum.md",
    FrameworkActix = "frameworks/actix-web.md",
    FrameworkWarp = "frameworks/warp.md",
    FrameworkPoem = "frameworks/poem.md",
    FrameworkSalvo = "frameworks/salvo.md",
    FrameworkRocket = "frameworks/rocket.md",
    FrameworkHyper = "frameworks/hyper.md",
    LayersIndex = "layers/index.md",
    LayersInMemory = "layers/in-memory.md",
    LayersRedis = "layers/redis.md",
    ReferenceProtocol = "reference/protocol.md",
    ReferenceClients = "reference/clients.md",
    ReferenceDifferences = "reference/differences.md",
}
