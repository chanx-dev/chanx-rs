//! What the two benchmark servers share: the wire format of
//! python-websocket-benchmark (its `servers/messages.py`), the command line,
//! the runtime and the listener.
//!
//! ```text
//! cargo build --release -p chanx-example-bench
//! target/release/bench-raw-axum --port 9151 [--threads 1]
//! target/release/bench-chanx-axum --port 9152 [--threads 1] [--layer redis] [--log-messages]
//! ```

use std::net::Ipv4Addr;

use axum::Router;
use axum::serve::ListenerExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const ECHO_RESPONSE_ACTION: &str = "echo_response";
pub const BROADCAST_EVENT_ACTION: &str = "broadcast_event";
pub const BROADCAST_GROUP: &str = "bench";

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct EchoPayload {
    pub data: String,
    #[serde(default)]
    pub ts: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LayerKind {
    Memory,
    Redis,
}

impl LayerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Redis => "redis",
        }
    }
}

/// The settings of one server. A flag wins over its environment variable, and
/// the variables are the ones the Python servers of the benchmark read.
#[derive(Debug, Clone)]
pub struct Options {
    /// `--port`, `BENCH_PORT`.
    pub port: u16,
    /// `--threads`, `BENCH_THREADS`: tokio worker threads. Unset means one per core.
    pub threads: Option<usize>,
    /// `--layer`, `BENCH_LAYER`: `memory` (default) or `redis`.
    pub layer: LayerKind,
    /// `--redis-url`, `REDIS_URL`.
    pub redis_url: String,
    /// `--log-messages`, or `BENCH_CHANX_CFG=logging`.
    pub log_messages: bool,
}

impl Options {
    pub fn from_env() -> Result<Self, String> {
        let args: Vec<String> = std::env::args().skip(1).collect();
        Self::parse(&args, |name| std::env::var(name).ok())
    }

    fn parse(args: &[String], env: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mut port = env("BENCH_PORT");
        let mut threads = env("BENCH_THREADS");
        let mut layer = env("BENCH_LAYER");
        let mut redis_url = env("REDIS_URL");
        let mut log_messages = env("BENCH_CHANX_CFG").as_deref() == Some("logging");

        let mut args = args.iter();
        while let Some(flag) = args.next() {
            let mut value = || args.next().cloned().ok_or(format!("{flag} needs a value"));
            match flag.as_str() {
                "--port" => port = Some(value()?),
                "--threads" => threads = Some(value()?),
                "--layer" => layer = Some(value()?),
                "--redis-url" => redis_url = Some(value()?),
                "--log-messages" => log_messages = true,
                other => return Err(format!("unknown flag {other}")),
            }
        }

        let port = port.as_deref().unwrap_or("8000");
        let threads = match threads.as_deref() {
            None | Some("" | "0") => None,
            Some(count) => Some(count.parse().map_err(|_| format!("bad thread count {count}"))?),
        };
        let layer = match layer.as_deref() {
            None | Some("memory") => LayerKind::Memory,
            Some("redis") => LayerKind::Redis,
            Some(other) => return Err(format!("unknown layer {other}")),
        };
        Ok(Self {
            port: port.parse().map_err(|_| format!("bad port {port}"))?,
            threads,
            layer,
            redis_url: redis_url.unwrap_or_else(|| "redis://127.0.0.1:6399".to_string()),
            log_messages,
        })
    }

    pub fn runtime(&self) -> std::io::Result<tokio::runtime::Runtime> {
        let mut builder = tokio::runtime::Builder::new_multi_thread();
        builder.enable_all();
        if let Some(threads) = self.threads {
            builder.worker_threads(threads);
        }
        builder.build()
    }

    pub fn threads_label(&self) -> String {
        self.threads
            .map_or_else(|| "default".to_string(), |threads| threads.to_string())
    }
}

pub async fn serve(port: u16, app: Router) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port))
        .await?
        // asyncio sets TCP_NODELAY on every socket, so the Python servers run with it.
        .tap_io(|stream| {
            let _ = stream.set_nodelay(true);
        });
    axum::serve(listener, app).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str], env: &[(&str, &str)]) -> Result<Options, String> {
        let args: Vec<String> = args.iter().map(ToString::to_string).collect();
        Options::parse(&args, |name| {
            env.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        })
    }

    #[test]
    fn defaults() {
        let options = parse(&[], &[]).unwrap();
        assert_eq!(options.port, 8000);
        assert_eq!(options.threads, None);
        assert_eq!(options.layer, LayerKind::Memory);
        assert_eq!(options.redis_url, "redis://127.0.0.1:6399");
        assert!(!options.log_messages);
    }

    #[test]
    fn environment_of_the_python_servers() {
        let env = [
            ("BENCH_LAYER", "redis"),
            ("REDIS_URL", "redis://127.0.0.1:6395"),
            ("BENCH_CHANX_CFG", "logging"),
        ];
        let options = parse(&[], &env).unwrap();
        assert_eq!(options.layer, LayerKind::Redis);
        assert_eq!(options.redis_url, "redis://127.0.0.1:6395");
        assert!(options.log_messages);
    }

    #[test]
    fn flags_win_over_the_environment() {
        let env = [
            ("BENCH_PORT", "1"),
            ("BENCH_THREADS", "8"),
            ("BENCH_LAYER", "redis"),
        ];
        let options = parse(&["--port", "9152", "--threads", "1", "--layer", "memory"], &env).unwrap();
        assert_eq!(options.port, 9152);
        assert_eq!(options.threads, Some(1));
        assert_eq!(options.layer, LayerKind::Memory);
    }

    #[test]
    fn mistakes_are_refused() {
        assert!(parse(&["--port"], &[]).is_err());
        assert!(parse(&["--layer", "kafka"], &[]).is_err());
        assert!(parse(&["--workers", "4"], &[]).is_err());
    }
}
