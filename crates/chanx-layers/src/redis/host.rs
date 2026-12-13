//! Where the connections of one entry of the shard ring come from.

use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use redis::aio::MultiplexedConnection;
use redis::{
    AsyncConnectionConfig, Client, Cmd, ErrorKind, FromRedisValue, Pipeline, RedisError, RedisResult,
    ServerErrorKind,
};
use tokio::time::timeout;

use super::backend;
use crate::util::lock;
use crate::{LayerError, Result};

pub(super) const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const RESPONSE_TIMEOUT: Duration = Duration::from_secs(3);

#[cfg(feature = "redis-sentinel")]
type Sentinel = std::sync::Arc<tokio::sync::Mutex<redis::sentinel::SentinelClient>>;

/// One entry of the shard ring: a URL, a ready `redis::Client`, or a master
/// found through Redis Sentinel.
#[derive(Clone)]
pub struct RedisHost(Kind);

#[derive(Clone)]
enum Kind {
    Url(String),
    Ready(Source),
}

/// A master behind Redis Sentinel, as the `sentinels` / `master_name` host
/// dict of channels_redis.
#[cfg(feature = "redis-sentinel")]
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct RedisSentinelOptions {
    /// Sentinel URLs (redis://host:26379). Credentials in a URL are those of
    /// the Sentinel itself (Python's `sentinel_kwargs`).
    pub sentinels: Vec<String>,
    pub master_name: String,
    /// Database, username and password of the master.
    pub db: i64,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[cfg(feature = "redis-sentinel")]
impl RedisSentinelOptions {
    /// The master `master_name` as these Sentinels know it.
    pub fn new(
        sentinels: impl IntoIterator<Item = impl Into<String>>,
        master_name: impl Into<String>,
    ) -> Self {
        Self {
            sentinels: sentinels.into_iter().map(Into::into).collect(),
            master_name: master_name.into(),
            ..Self::default()
        }
    }

    /// Sets [`db`](Self::db).
    pub fn db(mut self, db: i64) -> Self {
        self.db = db;
        self
    }

    /// Sets [`username`](Self::username).
    pub fn username(mut self, username: impl Into<String>) -> Self {
        self.username = Some(username.into());
        self
    }

    /// Sets [`password`](Self::password).
    pub fn password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }
}

impl RedisHost {
    /// redis://, unix:// and, with the `redis-tls` feature, rediss://.
    pub fn url(url: impl Into<String>) -> Self {
        Self(Kind::Url(url.into()))
    }

    /// A client built by the caller, for TLS certificates or other settings a
    /// URL cannot carry.
    pub fn client(client: Client) -> Self {
        Self(Kind::Ready(Source::Client(Box::new(client))))
    }

    /// The current master of `master_name`, asked again on every reconnect.
    #[cfg(feature = "redis-sentinel")]
    pub fn sentinel(options: RedisSentinelOptions) -> Result<Self> {
        use redis::sentinel::{SentinelClient, SentinelNodeConnectionInfo, SentinelServerType};

        let mut master = redis::RedisConnectionInfo::default().set_db(options.db);
        if let Some(username) = &options.username {
            master = master.set_username(username);
        }
        if let Some(password) = &options.password {
            master = master.set_password(password);
        }
        let node = SentinelNodeConnectionInfo::default().set_redis_connection_info(master);
        for sentinel in &options.sentinels {
            tls::check(sentinel)?;
        }
        SentinelClient::build(
            options.sentinels,
            options.master_name,
            Some(node),
            SentinelServerType::Master,
        )
        .map(Self::sentinel_client)
        .map_err(|e| backend(format!("sentinel: {e}")))
    }

    /// A Sentinel client built by the caller, for TLS or other settings.
    #[cfg(feature = "redis-sentinel")]
    pub fn sentinel_client(client: redis::sentinel::SentinelClient) -> Self {
        let client = std::sync::Arc::new(tokio::sync::Mutex::new(client));
        Self(Kind::Ready(Source::Sentinel(client)))
    }

    pub(super) fn open(&self, index: usize) -> Result<Source> {
        match &self.0 {
            Kind::Url(url) => {
                tls::check(url)?;
                Client::open(url.as_str())
                    .map(|client| Source::Client(Box::new(client)))
                    .map_err(|e| backend(format!("host {index}: {e}")))
            }
            Kind::Ready(source) => Ok(source.clone()),
        }
    }
}

impl From<&str> for RedisHost {
    fn from(url: &str) -> Self {
        Self::url(url)
    }
}

impl From<String> for RedisHost {
    fn from(url: String) -> Self {
        Self::url(url)
    }
}

impl From<Client> for RedisHost {
    fn from(client: Client) -> Self {
        Self::client(client)
    }
}

#[cfg(feature = "redis-sentinel")]
impl From<redis::sentinel::SentinelClient> for RedisHost {
    fn from(client: redis::sentinel::SentinelClient) -> Self {
        Self::sentinel_client(client)
    }
}

impl fmt::Debug for RedisHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // URLs can carry passwords.
        f.write_str(match &self.0 {
            Kind::Url(_) => "RedisHost(url)",
            Kind::Ready(Source::Client(_)) => "RedisHost(client)",
            #[cfg(feature = "redis-sentinel")]
            Kind::Ready(Source::Sentinel(_)) => "RedisHost(sentinel)",
        })
    }
}

/// The hosts of a layer: `clients` when given, else `hosts`, else `default`.
pub(super) fn sources(
    clients: Vec<RedisHost>,
    hosts: Vec<String>,
    default: Vec<String>,
) -> Result<Vec<Source>> {
    let hosts = if !clients.is_empty() {
        clients
    } else if hosts.is_empty() {
        default.into_iter().map(RedisHost::url).collect()
    } else {
        hosts.into_iter().map(RedisHost::url).collect()
    };
    tls::prepare();
    hosts
        .iter()
        .enumerate()
        .map(|(index, host)| host.open(index))
        .collect()
}

mod tls {
    /// Fails on a TLS URL when the build cannot connect to it.
    pub(super) fn check(url: &str) -> crate::Result<()> {
        let tls = matches!(url.split_once("://"), Some(("rediss" | "valkeys", _)));
        if tls && !cfg!(feature = "redis-tls") {
            return Err(super::backend(
                "a rediss:// host needs the `redis-tls` feature of chanx-layers",
            ));
        }
        Ok(())
    }

    /// rustls needs a process-wide crypto provider: ring is installed unless
    /// the application chose one already.
    pub(super) fn prepare() {
        #[cfg(feature = "redis-tls")]
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            let _ = rustls::crypto::ring::default_provider().install_default();
        }
    }
}

/// Yields the client to connect with, resolved again for every connection.
#[derive(Clone)]
pub(super) enum Source {
    Client(Box<Client>),
    #[cfg(feature = "redis-sentinel")]
    Sentinel(Sentinel),
}

impl Source {
    pub(super) async fn client(&self) -> RedisResult<Client> {
        match self {
            Self::Client(client) => Ok(Client::clone(client)),
            #[cfg(feature = "redis-sentinel")]
            Self::Sentinel(sentinel) => sentinel.lock().await.async_get_client().await,
        }
    }
}

/// READONLY counts: the server was demoted, and the master is elsewhere now.
pub(super) fn lost_connection(error: &RedisError) -> bool {
    error.is_io_error()
        || error.is_connection_dropped()
        || error.is_unrecoverable_error()
        || error.kind() == ErrorKind::Server(ServerErrorKind::ReadOnly)
}

/// A command or a pipeline.
pub(super) trait Query: Sync {
    fn run<T: FromRedisValue + Send>(
        &self,
        connection: &mut MultiplexedConnection,
    ) -> impl Future<Output = RedisResult<T>> + Send;
}

impl Query for Cmd {
    async fn run<T: FromRedisValue + Send>(&self, connection: &mut MultiplexedConnection) -> RedisResult<T> {
        self.query_async(connection).await
    }
}

impl Query for Pipeline {
    async fn run<T: FromRedisValue + Send>(&self, connection: &mut MultiplexedConnection) -> RedisResult<T> {
        self.query_async(connection).await
    }
}

#[derive(Default)]
struct Cached {
    /// Tells a connection from the one that replaced it.
    id: u64,
    connection: Option<MultiplexedConnection>,
    closed: bool,
}

/// A connection opened on first use and replaced once it is lost.
pub(super) struct Connector {
    source: Source,
    response_timeout: Duration,
    cached: Mutex<Cached>,
    /// One caller connects, the others wait for its connection.
    connecting: tokio::sync::Mutex<()>,
}

impl Connector {
    pub(super) fn new(source: Source, response_timeout: Duration) -> Self {
        Self {
            source,
            response_timeout,
            cached: Mutex::default(),
            connecting: tokio::sync::Mutex::new(()),
        }
    }

    fn cached(&self) -> Result<Option<(u64, MultiplexedConnection)>> {
        let cached = lock(&self.cached);
        if cached.closed {
            return Err(LayerError::Closed);
        }
        Ok(cached
            .connection
            .clone()
            .map(|connection| (cached.id, connection)))
    }

    /// Returns the connection, its id, and whether this call opened it.
    async fn connection(&self) -> Result<(u64, MultiplexedConnection, bool)> {
        if let Some((id, connection)) = self.cached()? {
            return Ok((id, connection, false));
        }
        let _connecting = self.connecting.lock().await;
        if let Some((id, connection)) = self.cached()? {
            return Ok((id, connection, false));
        }
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(CONNECT_TIMEOUT))
            .set_response_timeout(Some(self.response_timeout));
        let connect = async {
            let client = self.source.client().await?;
            client.get_multiplexed_async_connection_with_config(&config).await
        };
        let connection = match timeout(CONNECT_TIMEOUT, connect).await {
            Ok(connected) => connected.map_err(backend)?,
            Err(_) => return Err(backend(format!("no connection within {CONNECT_TIMEOUT:?}"))),
        };
        let mut cached = lock(&self.cached);
        if cached.closed {
            return Err(LayerError::Closed);
        }
        cached.id += 1;
        cached.connection = Some(connection.clone());
        Ok((cached.id, connection, true))
    }

    fn forget(&self, id: u64) {
        let mut cached = lock(&self.cached);
        if cached.id == id {
            cached.connection = None;
        }
    }

    /// Runs a query, once more on a new connection when the cached one turns
    /// out to be gone (a restarted server, an idle timeout).
    pub(super) async fn query<T: FromRedisValue + Send>(&self, query: &impl Query) -> Result<T> {
        let (id, mut connection, fresh) = self.connection().await?;
        let error = match query.run(&mut connection).await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if !lost_connection(&error) {
            return Err(backend(error));
        }
        self.forget(id);
        // Not after a timeout: the server may still run the command, and a second
        // PUBLISH would deliver the message twice.
        if fresh || error.is_timeout() {
            return Err(backend(error));
        }
        let (id, mut connection, _) = self.connection().await?;
        query.run(&mut connection).await.map_err(|error| {
            if lost_connection(&error) {
                self.forget(id);
            }
            backend(error)
        })
    }

    pub(super) fn close(&self) {
        let mut cached = lock(&self.cached);
        cached.closed = true;
        cached.connection = None;
    }
}
