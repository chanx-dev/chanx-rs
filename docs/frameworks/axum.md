# axum

`chanx-axum` mounts an engine's routes on an [axum](https://docs.rs/axum) router. Each
consumer becomes a GET route, so axum's middleware, nesting and fallbacks apply to the
WebSocket handshake as to any request.

## Install

```toml
[dependencies]
chanx = "201"
chanx-axum = "201"
axum = { version = "0.8", features = ["ws"] }
tokio = { version = "1", features = ["full"] }
```

## A complete server

The server below has one socket, a middleware that identifies the user, the docs and a
graceful shutdown. The sections after it explain each part.

<!-- example: framework_axum -->
```rust,no_run
use std::net::SocketAddr;

use axum::extract::Request;
use axum::middleware::{self, Next};
use axum::response::Response;
use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Context, Engine, Message, RouteOptions};

/// What the middleware stores for the socket.
#[derive(Clone)]
struct UserId(String);

#[derive(Message)]
#[message(action = "whoami")]
struct WhoAmI;

#[derive(Message)]
#[message(action = "me")]
struct Me(String);

struct ProfileConsumer;

#[chanx::consumer]
impl ProfileConsumer {
    #[ws_handler]
    async fn whoami(&self, ctx: &Context, _message: WhoAmI) -> chanx::Result<Me> {
        let user = ctx.user::<UserId>().expect("the route authenticates");
        let ip = ctx.conn().request().client_ip.clone().unwrap_or_default();
        Ok(Me(format!("{} from {ip}", user.0)))
    }
}

async fn user_from_header(mut request: Request, next: Next) -> Response {
    let user = request
        .headers()
        .get("x-user")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if let Some(user) = user {
        request.extensions_mut().insert(UserId(user));
    }
    next.run(request).await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route_with(
        "/ws/profile",
        ProfileConsumer,
        RouteOptions::new().user_from_extension::<UserId>(),
    )?;
    let docs = AsyncApi::new(&engine, Info::new("Profile", "1.0.0"));

    let app = axum::Router::new()
        .merge(chanx_axum::router(&engine))
        .layer(middleware::from_fn(user_from_header))
        .merge(chanx_axum::docs(docs, "/asyncapi"));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            engine.shutdown().await;
        })
        .await?;
    Ok(())
}
```

## Try it

```bash
cargo run
websocat -H 'x-user: ann' ws://127.0.0.1:8000/ws/profile
```

```text
< {"action":"authentication","payload":{"status_code":200,"status_text":"OK","data":null}}
> {"action": "whoami"}
< {"action":"me","payload":"ann from 127.0.0.1"}
```

Without the `x-user` header the middleware stores nothing, and the route refuses the
connection: the client receives an `authentication` message with status 401 and the
socket closes with code 4401.

The docs are at <http://127.0.0.1:8000/asyncapi>.

## Mount the routes

`chanx_axum::router(&engine)` returns a `Router` with one GET route per route mounted on
the engine at that moment. Mount your consumers on the engine first, then build the
router. Merge it into your app or nest it under a prefix: `chanx::Request::path` is the
full path either way.

The router is generic over the state, so it merges into a `Router<S>` of any state type.

## Middleware values

The adapter copies the request's extensions into `chanx::Request::extensions`. Anything
a layer stored with `request.extensions_mut().insert(value)` is available to the
consumer as `request.extension::<T>()`, and to `user_from_extension::<T>()`. Nothing has
to be declared.

A layer runs on the handshake when it is added after the chanx router is merged, as
`user_from_header` above. It can also refuse the handshake with an HTTP response of its
own.

## Client IP

`request.client_ip` is the peer address, read from `ConnectInfo<SocketAddr>`. It is set
only when the app is served with
`into_make_service_with_connect_info::<SocketAddr>()`, as above. Otherwise it is `None`.
Forwarding headers such as `X-Forwarded-For` are not read: behind a proxy, read the
header yourself with `request.header(...)`.

## Docs

`chanx_axum::docs(docs, "/asyncapi")` returns a router serving the page at `/asyncapi`,
the JSON document at `/asyncapi.json` and YAML at `/asyncapi.yaml`.

## Graceful shutdown

axum does not track upgraded connections, so its graceful shutdown alone would leave the
sockets open. Call `engine.shutdown()` in the shutdown future, as above: it closes every
socket with code 1001 and waits for their handlers and cleanup.

## Caveats

- The engine's `max_frame_size` is also given to axum as the maximum message and frame
  size.
- For an upgrade handler of your own, `chanx_axum::AxumTransport` wraps an axum
  `WebSocket`. Build a `chanx::Request`, then call `engine.serve(&route, transport,
  request)`.
- The first subprotocol the client offers that the route accepts is echoed in the
  handshake response. See [Authentication](../guide/authentication.md#read-a-token).

See also: [Authentication](../guide/authentication.md),
[AsyncAPI](../guide/asyncapi.md), [Concurrency](../guide/concurrency.md#shut-down).
