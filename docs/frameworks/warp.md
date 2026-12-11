# warp

`chanx-warp` turns an engine's routes into [warp](https://docs.rs/warp) filters. Each
route becomes a path filter built from its pattern, and the result composes like any
other filter: under a prefix, next to other routes, behind `or`.

## Install

```toml
[dependencies]
chanx = "0.1"
chanx-warp = "0.1"
warp = { version = "0.4", features = ["server", "websocket"] }
tokio = { version = "1", features = ["full"] }
```

## A complete server

The server below has one socket, a filter that identifies the user, the docs and a
graceful shutdown. The sections after it explain each part.

<!-- example: framework_warp -->
```rust,no_run
use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Context, Engine, Message, RouteOptions};
use warp::Filter;
use warp::http::Extensions;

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route_with(
        "/ws/profile",
        ProfileConsumer,
        RouteOptions::new().user_from_extension::<UserId>(),
    )?;
    let docs = AsyncApi::new(&engine, Info::new("Profile", "1.0.0"));

    let user_from_header = warp::header::optional::<String>("x-user").map(|user: Option<String>| {
        let mut extensions = Extensions::new();
        if let Some(user) = user {
            extensions.insert(UserId(user));
        }
        extensions
    });
    let app = chanx_warp::routes_with(&engine, user_from_header)
        .or(chanx_warp::docs(docs, "/asyncapi"));

    warp::serve(app)
        .bind(([127, 0, 0, 1], 8000))
        .await
        .graceful(async move {
            let _ = tokio::signal::ctrl_c().await;
            engine.shutdown().await;
        })
        .run()
        .await;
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

`chanx_warp::routes(&engine)` returns one filter serving every route mounted on the
engine at that moment, and rejecting with not found for any other path. Mount your
consumers on the engine first.

warp takes the first filter that matches. The adapter orders the routes so the most
specific one wins: fewer parameters first, then the longer path. `/ws/room/lobby` is
served by a route `/ws/room/lobby` before `/ws/room/{room}`, whatever order you mounted
them in.

## Middleware values

warp has no middleware and does not expose a request's extensions as a whole. Use
`chanx_warp::routes_with(&engine, filter)` in place of `routes`. The filter extracts a
`warp::http::Extensions`, and what it puts there reaches `chanx::Request::extensions`,
where `request.extension::<T>()` and `user_from_extension::<T>()` find it.

The filter runs on a matched route, before the upgrade. It can reject, which refuses
the handshake. To pass on a value another part of your stack stored in the request's own
extensions, read it with `warp::ext::optional::<T>()` inside the filter.

## Client IP

`request.client_ip` is the peer address warp's server reports. Forwarding headers are
not read: behind a proxy, read the header yourself with `request.header(...)`.

## Docs

`chanx_warp::docs(docs, "/asyncapi")` is a filter serving the page at `/asyncapi`, the
JSON document at `/asyncapi.json` and YAML at `/asyncapi.yaml`.

## Graceful shutdown

Call `engine.shutdown()` in the future given to `graceful`, as above. It closes every
socket with code 1001 and waits for their handlers and cleanup.

## Caveats

- The engine's `max_frame_size` is also given to warp as the maximum message and frame
  size.
- For a `ws` filter of your own, `chanx_warp::WarpTransport` wraps a warp `WebSocket`.
- The first subprotocol the client offers that the route accepts is echoed in the
  handshake response. See [Authentication](../guide/authentication.md#read-a-token).

See also: [Authentication](../guide/authentication.md),
[AsyncAPI](../guide/asyncapi.md), [Concurrency](../guide/concurrency.md#shut-down).
