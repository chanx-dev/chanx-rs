# poem

`chanx-poem` mounts an engine's routes on a [poem](https://docs.rs/poem) route. Each
consumer becomes a GET endpoint, so poem's middleware, nesting and error handling apply
to the WebSocket handshake as to any request.

## Install

```toml
[dependencies]
chanx = "0.1"
chanx-poem = "0.1"
poem = { version = "3", features = ["server", "websocket"] }
tokio = { version = "1", features = ["full"] }
```

## A complete server

The server below has one socket, a middleware that identifies the user, the docs and a
graceful shutdown. The sections after it explain each part.

<!-- example: framework_poem -->
```rust,no_run
use std::sync::Arc;

use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Context, Engine, Message, RouteOptions};
use poem::listener::TcpListener;
use poem::{Endpoint, EndpointExt};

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

async fn user_from_header<E: Endpoint>(next: Arc<E>, mut request: poem::Request) -> poem::Result<E::Output> {
    let user = request.header("x-user").map(str::to_string);
    if let Some(user) = user {
        request.extensions_mut().insert(UserId(user));
    }
    next.call(request).await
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

    let app = chanx_poem::mount(poem::Route::new(), &engine);
    let app = chanx_poem::mount_docs(app, docs, "/asyncapi").around(user_from_header);

    let shutdown = async move {
        let _ = tokio::signal::ctrl_c().await;
        engine.shutdown().await;
    };
    poem::Server::new(TcpListener::bind("127.0.0.1:8000"))
        .run_with_graceful_shutdown(app, shutdown, None)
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

`chanx_poem::mount(route, &engine)` adds one GET endpoint per route mounted on the
engine at that moment to a `poem::Route` and returns it. Mount your consumers on the
engine first. A path such as `/ws/chat/{room}` is registered in poem's syntax,
`/ws/chat/:room`.

## Middleware values

The adapter copies the request's extensions into `chanx::Request::extensions`. Anything
a middleware stored with `request.extensions_mut().insert(value)` is available to the
consumer as `request.extension::<T>()`, and to `user_from_extension::<T>()`. Nothing has
to be declared.

Middleware added around the mounted route, with `around` or `with`, runs before the
upgrade and can refuse the handshake.

## Client IP

`request.client_ip` is poem's remote address when it is a socket address. Forwarding
headers are not read: behind a proxy, read the header yourself with
`request.header(...)`.

## Docs

`chanx_poem::mount_docs(route, docs, "/asyncapi")` adds the page at `/asyncapi`, the
JSON document at `/asyncapi.json` and YAML at `/asyncapi.yaml`.

## Graceful shutdown

Call `engine.shutdown()` in the future given to `run_with_graceful_shutdown`, as above.
It closes every socket with code 1001 and waits for their handlers and cleanup.

## Caveats

- The engine's `max_frame_size` is also given to poem as the maximum message and frame
  size.
- For an upgrade handler of your own, `chanx_poem::PoemTransport` wraps a poem
  `WebSocketStream`.
- The first subprotocol the client offers that the route accepts is echoed in the
  handshake response. See [Authentication](../guide/authentication.md#read-a-token).

See also: [Authentication](../guide/authentication.md),
[AsyncAPI](../guide/asyncapi.md), [Concurrency](../guide/concurrency.md#shut-down).
