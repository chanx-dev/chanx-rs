# hyper

`chanx-hyper` serves an engine on [hyper](https://docs.rs/hyper) alone, for a service
that has no web framework. Its service answers the engine's WebSocket routes and the
AsyncAPI docs, and 404 for everything else. It speaks HTTP/1 only.

## Install

```toml
[dependencies]
chanx = "0.1"
chanx-hyper = "0.1"
tokio = { version = "1", features = ["full"] }
```

## A complete server

The server below has one socket, a hook that identifies the user, the docs and a
graceful shutdown. The sections after it explain each part.

<!-- example: framework_hyper -->
```rust,no_run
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route_with(
        "/ws/profile",
        ProfileConsumer,
        RouteOptions::new().user_from_extension::<UserId>(),
    )?;
    let docs = AsyncApi::new(&engine, Info::new("Profile", "1.0.0"));

    let service = chanx_hyper::service(&engine)
        .docs(docs, "/asyncapi")
        .map_request(|parts| {
            let user = parts
                .headers
                .get("x-user")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            if let Some(user) = user {
                parts.extensions.insert(UserId(user));
            }
        });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    chanx_hyper::serve(listener, service, async {
        let _ = tokio::signal::ctrl_c().await;
    })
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

`chanx_hyper::service(&engine)` returns a `ChanxService`, a `hyper::service::Service`
for requests of any body type. There is no router: each request is matched against the
engine's routes with `engine.lookup`, where the most specific route wins (fewer
parameters, then the longer path). Routes mounted after the service was created are
served too.

A request to a WebSocket route that is not a WebSocket handshake is answered with
`426 Upgrade Required`. Any other path is answered with `404 Not Found`.

## Middleware values

There is no middleware. `map_request` takes a function that runs on every request head
before the adapter reads it. What it inserts into `parts.extensions` reaches
`chanx::Request::extensions`, where `request.extension::<T>()` and
`user_from_extension::<T>()` find it. The function can also rewrite the URI or the
headers. It cannot refuse a request.

## Client IP

`chanx_hyper::serve` sets `request.client_ip` to the peer address of each connection.
In an accept loop of your own, set it per connection with
`service.clone().remote_addr(addr)`.

## Docs

`.docs(docs, "/asyncapi")` makes the service answer the page at `/asyncapi`, the JSON
document at `/asyncapi.json` and YAML at `/asyncapi.yaml`.

## Graceful shutdown

`chanx_hyper::serve(listener, service, shutdown)` runs until the `shutdown` future
completes. Then it stops accepting connections, calls `engine.shutdown()` (every socket
closes with code 1001), and waits for the HTTP requests still open. You do not call
`engine.shutdown()` yourself. Pass `std::future::pending()` to serve forever.

## Caveats

- HTTP/1 only, and no TLS. For TLS, write the accept loop yourself: serve
  `ChanxService` on your TLS stream with hyper's `http1::Builder` and `with_upgrades()`.
- The service has no routes of its own besides the sockets and the docs. To serve other
  HTTP routes, call it from your own hyper service for the paths it should answer.
- The engine's `max_frame_size` is also given to tungstenite as the maximum message and
  frame size.
- `chanx_hyper::HyperTransport` wraps a tokio-tungstenite `WebSocketStream` over any
  stream, for an accept loop that does its own upgrade.
- The first subprotocol the client offers that the route accepts is echoed in the
  handshake response. See [Authentication](../guide/authentication.md#read-a-token).

See also: [Authentication](../guide/authentication.md),
[AsyncAPI](../guide/asyncapi.md), [Concurrency](../guide/concurrency.md#shut-down).
