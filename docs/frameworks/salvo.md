# salvo

`chanx-salvo` mounts an engine's routes on a [salvo](https://docs.rs/salvo) router. Each
consumer becomes a GET route, so salvo's hoops, filters and nesting apply to the
WebSocket handshake as to any request.

## Install

```toml
[dependencies]
chanx = "0.1"
chanx-salvo = "0.1"
salvo = { version = "1", features = ["websocket"] }
tokio = { version = "1", features = ["full"] }
```

`chanx-salvo` needs Rust 1.95 or later, because salvo does. The other chanx crates need
1.88.

## A complete server

The server below has one socket, a hoop that identifies the user, the docs and a
graceful shutdown. The sections after it explain each part.

<!-- example: framework_salvo -->
```rust,no_run
use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Context, Engine, Message, RouteOptions};
use salvo::prelude::{Depot, Listener, Router, Server, TcpListener, handler};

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

#[handler]
async fn user_from_header(request: &mut salvo::Request, depot: &mut Depot) {
    let user = request
        .headers()
        .get("x-user")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if let Some(user) = user {
        depot.insert_typed(UserId(user));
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

    let sockets = chanx_salvo::routes(&engine).depot::<UserId>().router();
    let router = Router::new()
        .push(Router::new().hoop(user_from_header).push(sockets))
        .push(chanx_salvo::docs(docs, "/asyncapi"));

    let acceptor = TcpListener::new("127.0.0.1:8000").bind().await;
    let server = Server::new(acceptor);
    let handle = server.handle();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        engine.shutdown().await;
        handle.stop_graceful(None);
    });
    server.serve(router).await;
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

`chanx_salvo::router(&engine)` returns a `Router` with one GET route per route mounted
on the engine at that moment. Mount your consumers on the engine first, then push the
router into your app's. `chanx_salvo::routes(&engine)` returns the same thing as a
builder with options to set before `.router()`.

## Middleware values

A hoop can leave a value in two places:

- In the request's extensions. The adapter copies them into
  `chanx::Request::extensions`, and nothing has to be declared.
- In the depot, with `depot.insert_typed(value)`, as above. The depot cannot be copied
  as a whole, so name each type: `chanx_salvo::routes(&engine).depot::<UserId>()`. The
  type must be `Clone`. Call `depot` once per type.

Either way, `request.extension::<T>()` and `user_from_extension::<T>()` find the value.

Hoops on the routers above the chanx router run before the upgrade and can refuse the
handshake.

## Client IP

`request.client_ip` is the remote address of the connection. Forwarding headers are not
read: behind a proxy, read the header yourself with `request.header(...)`.

## Docs

`chanx_salvo::docs(docs, "/asyncapi")` returns a router serving the page at `/asyncapi`,
the JSON document at `/asyncapi.json` and YAML at `/asyncapi.yaml`.

## Graceful shutdown

Take the server's handle before serving. On Ctrl-C call `engine.shutdown()`, which
closes every socket with code 1001 and waits for their handlers and cleanup, then stop
the server through the handle.

## Caveats

- Rust 1.95 or later.
- The engine's `max_frame_size` is also given to salvo as the maximum message and frame
  size.
- For an upgrade handler of your own, `chanx_salvo::SalvoTransport` wraps a salvo
  `WebSocket`.
- The first subprotocol the client offers that the route accepts is echoed in the
  handshake response. See [Authentication](../guide/authentication.md#read-a-token).

See also: [Authentication](../guide/authentication.md),
[AsyncAPI](../guide/asyncapi.md), [Concurrency](../guide/concurrency.md#shut-down).
