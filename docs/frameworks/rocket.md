# Rocket

`chanx-rocket` mounts an engine's routes on a [Rocket](https://rocket.rs) instance. Each
consumer becomes a GET route, so Rocket's fairings, catchers and mount points apply to
the WebSocket handshake as to any request.

## Install

```toml
[dependencies]
chanx = "0.1"
chanx-rocket = "0.1"
rocket = "0.5"
```

## A complete server

The server below has one socket, a fairing that identifies the user, the docs and a
graceful shutdown. The sections after it explain each part.

<!-- example: framework_rocket -->
```rust,no_run
use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Context, Engine, Message, RouteOptions};
use rocket::fairing::AdHoc;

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

#[rocket::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route_with(
        "/ws/profile",
        ProfileConsumer,
        RouteOptions::new().user_from_extension::<UserId>(),
    )?;
    let docs = AsyncApi::new(&engine, Info::new("Profile", "1.0.0"));

    let user_from_header = AdHoc::on_request("user from header", |request, _| {
        Box::pin(async move {
            if let Some(user) = request.headers().get_one("x-user") {
                request.local_cache(|| Some(UserId(user.to_string())));
            }
        })
    });
    let closing = engine.clone();
    let close_sockets = AdHoc::on_shutdown("close the sockets", |_| {
        Box::pin(async move { closing.shutdown().await })
    });

    rocket::build()
        .attach(user_from_header)
        .attach(close_sockets)
        .mount("/", chanx_rocket::routes(&engine).local_cache::<UserId>())
        .mount("/", chanx_rocket::docs(docs, "/asyncapi"))
        .launch()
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

`chanx_rocket::routes(&engine)` converts into one GET route per route mounted on the
engine at that moment. Mount your consumers on the engine first, then pass it to
`Rocket::mount`. A path such as `/ws/chat/{room}` is registered in Rocket's syntax,
`/ws/chat/<room>`.

## Middleware values

Rocket has no request extensions. A fairing keeps a value in the request-local cache,
and the adapter copies the types you name into `chanx::Request::extensions`:

- The fairing caches an `Option<T>`: `request.local_cache(|| Some(user))`. Rocket's
  cache cannot be read without filling it, so the adapter reads it as an `Option<T>`
  and a plain `T` would not be found.
- `chanx_rocket::routes(&engine).local_cache::<UserId>()` names the type. It must be
  `Clone`. Call `local_cache` once per type.

From there `request.extension::<UserId>()` and `user_from_extension::<UserId>()` find
it.

## Client IP

`request.client_ip` is the remote address of the connection. Forwarding headers are not
read: behind a proxy, read the header yourself with `request.header(...)`.

## Docs

`chanx_rocket::docs(docs, "/asyncapi")` returns three routes: the page at `/asyncapi`,
the JSON document at `/asyncapi.json` and YAML at `/asyncapi.yaml`.

## Graceful shutdown

Rocket handles Ctrl-C itself. Attach a shutdown fairing that calls `engine.shutdown()`,
as above: it closes every socket with code 1001 and waits for their handlers and
cleanup.

## Caveats

- A failed authentication on a route with `reject_before_upgrade` is answered with the
  error's status and JSON body by the adapter, not by a Rocket catcher.
- The engine's `max_frame_size` is also given to rocket_ws as the maximum message and
  frame size.
- For a `WebSocket::channel` route of your own, `chanx_rocket::RocketTransport` wraps
  the rocket_ws stream.
- The first subprotocol the client offers that the route accepts is echoed in the
  handshake response. See [Authentication](../guide/authentication.md#read-a-token).

See also: [Authentication](../guide/authentication.md),
[AsyncAPI](../guide/asyncapi.md), [Concurrency](../guide/concurrency.md#shut-down).
