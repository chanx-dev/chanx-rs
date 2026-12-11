# actix-web

`chanx-actix` mounts an engine's routes on an [actix-web](https://docs.rs/actix-web)
app. Each consumer becomes a GET resource, so actix's middleware, guards and scopes
apply to the WebSocket handshake as to any request.

## Install

```toml
[dependencies]
chanx = "0.1"
chanx-actix = "0.1"
actix-web = "4"
```

## A complete server

The server below has one socket, a middleware that identifies the user, the docs and a
graceful shutdown. The sections after it explain each part.

<!-- example: framework_actix -->
```rust,no_run
use actix_web::body::MessageBody;
use actix_web::dev::{ServiceRequest, ServiceResponse};
use actix_web::middleware::{Next, from_fn};
use actix_web::{App, HttpMessage, HttpServer};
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

async fn user_from_header(
    request: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, actix_web::Error> {
    let user = request
        .headers()
        .get("x-user")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if let Some(user) = user {
        request.extensions_mut().insert(UserId(user));
    }
    next.call(request).await
}

#[actix_web::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route_with(
        "/ws/profile",
        ProfileConsumer,
        RouteOptions::new().user_from_extension::<UserId>(),
    )?;
    let docs = AsyncApi::new(&engine, Info::new("Profile", "1.0.0"));

    let app_engine = engine.clone();
    let server = HttpServer::new(move || {
        App::new()
            .wrap(from_fn(user_from_header))
            .service(chanx_actix::routes(&app_engine).extension::<UserId>())
            .service(chanx_actix::docs(docs.clone(), "/asyncapi"))
    })
    .bind("127.0.0.1:8000")?
    .disable_signals()
    .run();

    let handle = server.handle();
    actix_web::rt::spawn(async move {
        let _ = actix_web::rt::signal::ctrl_c().await;
        engine.shutdown().await;
        handle.stop(true).await;
    });
    server.await?;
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

`chanx_actix::routes(&engine)` is a service for `App::service`, `Scope::service` or
`ServiceConfig::service`. It registers one GET resource per route mounted on the engine.
The app factory runs once per worker, so mount your consumers on the engine before you
build the server, and move a clone of the engine into the factory.

## Middleware values

actix-web keeps its own request extensions, which cannot be copied as a whole. Name each
type the socket needs: `chanx_actix::routes(&engine).extension::<UserId>()` copies the
`UserId` a middleware stored with `request.extensions_mut().insert(...)` into
`chanx::Request::extensions`. From there `request.extension::<UserId>()` and
`user_from_extension::<UserId>()` find it. The type must be `Clone`. Call `extension`
once per type.

Middleware wrapped around the service runs before the upgrade and can refuse the
handshake.

## Client IP

`request.client_ip` is the peer address of the connection. Forwarding headers are not
read: behind a proxy, read the header yourself with `request.header(...)`.

## Docs

`chanx_actix::docs(docs, "/asyncapi")` is a service with three resources: the page at
`/asyncapi`, the JSON document at `/asyncapi.json` and YAML at `/asyncapi.yaml`.

## Graceful shutdown

Take over the signal handling so the sockets close first: `disable_signals()`, then on
Ctrl-C call `engine.shutdown()`, which closes every socket with code 1001 and waits for
their handlers and cleanup, and then stop the server through its handle.

## Caveats

- A connection is served on the actix worker thread that accepted it. A handler that
  blocks the thread holds up every connection of that worker.
- The engine's `max_frame_size` is also given to actix-ws as the maximum frame size, and
  as the maximum size of a message split over continuation frames.
- actix-web 4 uses version 0.2 of the `http` crate and chanx version 1. The adapter
  copies the headers; header values of your own types are not shared between the two.
- For an upgrade handler of your own, `chanx_actix::ActixTransport::new(session,
  stream)` wraps an actix-ws session. Create it inside a handler: it spawns a task on
  the current worker.
- The first subprotocol the client offers that the route accepts is echoed in the
  handshake response. See [Authentication](../guide/authentication.md#read-a-token).

See also: [Authentication](../guide/authentication.md),
[AsyncAPI](../guide/asyncapi.md), [Concurrency](../guide/concurrency.md#shut-down).
