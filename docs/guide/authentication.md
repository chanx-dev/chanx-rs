# Authentication

A consumer authenticates a connection once, when it connects. This page shows how to
write the hook, read tokens, what the client sees, how to refuse a handshake before the
upgrade, how to reuse a user your framework's middleware already resolved, and how to
document the credential.

## Authenticate a connection

Add an `#[authenticate]` method. It gets the handshake request and returns the user, or
an `AuthError`:

<!-- example: auth -->
```rust
use chanx::auth;
use chanx::{AuthError, Context, Credential, Engine, Message, Request, RouteOptions, User};
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
struct Account {
    id: u64,
    name: String,
    #[serde(skip)]
    suspended: bool,
}

/// Stands in for a lookup in your database.
fn account_for(token: &str) -> Option<Account> {
    let (id, name, suspended) = match token {
        "ann-token" => (1, "ann", false),
        "bob-token" => (2, "bob", true),
        _ => return None,
    };
    Some(Account {
        id,
        name: name.to_string(),
        suspended,
    })
}

#[derive(Message)]
#[message(action = "whoami")]
struct WhoAmI;

#[derive(Message)]
#[message(action = "me")]
struct Me(String);

struct AccountConsumer;

#[chanx::consumer]
impl AccountConsumer {
    #[authenticate]
    async fn authenticate(&self, _ctx: &Context, request: &Request) -> Result<Account, AuthError> {
        let token = auth::require_token(request)?;
        let account = account_for(&token).ok_or_else(|| AuthError::unauthenticated("Invalid token."))?;
        if account.suspended {
            return Err(AuthError::forbidden("This account is suspended."));
        }
        Ok(account)
    }

    #[authentication_data]
    fn authentication_data(&self, _ctx: &Context, user: &User) -> Option<Account> {
        user.downcast_ref::<Account>().cloned()
    }

    #[credentials]
    fn credentials(&self) -> Vec<Credential> {
        auth::bearer_credentials()
    }

    #[ws_handler]
    async fn whoami(&self, ctx: &Context, _message: WhoAmI) -> chanx::Result<Me> {
        let account = ctx.user::<Account>().expect("the route authenticates");
        Ok(Me(account.name.clone()))
    }
}

fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route("/ws/account", AccountConsumer)?;
    engine.route_with(
        "/ws/guarded",
        AccountConsumer,
        RouteOptions::new().reject_before_upgrade(true),
    )?;
    Ok(())
}
```

What the hook returns becomes the connection's user. Read it back with
`ctx.user::<Account>()` or `conn.user::<Account>()`, which return `Option<Arc<Account>>`:
`None` when the route does not authenticate or the user is of another type.

The hook runs before the connection joins its groups, so `#[groups]` can use the user.
Handlers never run for a connection that failed authentication.

## What the client sees

A route that authenticates always sends an `authentication` message first, on success
and on failure.

On success, `status_code` is 200 and `data` is what `#[authentication_data]` returned,
or `null` without that hook. Connecting to `/ws/account?token=ann-token`:

```text
< {"action":"authentication","payload":{"status_code":200,"status_text":"OK","data":{"id":1,"name":"ann"}}}
```

On failure, the message carries the error's status and detail, and the server closes the
socket:

| Connection | Frame | Close code |
| --- | --- | --- |
| no token | `status_code` 401, `status_text` `"Authentication credentials were not provided."` | 4401 |
| `?token=nope` | `status_code` 401, `status_text` `"Invalid token."` | 4401 |
| `?token=bob-token` | `status_code` 403, `status_text` `"This account is suspended."` | 4403 |

```text
< {"action":"authentication","payload":{"status_code":403,"status_text":"This account is suspended.","data":null}}
```

The close code is 4000 plus the status when the status is between 400 and 599, and 4401
for any other. A client can tell from it that reconnecting with the same credentials is
pointless.

Build errors with these constructors:

| Constructor | Status | `status_text` when the detail is empty |
| --- | --- | --- |
| `AuthError::unauthenticated(detail)` | 401 | `Unauthorized` |
| `AuthError::forbidden(detail)` | 403 | `Forbidden` |
| `AuthError::new(status, detail)` | any | the detail as given |

A panic in the hook is reported to the client as status 500 with the text
`Internal Server Error` and close code 4500. The panic's message goes to the log only.

## Read a token

`chanx::auth` has helpers for bearer tokens:

| Function | Reads |
| --- | --- |
| `auth::bearer_token(request)` | the `Authorization: Bearer <token>` header |
| `auth::query_token(request, "token")` | a query parameter, the usual way from a browser, which cannot set headers on a WebSocket |
| `auth::subprotocol_token(request, "bearer")` | the value after `bearer` in `Sec-WebSocket-Protocol: bearer, <token>` |
| `auth::token(request)` | the three above, in that order, with the names shown |
| `auth::require_token(request)` | the same, or a 401 `AuthError` |

A browser closes a socket it offered subprotocols for unless the server echoes one of
them. To use the subprotocol form, accept the marker with
`Engine::builder().subprotocols(["bearer"])`, or for one route with
`RouteOptions::new().subprotocols(["bearer"])`. Every adapter then answers the handshake
with `Sec-WebSocket-Protocol: bearer`, the first subprotocol the client offered that the
route accepts, and `auth::subprotocol_token(request, "bearer")` or `auth::token(request)`
reads the token of a browser that connected with `new WebSocket(url, ["bearer", token])`.
Without the setting no subprotocol is echoed, and only clients that do not require one
can use this form.

For anything else, read the request yourself:

| Call | Returns |
| --- | --- |
| `request.header("x-api-key")` | a header, when it is valid UTF-8 |
| `request.cookie("session")` | a cookie |
| `request.query.get("name")` | a query parameter, decoded |
| `request.param("room")` | a path parameter, `""` when absent |
| `request.client_ip` | the peer address, when the adapter knows it |
| `request.extension::<T>()` | a value framework middleware stored on the request |
| `request.subprotocols()` | the subprotocols the client offered |

## Reject before the upgrade

By default the socket is accepted first and a failure is reported on it, as above. That
is the only way a browser can learn why: it cannot read the status of a refused
WebSocket handshake.

With `reject_before_upgrade`, authentication runs before the upgrade and a failure is
answered with a plain HTTP response. The socket is never opened:

```rust
use chanx::{Engine, RouteOptions};

let engine = Engine::builder().reject_before_upgrade(true).build();
let one_route = RouteOptions::new().reject_before_upgrade(true);
# let _ = (engine, one_route);
```

The response has the error's status and a JSON body. For `/ws/guarded` without a token:

```text
HTTP/1.1 401 Unauthorized
content-type: application/json

{"detail":"Authentication credentials were not provided."}
```

When authentication succeeds, the upgrade goes ahead and the client still receives the
`authentication` message with status 200.

## Reuse framework middleware

When your HTTP stack already resolves the user (a session layer, a JWT layer), let it.
Middleware around the chanx routes runs on the handshake like on any request. Have it
store the user in the request's extensions, and tell the route to take the user from
there:

```rust,no_run
use axum::extract::Request;
use axum::middleware::{self, Next};
use axum::response::Response;
use chanx::{Context, Engine, Message, RouteOptions};

#[derive(Clone)]
struct SessionUser(String);

async fn session(mut request: Request, next: Next) -> Response {
    // Resolve your session cookie or token here.
    let name = request
        .headers()
        .get("x-user")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if let Some(name) = name {
        request.extensions_mut().insert(SessionUser(name));
    }
    next.run(request).await
}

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
        let user = ctx.user::<SessionUser>().expect("the route authenticates");
        Ok(Me(user.0.clone()))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route_with(
        "/ws/profile",
        ProfileConsumer,
        RouteOptions::new().user_from_extension::<SessionUser>(),
    )?;

    let app = axum::Router::new()
        .merge(chanx_axum::router(&engine))
        .layer(middleware::from_fn(session));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app).await?;
    Ok(())
}
```

`user_from_extension::<T>()` makes the route authenticate: the `T` in the extensions
becomes the user, and a request without one fails with 401 `Unauthorized`. `T` must be
`Clone`. A consumer's own `#[authenticate]` hook takes precedence over it.

How a middleware value reaches the extensions differs per framework: some adapters copy
it for you, some need to be told which type to copy. Each
[framework page](../index.md#frameworks) shows it.

## Document the credential

The `#[credentials]` hook tells the AsyncAPI document where authentication reads its
credential. It does not change what `authenticate` does.

| Constructor | Documents |
| --- | --- |
| `Credential::header(name, description)` | a header |
| `Credential::query(name, description)` | a query parameter |
| `Credential::cookie(name, description)` | a cookie |
| `auth::bearer_credentials()` | the `Authorization` header and the `token` query parameter, what `auth::token` reads |

Each credential becomes a security scheme, and every operation of the channel lists
them. Any one of them is enough. For the consumer above, the document's
`components.securitySchemes` is:

```json
{
  "header_authorization": {
    "type": "httpApiKey",
    "name": "Authorization",
    "in": "header",
    "description": "Bearer token"
  },
  "query_token": {
    "type": "httpApiKey",
    "name": "token",
    "in": "query",
    "description": "Bearer token, for browsers"
  }
}
```

Next: [Errors](errors.md).
