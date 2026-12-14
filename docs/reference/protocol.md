# Protocol

This page describes what chanx-rs sends and accepts on a WebSocket and on a channel
layer. It is the same protocol the Python, JavaScript and Go implementations speak.
Constants for the names on this page are in `chanx::protocol`.

In the examples, lines starting with `>` are sent by the client and lines starting with
`<` by the server.

## Frames

A frame is a WebSocket text message holding one JSON object. The object is flat: the
envelope fields sit next to `action` and `payload`.

| Field | Type | Set by | Meaning |
| --- | --- | --- | --- |
| `action` | string | both | which message this is |
| `payload` | any JSON value | both | the message's data. `null` or absent for a message without one |
| `version` | integer | both | the envelope version, `1` |
| `topic` | string | both | the topic the frame belongs to |
| `ref` | string | client, echoed by the server | a correlation id |
| `seq` | integer | server | a sequence number assigned by the publisher of a topic event |

```text
> {"action": "ping", "ref": "1"}
< {"action":"pong","payload":null,"version":1,"ref":"1"}
```

### Frames the server sends

- The fields are written in this order: `action`, `payload`, `version`, `topic`, `ref`,
  `seq`.
- `payload` is always present, `null` for a message without one.
- `version` is present when the frame has a `ref` or a `topic`.
- `ref` is present on a reply to a frame that had one. Frames the server initiates, such
  as events, group messages and what `on_subscribe` sends, have none.
- `topic` is present on everything sent inside a topic.
- `seq` is present only inside a topic, when the publisher set one.

```text
> {"action": "ping"}
< {"action":"pong","payload":null}
```

### Frames the server accepts

A frame is handled in this order. The first failure answers an `error` frame and stops.

1. A binary frame is refused: `Invalid JSON: binary frames are not supported`.
2. The text must be JSON, and the JSON must be an object.
3. The envelope is checked. `version` and `seq` must be integers, read leniently: `12`,
   `"12"`, `"1_000"`, `"12.0"`, `2.0` and `true` are accepted, `1.5` and `"x"` are not.
   `topic` and `ref` must be strings. A `null` counts as absent, except for
   `version`, where it is an error. All envelope problems
   are reported together. The value of `version` is not compared with anything.
4. The envelope fields are set aside. With `camelize`, the remaining keys are converted
   to snake_case. Keys that are neither envelope fields nor `action` or `payload` are
   ignored.
5. Without a `topic`, the frame goes to the consumer's handlers. With one, it is a
   `subscribe`, an `unsubscribe`, or a frame for the handlers of that subscription. A
   topic the connection is not subscribed to is a `not-subscribed` error. An empty
   string is still a topic.
6. The `action` selects the handler. An unknown or missing action is a validation
   error.
7. The `payload` is validated against the handler's message, strictly: no conversion
   between strings, numbers and booleans, except that a float without a fractional part
   is accepted for an integer.
8. The handler runs. What it returns is sent with the frame's `ref`.

A connection survives every error on this list. Only a frame larger than
`max_frame_size` closes it.

## Framework actions

These actions are reserved by the protocol.

| Action | Direction | Payload | Meaning |
| --- | --- | --- | --- |
| `ping` | client to server | none | ask for a `pong`. Handled only when a consumer has a handler for `PingMessage` |
| `pong` | server to client | none | the answer |
| `error` | server to client | see [Error payloads](#error-payloads) | a frame could not be handled |
| `authentication` | server to client | `{status_code, status_text, data}` | the result of authentication, first frame on a route that authenticates |
| `complete` | server to client | none | a frame was handled. With `send_completion` |
| `event_complete` | server to client | none | an event was handled. With `send_completion` |
| `group_complete` | server to client | none | a group message was forwarded. With `send_completion` |
| `subscribe` | client to server | none | subscribe to the frame's `topic` |
| `subscribed` | server to client | none | the subscription is confirmed |
| `unsubscribe` | client to server | none | unsubscribe from the frame's `topic` |
| `unsubscribed` | server to client | none | confirmed, also when there was no subscription |

### The authentication message

```text
< {"action":"authentication","payload":{"status_code":200,"status_text":"OK","data":{"id":1,"name":"ann"}}}
< {"action":"authentication","payload":{"status_code":403,"status_text":"This account is suspended.","data":null}}
```

| Field | Meaning |
| --- | --- |
| `status_code` | 200 on success, else the status of the failure, usually 401 or 403 |
| `status_text` | `OK`, or the failure's detail |
| `data` | what the server chose to show of the user, or `null` |

After a failure the server closes the socket, see [Close codes](#close-codes).

## Topic frames

```text
> {"action": "subscribe", "topic": "ticker:ACME", "ref": "s1"}
< {"action":"subscribed","payload":null,"version":1,"topic":"ticker:ACME","ref":"s1"}
< {"action":"price_update","payload":{"symbol":"ACME","price":100.0},"version":1,"topic":"ticker:ACME"}
> {"action": "quote", "topic": "ticker:ACME", "payload": {"price": 101.5}}
< {"action":"price_update","payload":{"symbol":"ACME","price":101.5},"version":1,"topic":"ticker:ACME"}
> {"action": "unsubscribe", "topic": "ticker:ACME", "ref": "u1"}
< {"action":"unsubscribed","payload":null,"version":1,"topic":"ticker:ACME","ref":"u1"}
```

- A topic name matches a pattern such as `ticker:{symbol}`. A parameter matches one or
  more characters up to a `:`.
- `subscribe` is answered with `subscribed`, or with an `error` frame of type
  `unknown-topic` or `unauthorized`. A repeated subscribe is confirmed again.
- A frame with a `topic` and another action goes to that topic's handlers. Its replies
  carry the `topic`.
- An event published to the topic reaches every subscriber as a frame with the `topic`,
  and with a `seq` when the publisher set one:

```text
< {"action":"price_update","payload":{"symbol":"ACME","price":102.25},"version":1,"topic":"ticker:ACME","seq":7}
```

- On a route dedicated to one topic, the server subscribes the client on connect and the
  client's frames need no `topic`. The server's frames carry it.

## Error payloads

### Standard format

The payload of an `error` frame is an RFC 9457 problem details object.

| Field | Meaning |
| --- | --- |
| `type` | a URL identifying the kind of problem |
| `title` | a fixed summary of that kind |
| `detail` | what happened this time |
| `errors` | for `validation-failed`: the list of failures |

| `type` | `title` | `detail` |
| --- | --- | --- |
| `https://chanx.dev/errors/validation-failed` | Message failed validation | `1 validation error` or `N validation errors` |
| `https://chanx.dev/errors/invalid-json` | Frame is not valid JSON | `Invalid JSON: ` and the parser's message |
| `https://chanx.dev/errors/handler-failed` | Message handler failed | `Failed to process message for {action}` |
| `https://chanx.dev/errors/internal-error` | Message could not be processed | `Failed to process message` |
| `https://chanx.dev/errors/unknown-topic` | Unknown topic | `Unknown topic '{topic}'` |
| `https://chanx.dev/errors/unauthorized` | Subscription not allowed | `Not allowed to subscribe to '{topic}'` |
| `https://chanx.dev/errors/not-subscribed` | Not subscribed to topic | `Not subscribed to '{topic}'` |

Each entry of `errors`:

| Field | Meaning |
| --- | --- |
| `keyword` | the JSON Schema keyword that failed, or `custom` |
| `pointer` | an RFC 6901 JSON Pointer to the failing value in the frame as the client sent it. `""` is the frame |
| `detail` | a message |
| `property` | for `required`: the missing member of the object at `pointer` |

```text
> {"action": "quote", "topic": "ticker:ACME", "ref": "q1", "payload": {}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"required","pointer":"/payload","detail":"Field required","property":"price"}]},"version":1,"topic":"ticker:ACME","ref":"q1"}
> {"action": "quote", "topic": "ticker:OTHER", "payload": {"price": 1.0}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/not-subscribed","title":"Not subscribed to topic","detail":"Not subscribed to 'ticker:OTHER'"},"version":1,"topic":"ticker:OTHER"}
```

[Errors](../guide/errors.md) shows a frame for every case.

### Pydantic format

With `ErrorFormat::Pydantic` the payload is one of three shapes:

| Case | Payload |
| --- | --- |
| validation, invalid JSON | a list of `{"type", "loc", "msg"}` objects, as Pydantic reports errors |
| a failed handler, no handlers | `{"detail": "..."}` |
| a topic error | `{"reason": "...", "detail": "..."}` with the reason `unknown_topic`, `unauthorized` or `not_subscribed` |

The standard format derives each failure's `keyword` from the Pydantic error type:

| Pydantic `type` | `keyword` |
| --- | --- |
| `missing`, `union_tag_not_found` | `required` |
| `union_tag_invalid`, `literal_error`, `enum` | `enum` |
| `string_too_short`, `string_too_long` | `minLength`, `maxLength` |
| `string_pattern_mismatch` | `pattern` |
| `greater_than_equal`, `greater_than` | `minimum`, `exclusiveMinimum` |
| `less_than_equal`, `less_than` | `maximum`, `exclusiveMaximum` |
| `multiple_of` | `multipleOf` |
| `too_short`, `too_long` | `minItems`, `maxItems` |
| `extra_forbidden` | `additionalProperties` |
| `none_required`, and types ending in `_type`, `_parsing` or `_from_float` | `type` |
| anything else, such as `value_error` | `custom` |

## Layer messages

These are the messages chanx puts on a channel layer. A server or a worker in any
language that writes one of them to a shared layer reaches the sockets of the others.
Their keys are never camelized.

An event for a connection's event handlers, sent by `broadcast_event` and `send_event`:

```json
{
  "type": "handle_channel_event",
  "event_data": {"action": "notice_event", "payload": {"text": "closing at 6"}}
}
```

A message forwarded to the client as it is, sent by `ctx.broadcast` and
`broadcast_message`. A connection whose channel is `from_channel` skips it when
`exclude_current` is true. From outside a connection, `from_channel` is `""`:

```json
{
  "type": "handle_group_message",
  "message": {"action": "said", "payload": {"text": "hi"}},
  "exclude_current": true,
  "from_channel": "specific..inmemory!vKqXnWbPeTcz"
}
```

An event for the subscribers of a topic. `seq` is `null` when the publisher set none:

```json
{
  "type": "handle_topic_event",
  "topic": "ticker:ACME",
  "seq": 7,
  "event_data": {"action": "price_update", "payload": {"symbol": "ACME", "price": 102.25}}
}
```

A message with another `type` is logged and dropped.

## Group names

- A group name is made of ASCII letters, digits, `-`, `_` and `.`, and is shorter than
  100 characters.
- `safe_group_name(namespace, parts)` builds a valid name from any text. The namespace
  and the parts are joined with `.`. In each, a run of other characters becomes one
  `-`, and leading and trailing `-` are removed. Empty segments are dropped. A name over
  99 characters is cut and ends with a 12-character BLAKE2s digest of the full name.
- The group of a topic is `safe_group_name(namespace, [topic])`, where the namespace is
  the topic type's name unless overridden: `TickerTopic.ticker-ACME`.

## Key casing

With `camelize`, the keys of an incoming frame are converted to snake_case before
validation, and the keys of an outgoing payload to camelCase, at every depth. Values are
never changed. The conversion follows pyhumps rule for rule, so every implementation
cases a key the same way: `room_name` is sent as `roomName`, and both `roomName` and
`RoomName` are read as `room_name`.

## Close codes

| Code | Reason text | When |
| --- | --- | --- |
| 1000 | | the connection ended and no other code applies |
| 1001 | `server shutting down` | `engine.shutdown()`, or a connection that arrives after it |
| 1009 | `frame too large` | an incoming frame exceeds `max_frame_size` |
| 1011 | | `on_connect` failed, a group could not be joined, or a write to the socket failed |
| 1011 | `layer unavailable` | the channel layer could not create the connection's channel |
| 1013 | `client too slow` | the outbox stayed full, or a write stayed blocked, for `write_timeout` |
| 4401 | | authentication failed with status 401, or with a status outside 400 to 599 |
| 4403 | | authentication failed with status 403 |
| 4000 + status | | authentication failed with another status between 400 and 599 |

`ctx.close(code, reason)` closes with any code you choose.

See also: [Differences from Python and Go](differences.md).

## Versions

The protocol on this page is chanx contract 2, the number in the hundreds of every chanx
package's major version: see [chanx.dev](https://chanx.dev/#versions).
