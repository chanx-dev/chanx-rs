//! What happens to a frame or a layer message once it reaches a connection.

use std::any::Any;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use chanx_layers::Message as LayerMessage;
use chanx_protocol::{
    ACTION_SUBSCRIBE, ACTION_UNSUBSCRIBE, ERROR_HANDLER_FAILED, ERROR_INTERNAL, EVENT_CHANNEL, EVENT_GROUP,
    EVENT_TOPIC, FIELD_ACTION, FIELD_PAYLOAD, FIELD_REF, FIELD_SEQ, FIELD_TOPIC, FIELD_VERSION,
    REASON_NOT_SUBSCRIBED, REASON_UNAUTHORIZED, REASON_UNKNOWN_TOPIC, decamelize_keys, is_complete_action,
    is_envelope_field,
};
use futures_util::FutureExt;
use serde_json::{Map, Value};

use crate::conn::{Conn, Job, Subscription, guard, new_id};
use crate::consumer::{ConsumerDef, Handler, TopicDef};
use crate::context::{Context, Envelope};
use crate::error::BoxError;
use crate::frame::{encode_raw, lax_int};
use crate::message::{
    CompleteMessage, ErrorMessage, EventCompleteMessage, GroupCompleteMessage, Outgoing, SubscribedMessage,
    UnsubscribedMessage,
};
use crate::payloads::{detail_payload, topic_error_payload, validation_payload};
use crate::publisher::topic_group;
use crate::request::Params;
use crate::schema::{Issue, py_repr};
use crate::transport::Incoming;

type Decoded = Box<dyn Any + Send>;

enum Undecoded {
    NoHandlers,
    Invalid(Vec<Issue>),
}

/// Validates content against a handler set: with one handler the content
/// validates as that message (a wrong action is a literal_error), with several
/// as a union discriminated by action (the action leads every loc).
fn decode_message(
    handlers: &HashMap<String, Arc<Handler>>,
    content: &mut Map<String, Value>,
) -> Result<(Arc<Handler>, Decoded), Undecoded> {
    let action = content.get(FIELD_ACTION);
    let mut issues = Vec::new();
    let mut prefix = Vec::new();
    let handler = match handlers.len() {
        0 => return Err(Undecoded::NoHandlers),
        1 => {
            let only = handlers.values().next().expect("one handler");
            if let Some(raw) = action
                && raw.as_str() != Some(only.input.action)
            {
                issues.push(Issue::new(
                    "literal_error",
                    vec![FIELD_ACTION.into()],
                    format!("Input should be {}", py_repr(&only.input.action.into())),
                ));
            }
            only
        }
        _ => {
            let Some(raw) = action else {
                return Err(Undecoded::Invalid(vec![Issue::new(
                    "union_tag_not_found",
                    Vec::new(),
                    "Unable to extract tag using discriminator 'action'",
                )]));
            };
            let tag = raw.as_str().map_or_else(|| py_repr(raw), str::to_string);
            let Some(found) = raw.as_str().and_then(|a| handlers.get(a)) else {
                let mut expected: Vec<&str> = handlers.keys().map(String::as_str).collect();
                expected.sort_unstable();
                let expected: Vec<String> = expected.iter().map(|a| format!("'{a}'")).collect();
                return Err(Undecoded::Invalid(vec![Issue::new(
                    "union_tag_invalid",
                    Vec::new(),
                    format!(
                        "Input tag '{tag}' found using 'action' does not match any of the expected tags: {}",
                        expected.join(", ")
                    ),
                )]));
            };
            prefix.push(Value::from(found.input.action));
            found
        }
    };
    match decode_payload(handler, content, prefix) {
        Ok(message) if issues.is_empty() => Ok((handler.clone(), message)),
        Ok(_) => Err(Undecoded::Invalid(issues)),
        Err(more) => {
            issues.extend(more);
            Err(Undecoded::Invalid(issues))
        }
    }
}

fn decode_payload(
    handler: &Handler,
    content: &mut Map<String, Value>,
    mut loc: Vec<Value>,
) -> Result<Decoded, Vec<Issue>> {
    loc.push(FIELD_PAYLOAD.into());
    let value_error = |err: serde_json::Error| {
        vec![Issue::new(
            "value_error",
            loc.clone(),
            format!("Value error, {err}"),
        )]
    };
    let raw = content.get_mut(FIELD_PAYLOAD);
    let Some(payload) = &handler.input.payload else {
        return match raw {
            Some(value) if !value.is_null() => {
                Err(vec![Issue::new("none_required", loc, "Input should be None")])
            }
            _ => (handler.decode)(None).map_err(value_error),
        };
    };
    let Some(value) = raw else {
        if payload.required {
            return Err(vec![Issue::new("missing", loc, "Field required")]);
        }
        return (handler.decode)(None).map_err(value_error);
    };
    if !(value.is_null() && payload.nullable)
        && let Some(validator) = &handler.validator
    {
        let issues = validator.validate(value, &loc);
        if !issues.is_empty() {
            return Err(issues);
        }
    }
    // Taken, not cloned: the null left behind still marks where the payload was.
    (handler.decode)(Some(std::mem::take(value))).map_err(value_error)
}

/// Calls a handler, turning a panic into an error.
async fn invoke(handler: &Handler, ctx: Context, message: Decoded) -> Result<Option<Outgoing>, BoxError> {
    guard((handler.call)(ctx, message)).await
}

impl Conn {
    fn error_format(&self) -> crate::ErrorFormat {
        self.route().error_format
    }

    /// Decodes a frame and its envelope on the reader and returns the work to
    /// run for it, and the topic whose order the work must keep, for an
    /// ordered topic.
    pub(crate) fn prepare(&self, frame: Incoming) -> (Job, Option<String>) {
        let conn = self.clone();
        let def = self.route().def.clone();
        let text = match frame {
            Incoming::Text(text) => text,
            Incoming::Binary(_) => {
                return (
                    Box::pin(async move {
                        conn.reject_frame(Context::base(&conn), "binary frames are not supported")
                            .await;
                    }),
                    None,
                );
            }
        };
        let parsed: Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(err) => {
                return (
                    Box::pin(async move { conn.reject_frame(Context::base(&conn), &err.to_string()).await }),
                    None,
                );
            }
        };
        let Value::Object(mut object) = parsed else {
            let issue = Issue::new(
                "model_type",
                Vec::new(),
                "Input should be a valid dictionary or instance of Envelope",
            );
            return (
                Box::pin(async move {
                    conn.validation_error(Context::base(&conn), &def, vec![issue], parsed)
                        .await;
                }),
                None,
            );
        };

        let mut issues = Vec::new();
        let present =
            |object: &Map<String, Value>, key: &str| object.get(key).filter(|v| !v.is_null()).cloned();
        if let Some(raw) = present(&object, FIELD_VERSION)
            && let Err(issue) = lax_int(&raw, FIELD_VERSION)
        {
            issues.push(issue);
        }
        let mut string_field = |key: &str| match present(&object, key) {
            Some(Value::String(s)) => Some(s),
            Some(_) => {
                issues.push(Issue::new(
                    "string_type",
                    vec![key.into()],
                    "Input should be a valid string",
                ));
                None
            }
            None => None,
        };
        let topic = string_field(FIELD_TOPIC);
        let ref_id = string_field(FIELD_REF);
        if let Some(raw) = present(&object, FIELD_SEQ)
            && let Err(issue) = lax_int(&raw, FIELD_SEQ)
        {
            issues.push(issue);
        }
        if !issues.is_empty() {
            return (
                Box::pin(async move {
                    conn.validation_error(Context::base(&conn), &def, issues, Value::Object(object))
                        .await;
                }),
                None,
            );
        }
        object.retain(|key, _| !is_envelope_field(key));
        let mut content = object;
        if self.route().camelize
            && let Value::Object(snake) = decamelize_keys(Value::Object(content.clone()))
        {
            content = snake;
        }

        // A dedicated topic route needs no envelope.
        let topic = topic.or_else(|| self.state().default_topic.clone());
        let action = content
            .get(FIELD_ACTION)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let config = self.engine().config();
        if config.log_messages && !config.log_ignored.contains(&action) && !is_complete_action(&action) {
            tracing::info!(conn_id = %self.id(), message_id = %new_id(4), received_action = %action, "Websocket received");
        }
        let envelope = Envelope {
            ref_id,
            topic: topic.clone(),
            action: action.clone(),
            ..Envelope::default()
        };
        let ctx = Context::new(self.clone(), envelope);
        let Some(topic) = topic else {
            return (
                Box::pin(async move { conn.handle_frame(ctx, &def, content).await }),
                None,
            );
        };
        let order = self
            .match_topic(&topic)
            .filter(|(topic_def, _)| topic_def.ordered)
            .map(|_| topic.clone());
        let job = async move {
            match action.as_str() {
                ACTION_SUBSCRIBE => conn.subscribe(ctx, &topic).await,
                ACTION_UNSUBSCRIBE => conn.unsubscribe(ctx, &topic).await,
                _ => {
                    let sub = conn.state().subs.get(&topic).cloned();
                    let Some(sub) = sub else {
                        let detail = format!("Not subscribed to '{topic}'");
                        return conn.topic_error(&ctx, REASON_NOT_SUBSCRIBED, &detail).await;
                    };
                    let ctx = ctx.with(|env| {
                        env.params = sub.params.clone();
                        env.topic_def = Some(sub.def.clone());
                    });
                    conn.handle_frame(ctx, &sub.def.def, content).await;
                }
            }
        };
        (Box::pin(job), order)
    }

    /// Answers a frame that is not JSON text, keeping the connection.
    async fn reject_frame(&self, ctx: Context, reason: &str) {
        tracing::warn!(conn_id = %self.id(), reason, "Malformed frame");
        let issue = Issue::new("json_invalid", Vec::new(), format!("Invalid JSON: {reason}"));
        let def = self.route().def.clone();
        self.validation_error(ctx, &def, vec![issue], Value::Null).await;
    }

    /// Answers issues; data is the frame as validated, which pointers are
    /// checked against.
    async fn validation_error(&self, ctx: Context, def: &ConsumerDef, issues: Vec<Issue>, data: Value) {
        let hook = def
            .on_validation
            .as_ref()
            .or(self.engine().config().on_validation_error.as_ref());
        match hook {
            Some(hook) => {
                if AssertUnwindSafe(hook(ctx, issues)).catch_unwind().await.is_err() {
                    tracing::error!(conn_id = %self.id(), "chanx: on_validation_error panicked");
                }
            }
            None => {
                let payload = validation_payload(self.error_format(), &issues, &data, self.route().camelize);
                let _ = ctx.send(ErrorMessage { payload }).await;
            }
        }
    }

    async fn handler_error(&self, ctx: Context, def: &ConsumerDef, action: &str, err: BoxError) {
        let hook = def
            .on_handler_error
            .as_ref()
            .or(self.engine().config().on_handler_error.as_ref());
        match hook {
            Some(hook) => {
                if AssertUnwindSafe(hook(ctx, action.to_string(), err))
                    .catch_unwind()
                    .await
                    .is_err()
                {
                    tracing::error!(conn_id = %self.id(), "chanx: on_handler_error panicked");
                }
            }
            None => {
                let detail = format!("Failed to process message for {action}");
                let payload = detail_payload(self.error_format(), ERROR_HANDLER_FAILED, &detail);
                let _ = ctx.send(ErrorMessage { payload }).await;
                tracing::error!(conn_id = %self.id(), action, %err, "Handler error for action '{action}': {err}");
            }
        }
    }

    async fn event_error(&self, ctx: Context, def: &ConsumerDef, action: &str, err: BoxError) {
        let hook = def
            .on_event_error
            .as_ref()
            .or(self.engine().config().on_event_error.as_ref());
        match hook {
            Some(hook) => {
                if AssertUnwindSafe(hook(ctx, action.to_string(), err))
                    .catch_unwind()
                    .await
                    .is_err()
                {
                    tracing::error!(conn_id = %self.id(), "chanx: on_event_error panicked");
                }
            }
            None => {
                tracing::error!(conn_id = %self.id(), action, %err, "Event handler error for action '{action}': {err}");
            }
        }
    }

    /// Validates a frame against the handlers, runs the matching one, answers
    /// errors, and sends completion when configured.
    async fn handle_frame(&self, ctx: Context, def: &ConsumerDef, mut content: Map<String, Value>) {
        match decode_message(&def.handlers, &mut content) {
            Err(Undecoded::NoHandlers) => {
                let payload =
                    detail_payload(self.error_format(), ERROR_INTERNAL, "Failed to process message");
                let _ = ctx.send(ErrorMessage { payload }).await;
                tracing::error!(conn_id = %self.id(), "Failed to process message: no message handlers registered on this consumer");
            }
            Err(Undecoded::Invalid(issues)) => {
                self.validation_error(ctx.clone(), def, issues, Value::Object(content))
                    .await;
            }
            Ok((handler, message)) => {
                let action = handler.input.action;
                let ctx = if ctx.action() == action {
                    ctx.clone()
                } else {
                    ctx.with(|env| env.action = action.to_string())
                };
                match invoke(&handler, ctx.clone(), message).await {
                    Ok(Some(reply)) => {
                        let _ = ctx.send(reply).await;
                    }
                    Ok(None) => {}
                    Err(err) => self.handler_error(ctx.clone(), def, action, err).await,
                }
            }
        }
        if self.route().send_completion {
            let _ = ctx.send(CompleteMessage).await;
        }
    }

    async fn topic_error(&self, ctx: &Context, reason: &str, detail: &str) {
        tracing::warn!(conn_id = %self.id(), topic = ctx.topic().unwrap_or_default(), reason, detail, "Topic error");
        let payload = topic_error_payload(self.error_format(), reason, detail);
        let _ = ctx.send(ErrorMessage { payload }).await;
    }

    fn match_topic(&self, topic: &str) -> Option<(Arc<TopicDef>, Params)> {
        self.route().def.topics.iter().find_map(|topic_def| {
            let params = topic_def.pattern.matches(topic)?;
            Some((topic_def.clone(), Params::from(params)))
        })
    }

    /// Authorizes a topic, joins its group and confirms; a duplicate subscribe
    /// confirms again without rerunning `on_subscribe`.
    pub(crate) async fn subscribe(&self, ctx: Context, topic: &str) {
        if self.state().subs.contains_key(topic) {
            let _ = ctx.send(SubscribedMessage).await;
            return;
        }
        let Some((topic_def, params)) = self.match_topic(topic) else {
            return self
                .topic_error(&ctx, REASON_UNKNOWN_TOPIC, &format!("Unknown topic '{topic}'"))
                .await;
        };
        let ctx = ctx.with(|env| {
            env.params = params.clone();
            env.topic_def = Some(topic_def.clone());
        });
        if let Some(authorize) = &topic_def.def.authorize {
            let allowed = guard(authorize(ctx.clone(), params.clone()))
                .await
                .unwrap_or_else(|err| {
                    tracing::error!(conn_id = %self.id(), topic, %err, "chanx: authorize failed");
                    false
                });
            if !allowed {
                let detail = format!("Not allowed to subscribe to '{topic}'");
                return self.topic_error(&ctx, REASON_UNAUTHORIZED, &detail).await;
            }
        }
        let joined = match topic_group(&topic_def.namespace, topic) {
            Ok(group) => self.join(&group).await,
            Err(err) => Err(err),
        };
        if let Err(err) = joined {
            tracing::error!(conn_id = %self.id(), topic, %err, "chanx: cannot join topic group");
            let payload = detail_payload(self.error_format(), ERROR_INTERNAL, "Failed to process message");
            let _ = ctx.send(ErrorMessage { payload }).await;
            return;
        }
        let raced = {
            let mut state = self.state();
            if state.torn {
                return;
            }
            let raced = state.subs.contains_key(topic);
            if !raced {
                let sub = Subscription {
                    def: topic_def.clone(),
                    params,
                };
                state.subs.insert(topic.to_string(), Arc::new(sub));
            }
            raced
        };
        let _ = ctx.send(SubscribedMessage).await;
        if raced {
            return;
        }
        if let Some(on_subscribe) = &topic_def.def.on_subscribe {
            // Anything the topic pushes now is state, not a reply to the request.
            let state = ctx.with(|env| env.ref_id = None);
            if let Err(err) = guard(on_subscribe(state)).await {
                tracing::error!(conn_id = %self.id(), topic, %err, "chanx: on_subscribe failed");
            }
        }
    }

    async fn unsubscribe(&self, ctx: Context, topic: &str) {
        let sub = self.state().subs.remove(topic);
        if let Some(sub) = sub {
            let hook_ctx = ctx.with(|env| {
                env.params = sub.params.clone();
                env.topic_def = Some(sub.def.clone());
            });
            self.run_unsubscribe_hook(hook_ctx, &sub.def).await;
            if let Ok(group) = topic_group(&sub.def.namespace, topic) {
                let _ = self.leave(&group).await;
            }
        }
        let _ = ctx.send(UnsubscribedMessage).await;
    }

    pub(crate) async fn run_unsubscribe_hook(&self, ctx: Context, topic_def: &TopicDef) {
        if let Some(on_unsubscribe) = &topic_def.def.on_unsubscribe {
            let topic = ctx.topic().unwrap_or_default().to_string();
            if let Err(err) = guard(on_unsubscribe(ctx)).await {
                tracing::error!(conn_id = %self.id(), topic, %err, "chanx: on_unsubscribe failed");
            }
        }
    }

    pub(crate) async fn dispatch_layer(&self, mut message: LayerMessage) {
        let base = Context::base(self);
        let kind = message
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        match kind.as_str() {
            EVENT_GROUP => {
                let excluded = message
                    .get("exclude_current")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                    && message.get("from_channel").and_then(Value::as_str) == Some(self.channel_name());
                if excluded {
                    return;
                }
                let forwarded = message.remove("message").unwrap_or(Value::Null);
                let config = self.engine().config();
                if config.log_messages
                    && let Some(action) = forwarded.get(FIELD_ACTION).and_then(Value::as_str)
                    && !config.log_ignored.iter().any(|a| a == action)
                {
                    tracing::info!(conn_id = %self.id(), sent_action = %action, "Websocket sent");
                }
                let _ = self.write(encode_raw(forwarded, self.route().camelize)).await;
                if self.route().send_completion {
                    let _ = base.push(GroupCompleteMessage).await;
                }
            }
            EVENT_CHANNEL => {
                let def = self.route().def.clone();
                self.handle_event(base, &def, message.remove("event_data")).await;
            }
            EVENT_TOPIC => {
                let topic = message
                    .get("topic")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let sub = self.state().subs.get(&topic).cloned();
                let Some(sub) = sub else { return };
                let envelope = Envelope {
                    topic: Some(topic),
                    params: sub.params.clone(),
                    seq: message.get("seq").and_then(chanx_layers::int),
                    topic_def: Some(sub.def.clone()),
                    ..Envelope::default()
                };
                let ctx = Context::new(self.clone(), envelope);
                self.handle_event(ctx, &sub.def.def, message.remove("event_data"))
                    .await;
            }
            other => {
                tracing::warn!(conn_id = %self.id(), r#type = other, "chanx: unknown layer message type");
            }
        }
    }

    /// Validates a layer event, runs its handler and sends the result;
    /// problems are logged, never sent.
    async fn handle_event(&self, ctx: Context, def: &ConsumerDef, data: Option<Value>) {
        if def.events.is_empty() {
            tracing::error!(conn_id = %self.id(), "No event handlers registered on this consumer");
            return;
        }
        let Some(Value::Object(mut content)) = data else {
            tracing::error!(conn_id = %self.id(), "Channel event validation failed: event_data is not a map");
            return;
        };
        let (handler, message) = match decode_message(&def.events, &mut content) {
            Ok(decoded) => decoded,
            Err(Undecoded::Invalid(issues)) => {
                tracing::error!(conn_id = %self.id(), ?issues, "Channel event validation failed");
                return;
            }
            Err(Undecoded::NoHandlers) => return,
        };
        let action = handler.input.action;
        let ctx = ctx.with(|env| env.action = action.to_string());
        match invoke(&handler, ctx.clone(), message).await {
            Ok(Some(out)) => {
                let _ = ctx.push(out).await;
            }
            Ok(None) => {}
            Err(err) => self.event_error(ctx.clone(), def, action, err).await,
        }
        if self.route().send_completion {
            let _ = ctx.push(EventCompleteMessage).await;
        }
    }
}
