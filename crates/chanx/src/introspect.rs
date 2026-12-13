//! What a mounted route declares, for AsyncAPI and for test clients.

use chanx_protocol::{
    ACTION_AUTHENTICATION, ACTION_COMPLETE, ACTION_ERROR, ACTION_EVENT_COMPLETE, ACTION_GROUP_COMPLETE,
    ACTION_SUBSCRIBED, ACTION_UNSUBSCRIBED, decamelize,
};

use crate::auth::Credential;
use crate::consumer::{ConsumerDef, TopicDef};
use crate::engine::Route;
use crate::message::MessageInfo;

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RouteInfo {
    pub path: String,
    pub param_names: Vec<String>,
    /// The channel name given in the route options.
    pub name: Option<String>,
    pub description: Option<String>,
    pub tags: Vec<String>,
    /// What the route's authentication reads.
    pub credentials: Vec<Credential>,
    pub authenticates: bool,
    pub consumer: ConsumerInfo,
    /// The topics the consumer hosts.
    pub topics: Vec<TopicInfo>,
    /// The topic a dedicated topic route serves.
    pub standalone: Option<TopicInfo>,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ConsumerInfo {
    pub type_name: String,
    /// The type name in snake case, without "Consumer" for a consumer.
    pub snake_name: String,
    pub handlers: Vec<HandlerInfo>,
    pub events: Vec<HandlerInfo>,
    pub emits: Vec<MessageInfo>,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TopicInfo {
    pub consumer: ConsumerInfo,
    pub pattern: String,
    pub params: Vec<String>,
    pub namespace: String,
    pub description: Option<String>,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct HandlerInfo {
    /// The operation name: the method name unless overridden.
    pub operation: String,
    pub action: String,
    pub input: MessageInfo,
    pub outputs: Vec<MessageInfo>,
    pub summary: Option<String>,
    pub description: Option<String>,
    pub tags: Vec<String>,
    pub passthrough: bool,
}

fn consumer_info(def: &ConsumerDef, consumer: bool) -> ConsumerInfo {
    let name = if consumer {
        def.type_name.strip_suffix("Consumer").unwrap_or(&def.type_name)
    } else {
        &def.type_name
    };
    let mut info = ConsumerInfo {
        type_name: def.type_name.clone(),
        snake_name: decamelize(name),
        handlers: Vec::new(),
        events: Vec::new(),
        emits: def.emits.clone(),
    };
    for handler in &def.order {
        // A passthrough is documented as the handler Python synthesises for it.
        let (operation, description) = if handler.passthrough {
            let name = &handler.input.name;
            (
                format!("handle_passthrough_{}", decamelize(name)),
                Some(format!("Passthrough handler for {name}")),
            )
        } else {
            (handler.method.clone(), handler.op.description.clone())
        };
        // What a handler without a return value lists is broadcast or pushed:
        // documented as sent, so a generated client does not await a reply.
        let outputs = if handler.event || handler.replies {
            handler.outputs.clone()
        } else {
            for sent in &handler.outputs {
                if !info.emits.iter().any(|e| e.action == sent.action) {
                    info.emits.push(sent.clone());
                }
            }
            Vec::new()
        };
        let entry = HandlerInfo {
            operation,
            action: handler.input.action.to_string(),
            input: handler.input.clone(),
            outputs,
            summary: handler.op.summary.clone(),
            description,
            tags: handler.op.tags.clone(),
            passthrough: handler.passthrough,
        };
        if handler.event {
            info.events.push(entry);
        } else {
            info.handlers.push(entry);
        }
    }
    info
}

fn topic_info(topic: &TopicDef) -> TopicInfo {
    TopicInfo {
        consumer: consumer_info(&topic.def, false),
        pattern: topic.pattern.as_str().to_string(),
        params: topic.pattern.params(),
        namespace: topic.namespace.clone(),
        description: topic.description.clone(),
    }
}

impl Route {
    /// What the route declares.
    pub fn info(&self) -> RouteInfo {
        let standalone = self.default_topic.as_deref().map(topic_info);
        RouteInfo {
            path: self.path.clone(),
            param_names: self.param_names(),
            name: self.name.clone(),
            description: self.description.clone(),
            tags: self.tags.clone(),
            credentials: self.def.credentials.clone(),
            authenticates: self.authenticates(),
            consumer: consumer_info(&self.def, true),
            topics: if standalone.is_some() {
                Vec::new()
            } else {
                self.def.topics.iter().map(|t| topic_info(t)).collect()
            },
            standalone,
        }
    }

    /// The actions the route may send: framework messages, handler outputs
    /// and declared emits. A strict test client fails on any other.
    pub fn declared_actions(&self) -> Vec<String> {
        let mut out: Vec<String> = [
            ACTION_ERROR,
            ACTION_COMPLETE,
            ACTION_EVENT_COMPLETE,
            ACTION_GROUP_COMPLETE,
            ACTION_AUTHENTICATION,
            ACTION_SUBSCRIBED,
            ACTION_UNSUBSCRIBED,
        ]
        .iter()
        .map(|a| (*a).to_string())
        .collect();
        let mut add = |def: &ConsumerDef| {
            let outputs = def.order.iter().flat_map(|h| &h.outputs);
            for info in outputs.chain(&def.emits) {
                if !out.iter().any(|a| a == info.action) {
                    out.push(info.action.to_string());
                }
            }
        };
        add(&self.def);
        for topic in &self.def.topics {
            add(&topic.def);
        }
        out
    }
}
