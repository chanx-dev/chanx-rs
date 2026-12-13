//! The cases of fixtures/edges.json: a consumer that only hosts topics,
//! aliases that expand to themselves, and integers with a format.

use std::net::SocketAddr;

use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Context, Engine, Message};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[path = "generated/edges/mod.rs"]
mod edges;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct Forest(Vec<Forest>);

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct Sizes {
    byte: u8,
    short: u16,
    word: u32,
    long: u64,
    size: usize,
    tiny: i8,
    small: i16,
    int: i32,
    big: i64,
    offset: isize,
    plain: i64,
    maybe: Option<u64>,
    forest: Forest,
}

#[derive(Debug, Clone, Message)]
#[message(action = "measure")]
struct MeasureMessage {
    payload: Sizes,
}

#[derive(Debug, Clone, Message)]
#[message(action = "measured")]
struct MeasuredMessage {
    payload: Sizes,
}

#[derive(Default)]
struct GaugeTopic;

#[chanx::topic(pattern = "gauge:{name}")]
impl GaugeTopic {
    #[ws_handler]
    async fn handle_measure(
        &self,
        _ctx: &Context,
        message: MeasureMessage,
    ) -> chanx::Result<MeasuredMessage> {
        Ok(MeasuredMessage {
            payload: message.payload,
        })
    }
}

#[derive(Default)]
struct AlarmTopic;

#[chanx::topic(pattern = "alarm", passthrough(MeasuredMessage))]
impl AlarmTopic {}

struct RelayConsumer;

#[chanx::consumer(topics(GaugeTopic, AlarmTopic))]
impl RelayConsumer {}

fn engine() -> Engine {
    let engine = Engine::new();
    engine.route("/ws/relay", RelayConsumer).unwrap();
    engine
}

async fn serve() -> (Engine, String) {
    let engine = engine();
    let app = axum::Router::new().merge(chanx_axum::router(&engine));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .unwrap();
    });
    (engine, addr)
}

fn sizes() -> edges::Sizes {
    edges::Sizes {
        byte: u8::MAX,
        short: u16::MAX,
        word: u32::MAX,
        long: u64::MAX,
        size: u64::MAX,
        tiny: i8::MIN,
        small: i16::MIN,
        int: i32::MIN,
        big: i64::MIN,
        offset: i64::MIN,
        plain: i64::MIN,
        maybe: Some(u64::MAX),
        forest: edges::Forest(vec![edges::Forest(Vec::new()), edges::Forest(Vec::new())]),
    }
}

#[test]
fn the_fixture_is_what_a_server_without_handlers_documents() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/edges.json")).unwrap();
    let served = AsyncApi::new(&engine(), Info::default()).document();
    assert_eq!(fixture["channels"], served["channels"]);
    assert_eq!(fixture["operations"], served["operations"]);
}

#[tokio::test]
async fn a_host_without_handlers_serves_its_topics() {
    use edges::*;

    let (engine, addr) = serve().await;
    assert_eq!(RelayClient::ADDRESS, "/ws/relay");
    let relay = RelayClient::connect(&addr).await.unwrap();

    let gauge = relay.gauge_topic("cpu");
    assert_eq!(gauge.topic().name(), "gauge:cpu");
    gauge.subscribe().await.unwrap();
    let measured = gauge
        .request_measure(MeasureMessage { payload: sizes() })
        .await
        .unwrap();
    assert_eq!(measured.payload, sizes());
    gauge.send(MeasureMessage { payload: sizes() }).await.unwrap();
    assert_eq!(
        gauge.receive().await.unwrap(),
        RelayGaugeTopicIncoming::Measured(MeasuredMessage { payload: sizes() })
    );
    gauge.unsubscribe().await.unwrap();

    let alarm = relay.alarm_topic();
    alarm.subscribe().await.unwrap();
    let payload: Sizes = serde_json::from_value(serde_json::to_value(sizes()).unwrap()).unwrap();
    engine
        .publisher()
        .broadcast_topic::<AlarmTopic>("alarm", MeasuredMessage { payload })
        .await
        .unwrap();
    assert_eq!(
        alarm.receive().await.unwrap(),
        RelayAlarmTopicIncoming::Measured(edges::MeasuredMessage { payload: sizes() })
    );
    assert_eq!(relay.close().await.code, Some(1000));
}

#[test]
fn integers_keep_their_width() {
    let wire = serde_json::to_value(sizes()).unwrap();
    assert_eq!(wire["long"], json!(u64::MAX));
    assert_eq!(serde_json::from_value::<edges::Sizes>(wire).unwrap(), sizes());

    let defaults: edges::Defaults = serde_json::from_value(json!({})).unwrap();
    assert_eq!(
        (defaults.retries, defaults.none, defaults.limit),
        (3_u8, 0_u32, u64::MAX)
    );
    // A default its own format cannot hold is not written.
    assert_eq!(defaults.overflow, None::<u8>);
    assert_eq!(
        (
            defaults.later,
            defaults.huge,
            defaults.wide,
            defaults.unknown,
            defaults.port
        ),
        (None::<u64>, None::<u128>, None::<i128>, None::<i64>, None::<u16>)
    );
}

#[test]
fn recursive_aliases_are_newtypes() {
    use edges::*;

    let nested = json!([[], [[]]]);
    let forest: Forest = serde_json::from_value(nested.clone()).unwrap();
    assert_eq!(forest.0[1].0.len(), 1);
    assert_eq!(serde_json::to_value(&forest).unwrap(), nested);

    let nested = json!({"a": {"b": {}}});
    let index: Index = serde_json::from_value(nested.clone()).unwrap();
    assert!(index.0["a"].0["b"].0.is_empty());
    assert_eq!(serde_json::to_value(&index).unwrap(), nested);

    let ring: Ring = serde_json::from_value(json!([[]])).unwrap();
    assert_eq!(ring, Ring(Chain(vec![Ring(Chain(Vec::new()))])));
    let node: Node = serde_json::from_value(json!({"me": {}})).unwrap();
    assert_eq!(node.me, Some(Box::new(Node { me: None })));
    let _: fn(Box<Right>) -> Left = Left;
    let flat: Flat = vec![node];
    assert_eq!(flat.len(), 1);

    let schema = serde_json::to_value(schemars::schema_for!(Sizes)).unwrap();
    assert_eq!(
        schema["$defs"]["Forest"],
        json!({"type": "array", "items": {"$ref": "#/$defs/Forest"}})
    );
}
