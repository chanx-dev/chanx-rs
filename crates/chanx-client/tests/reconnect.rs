//! Reconnecting, through a TCP proxy the tests cut and take down.

mod support;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chanx::{Context, Engine, Params, PingMessage, PongMessage};
use chanx_client::protocol::ERROR_UNAUTHORIZED;
use chanx_client::{
    AuthenticationMessage, Client, ClientBuilder, ConnectionState, Error, ErrorMessage, Frame, Reconnect,
};
use chanx_example_twin::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use support::{SLOW, SlowConsumer, listen};

const RECONNECTING: ConnectionState = ConnectionState::Reconnecting { attempt: 1 };

static GATE_OPEN: AtomicBool = AtomicBool::new(true);

/// A topic the test can stop authorizing.
#[derive(Default)]
struct GateTopic;

#[chanx::topic(pattern = "gate:{name}")]
impl GateTopic {
    #[authorize]
    async fn authorize(&self, _ctx: &Context, _params: &Params) -> chanx::Result<bool> {
        Ok(GATE_OPEN.load(Ordering::SeqCst))
    }
}

struct GateConsumer;

#[chanx::consumer(topics(GateTopic))]
impl GateConsumer {
    #[ws_handler]
    async fn handle_ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

async fn serve() -> (Engine, String) {
    let engine = Engine::new();
    mount(&engine).unwrap();
    engine.route("/ws/slow", SlowConsumer).unwrap();
    engine.route("/ws/gate", GateConsumer).unwrap();
    let addr = listen(&engine).await;
    (engine, addr)
}

/// Forwards TCP to a server. Unlike the server it can lose connections
/// without a close frame and refuse new ones.
struct Proxy {
    addr: String,
    upstream: Arc<Mutex<String>>,
    up: Arc<AtomicBool>,
    cut: watch::Sender<u64>,
    accepted: Arc<AtomicUsize>,
}

impl Proxy {
    async fn start(upstream: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = Self {
            addr: listener.local_addr().unwrap().to_string(),
            upstream: Arc::new(Mutex::new(upstream.to_string())),
            up: Arc::new(AtomicBool::new(true)),
            cut: watch::channel(0).0,
            accepted: Arc::new(AtomicUsize::new(0)),
        };
        let (upstream, up) = (proxy.upstream.clone(), proxy.up.clone());
        let (cut, accepted) = (proxy.cut.clone(), proxy.accepted.clone());
        tokio::spawn(async move {
            while let Ok((mut inbound, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                if !up.load(Ordering::SeqCst) {
                    continue;
                }
                let target = upstream.lock().unwrap().clone();
                let mut cut = cut.subscribe();
                tokio::spawn(async move {
                    let Ok(mut outbound) = TcpStream::connect(target).await else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                        _ = cut.changed() => {}
                    }
                });
            }
        });
        proxy
    }

    /// Drops every connection, with no close frame.
    fn cut(&self) {
        self.cut.send_modify(|cuts| *cuts += 1);
    }

    /// Drops every connection and refuses new ones.
    fn down(&self) {
        self.up.store(false, Ordering::SeqCst);
        self.cut();
    }

    fn up(&self) {
        self.up.store(true, Ordering::SeqCst);
    }

    fn forward_to(&self, upstream: &str) {
        *self.upstream.lock().unwrap() = upstream.to_string();
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    fn client(&self, path: &str) -> ClientBuilder {
        let fast = Reconnect::new()
            .initial_delay(Duration::from_millis(20))
            .max_delay(Duration::from_millis(80))
            .unlimited();
        Client::builder(&self.addr).path(path).reconnect(fast)
    }
}

async fn greeted(client: &Client) {
    let auth: AuthenticationMessage = client.receive().await.unwrap().decode().unwrap();
    assert_eq!(auth.payload.status_code, 200);
    let welcome: AnnouncementMessage = client.receive().await.unwrap().decode().unwrap();
    assert_eq!(welcome.payload.text, "welcome");
}

async fn quiet(client: &Client) {
    let waited = tokio::time::timeout(Duration::from_millis(100), client.receive()).await;
    assert!(waited.is_err(), "unexpected frame: {waited:?}");
}

async fn reaches(states: &mut watch::Receiver<ConnectionState>, wanted: ConnectionState) {
    tokio::time::timeout(Duration::from_secs(5), states.wait_for(|state| *state == wanted))
        .await
        .unwrap_or_else(|_| panic!("never {wanted:?}"))
        .unwrap();
}

/// The accepted count once it has stopped growing.
async fn settled(proxy: &Proxy) -> usize {
    tokio::time::sleep(Duration::from_millis(300)).await;
    proxy.accepted()
}

fn post(body: &str) -> PostPayload {
    PostPayload {
        body: body.into(),
        author: "ann".into(),
        likes: 1,
    }
}

#[tokio::test]
async fn a_dropped_connection_is_replaced() {
    let (engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let client = proxy.client("/ws/chat/lobby").connect().await.unwrap();
    let mut states = client.watch_state();
    assert_eq!(client.state(), ConnectionState::Open);
    assert!(!states.has_changed().unwrap());
    greeted(&client).await;

    proxy.cut();
    // The new connection is greeted like the first.
    greeted(&client).await;
    reaches(&mut states, ConnectionState::Open).await;
    assert_eq!(client.close_status(), None);
    assert_eq!(proxy.accepted(), 2);
    let _: PongMessage = client.request(PingMessage).await.unwrap();

    // It is in the room's group again.
    let event = AnnouncementEvent {
        payload: AnnouncementPayload { text: "back".into() },
    };
    engine
        .publisher()
        .broadcast_event(event, ["room.lobby"])
        .await
        .unwrap();
    assert_eq!(client.receive().await.unwrap().payload()["text"], "back");

    proxy.cut();
    greeted(&client).await;
    assert_eq!(client.close().await.code, Some(1000));
    assert_eq!(proxy.accepted(), 3);
}

#[tokio::test]
async fn states_are_announced() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let client = proxy.client("/ws/topics").connect().await.unwrap();
    let mut states = client.watch_state();
    let seen = tokio::spawn({
        let mut states = client.watch_state();
        async move {
            let mut seen = vec![*states.borrow_and_update()];
            while states.changed().await.is_ok() {
                seen.push(*states.borrow_and_update());
            }
            seen
        }
    });

    proxy.down();
    reaches(&mut states, ConnectionState::Reconnecting { attempt: 3 }).await;
    assert_eq!(client.state(), ConnectionState::Reconnecting { attempt: 3 });
    assert_eq!(client.close_status(), None);
    proxy.up();
    reaches(&mut states, ConnectionState::Open).await;
    let _: PongMessage = client.request(PingMessage).await.unwrap();

    // The attempts count from 1 again after a success.
    proxy.down();
    reaches(&mut states, RECONNECTING).await;
    proxy.up();
    reaches(&mut states, ConnectionState::Open).await;
    client.close().await;
    reaches(&mut states, ConnectionState::Closed).await;
    assert_eq!(client.state(), ConnectionState::Closed);

    drop((client, states));
    let seen = seen.await.unwrap();
    let attempts = |n: u32| (1..=n).map(|attempt| ConnectionState::Reconnecting { attempt });
    let opened = seen
        .iter()
        .rposition(|state| *state == ConnectionState::Open)
        .unwrap();
    assert_eq!(seen[0], ConnectionState::Open);
    assert_eq!(seen[1..4], attempts(3).collect::<Vec<_>>());
    assert_eq!(seen[opened - 1], RECONNECTING);
    assert_eq!(seen[opened + 1..], [ConnectionState::Closed]);
}

#[tokio::test]
async fn topics_are_subscribed_again_on_a_restarted_server() {
    let (first, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let client = proxy.client("/ws/topics").connect().await.unwrap();
    let mut states = client.watch_state();
    let lobby = client.topic("room:lobby");
    let left = client.topic("room:left");
    let never = client.topic("room:never");
    for topic in [&lobby, &left] {
        topic.subscribe().await.unwrap();
        topic.receive().await.unwrap().decode::<RosterMessage>().unwrap();
    }
    left.unsubscribe().await.unwrap();

    let (second, addr) = serve().await;
    proxy.forward_to(&addr);
    // The server closes with 1001, which is not a reason to stay away.
    first.shutdown().await;

    // on_subscribe runs on the new server: the subscription is a real one.
    let roster: RosterMessage = lobby.receive().await.unwrap().decode().unwrap();
    assert_eq!(roster.payload.room, "lobby");
    reaches(&mut states, ConnectionState::Open).await;
    assert_eq!((proxy.accepted(), second.connection_count()), (2, 1));

    let publisher = second.publisher();
    for room in ["room:left", "room:never", "room:lobby"] {
        publisher
            .broadcast_topic::<RoomTopic>(room, RoomEvent { payload: post(room) })
            .await
            .unwrap();
    }
    let event: RoomEvent = lobby.receive().await.unwrap().decode().unwrap();
    assert_eq!(event.payload.body, "room:lobby");
    for topic in [&left, &never] {
        assert!(
            tokio::time::timeout(Duration::from_millis(100), topic.receive())
                .await
                .is_err()
        );
    }
    // The confirmations of the new subscribes reached nobody.
    quiet(&client).await;
    let posted: PostedMessage = lobby.request(EchoMessage { payload: post("x") }).await.unwrap();
    assert_eq!(posted.payload.body, "x");
}

#[tokio::test]
async fn a_refused_resubscription_reaches_the_topic() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let client = proxy.client("/ws/gate").connect().await.unwrap();
    let mut states = client.watch_state();
    let gate = client.topic("gate:a");
    gate.subscribe().await.unwrap();

    GATE_OPEN.store(false, Ordering::SeqCst);
    proxy.cut();
    let refusal: ErrorMessage = gate.receive().await.unwrap().decode().unwrap();
    assert_eq!(refusal.problem().unwrap().problem_type, ERROR_UNAUTHORIZED);
    reaches(&mut states, ConnectionState::Open).await;

    // Refused once, the topic is left alone on the next reconnect.
    GATE_OPEN.store(true, Ordering::SeqCst);
    proxy.cut();
    while proxy.accepted() < 3 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    reaches(&mut states, ConnectionState::Open).await;
    let _: PongMessage = client.request(PingMessage).await.unwrap();
    assert_eq!(proxy.accepted(), 3);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), gate.receive())
            .await
            .is_err()
    );
    quiet(&client).await;
    gate.subscribe().await.unwrap();
}

#[tokio::test]
async fn close_ends_it_for_good() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let client = proxy.client("/ws/chat/lobby").connect().await.unwrap();
    greeted(&client).await;
    assert_eq!(client.close().await.code, Some(1000));
    assert_eq!(client.state(), ConnectionState::Closed);
    assert_eq!(settled(&proxy).await, 1);

    // While reconnecting, a close stops the attempts.
    let client = proxy.client("/ws/chat/lobby").connect().await.unwrap();
    let mut states = client.watch_state();
    greeted(&client).await;
    proxy.down();
    reaches(&mut states, RECONNECTING).await;
    let closed = client.close().await;
    assert_eq!(closed.code, None);
    assert_eq!(client.close_status(), Some(closed));
    assert_eq!(client.state(), ConnectionState::Closed);
    let attempts = settled(&proxy).await;
    assert_eq!(settled(&proxy).await, attempts);
    assert_eq!(client.send(PingMessage).await.unwrap_err().close_code(), None);

    // So does dropping the last handle.
    proxy.up();
    let client = proxy.client("/ws/chat/lobby").connect().await.unwrap();
    let mut states = client.watch_state();
    proxy.down();
    reaches(&mut states, RECONNECTING).await;
    drop(client);
    reaches(&mut states, ConnectionState::Closed).await;
}

#[tokio::test]
async fn a_refused_authentication_is_not_retried() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let client = proxy
        .client("/ws/chat/lobby")
        .query("token", "bad")
        .connect()
        .await
        .unwrap();
    let auth: AuthenticationMessage = client.receive().await.unwrap().decode().unwrap();
    assert_eq!(auth.payload.status_code, 401);
    assert_eq!(client.closed().await.code, Some(4401));
    assert_eq!(client.state(), ConnectionState::Closed);
    assert_eq!(client.receive().await.unwrap_err().close_code(), Some(4401));
    assert_eq!(settled(&proxy).await, 1);
}

#[tokio::test]
async fn it_gives_up_after_the_last_attempt() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let policy = Reconnect::new()
        .initial_delay(Duration::from_millis(10))
        .max_attempts(3)
        .jitter(0.0);
    let client = Client::builder(&proxy.addr)
        .path("/ws/topics")
        .reconnect(policy)
        .connect()
        .await
        .unwrap();
    let lobby = client.topic("room:lobby");
    let waiting = tokio::spawn({
        let lobby = lobby.clone();
        async move { lobby.receive().await }
    });

    let started = tokio::time::Instant::now();
    proxy.down();
    let closed = client.closed().await;
    // 10, 20 and 40 ms of backoff.
    assert!(
        started.elapsed() >= Duration::from_millis(70),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(closed.code, None);
    assert_eq!(client.close_status(), Some(closed.clone()));
    assert_eq!(client.state(), ConnectionState::Closed);
    assert_eq!(settled(&proxy).await, 4);

    assert!(matches!(waiting.await.unwrap(), Err(Error::Closed(how)) if how == closed));
    assert!(matches!(client.send(PingMessage).await, Err(Error::Closed(_))));
    assert!(matches!(lobby.subscribe().await, Err(Error::Closed(_))));
}

#[tokio::test]
async fn a_request_in_flight_fails_and_is_not_sent_again() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let client = proxy.client("/ws/slow").connect().await.unwrap();
    let mut states = client.watch_state();
    let in_flight = tokio::spawn({
        let client = client.clone();
        async move { client.request::<PongMessage>(PingMessage).await }
    });
    tokio::time::sleep(SLOW / 4).await;

    proxy.cut();
    let err = in_flight.await.unwrap().unwrap_err();
    assert!(
        matches!(&err, Error::Closed(lost) if lost.code.is_none()),
        "{err}"
    );
    // Only this connection is over.
    assert_eq!(client.close_status(), None);
    reaches(&mut states, ConnectionState::Open).await;

    let frame: Frame = client.request(PingMessage).await.unwrap();
    assert_eq!(frame.reference(), Some("2"));
    // Had the first ping been sent again, its pong would be here by now.
    quiet(&client).await;
}

#[tokio::test]
async fn frames_sent_while_reconnecting_wait_for_the_connection() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let listener = Client::builder(&addr)
        .path("/ws/chat/lobby")
        .connect()
        .await
        .unwrap();
    greeted(&listener).await;
    let client = proxy.client("/ws/chat/lobby").connect().await.unwrap();
    let mut states = client.watch_state();
    greeted(&client).await;

    proxy.down();
    reaches(&mut states, RECONNECTING).await;
    for message in ["one", "two"] {
        let payload = ChatPayload {
            message: message.into(),
        };
        client.send(ChatMessage { payload }).await.unwrap();
    }
    let request = tokio::spawn({
        let client = client.clone();
        async move { client.request::<PongMessage>(PingMessage).await }
    });
    let err = client
        .request_timeout::<PongMessage>(PingMessage, Duration::from_millis(30))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Timeout(_)), "{err}");
    quiet(&listener).await;

    proxy.up();
    for message in ["one", "two"] {
        let got: ChatNotification = listener.receive().await.unwrap().decode().unwrap();
        assert_eq!(got.payload.message, message);
    }
    request.await.unwrap().unwrap();
    greeted(&client).await;
    // The request that timed out was queued too: its reply has no taker.
    let late = client.receive().await.unwrap();
    assert!(late.is::<PongMessage>() && late.reference().is_some());
    quiet(&client).await;
}

#[tokio::test]
async fn without_a_policy_the_first_close_is_final() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    let client = Client::builder(&proxy.addr)
        .path("/ws/chat/lobby")
        .connect()
        .await
        .unwrap();
    greeted(&client).await;
    proxy.cut();
    assert_eq!(client.closed().await.code, None);
    assert_eq!(client.state(), ConnectionState::Closed);
    assert_eq!(settled(&proxy).await, 1);
}

fn assert_send<T: Send>(_: T) {}

#[tokio::test]
async fn futures_are_send() {
    let (_engine, addr) = serve().await;
    let proxy = Proxy::start(&addr).await;
    assert_send(proxy.client("/ws/topics").connect());
    let client = proxy.client("/ws/topics").connect().await.unwrap();
    assert_send(client.watch_state());
    assert_send(client.close());
}
