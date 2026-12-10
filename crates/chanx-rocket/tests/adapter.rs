use chanx_adapter_tests::{MwUser, Options};
use rocket::config::{LogLevel, Shutdown};
use rocket::fairing::AdHoc;

#[tokio::test(flavor = "multi_thread")]
async fn rocket_passes_the_adapter_suite() {
    let engine = chanx_adapter_tests::engine();
    // Rocket binds the port itself: take a free one and hand it over.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let config = rocket::Config {
        port,
        log_level: LogLevel::Off,
        shutdown: Shutdown {
            ctrlc: false,
            ..Shutdown::default()
        },
        ..rocket::Config::debug_default()
    };
    let (ready, listening) = tokio::sync::oneshot::channel();
    let app = rocket::custom(config)
        .attach(AdHoc::on_request("user from header", |request, _| {
            Box::pin(async move {
                if let Some(user) = request.headers().get_one("x-user") {
                    request.local_cache(|| Some(MwUser(user.to_string())));
                }
            })
        }))
        .attach(AdHoc::on_liftoff("ready", |_| {
            Box::pin(async move {
                let _ = ready.send(());
            })
        }))
        .mount("/", chanx_rocket::routes(&engine).local_cache::<MwUser>())
        .mount(
            "/",
            chanx_rocket::docs(chanx_adapter_tests::docs(&engine), "/asyncapi"),
        );
    tokio::spawn(app.launch());
    listening.await.unwrap();
    chanx_adapter_tests::run(&format!("127.0.0.1:{port}"), &engine, Options::default()).await;
}
