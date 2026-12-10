use chanx_adapter_tests::{MwUser, Options};
use warp::Filter;
use warp::http::Extensions;

#[tokio::test]
async fn warp_passes_the_adapter_suite() {
    let engine = chanx_adapter_tests::engine();
    let user_from_header = warp::header::optional::<String>("x-user").map(|user: Option<String>| {
        let mut extensions = Extensions::new();
        if let Some(user) = user {
            extensions.insert(MwUser(user));
        }
        extensions
    });
    let app = chanx_warp::routes_with(&engine, user_from_header)
        .or(chanx_warp::docs(chanx_adapter_tests::docs(&engine), "/asyncapi"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(warp::serve(app).incoming(listener).run());
    chanx_adapter_tests::run(&addr, &engine, Options::default()).await;
}
