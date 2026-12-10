use actix_web::body::MessageBody;
use actix_web::dev::{ServiceRequest, ServiceResponse};
use actix_web::middleware::{Next, from_fn};
use actix_web::{App, Error, HttpMessage, HttpServer};
use chanx_adapter_tests::{MwUser, Options};

async fn user_from_header(
    request: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, Error> {
    let user = request
        .headers()
        .get("x-user")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if let Some(user) = user {
        request.extensions_mut().insert(MwUser(user));
    }
    next.call(request).await
}

#[actix_web::test]
async fn actix_passes_the_adapter_suite() {
    let engine = chanx_adapter_tests::engine();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let app_engine = engine.clone();
    let server = HttpServer::new(move || {
        App::new()
            .wrap(from_fn(user_from_header))
            .service(chanx_actix::routes(&app_engine).extension::<MwUser>())
            .service(chanx_actix::docs(
                chanx_adapter_tests::docs(&app_engine),
                "/asyncapi",
            ))
    })
    .workers(1)
    .listen(listener)
    .unwrap()
    .run();
    actix_web::rt::spawn(server);
    chanx_adapter_tests::run(&addr, &engine, Options::default()).await;
}
