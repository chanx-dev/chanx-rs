use chanx_adapter_tests::{MwUser, Options};
use salvo::conn::tcp::TcpAcceptor;
use salvo::prelude::*;

#[handler]
async fn user_from_header(request: &mut Request, depot: &mut Depot) {
    let user = request
        .headers()
        .get("x-user")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if let Some(user) = user {
        depot.insert_typed(MwUser(user));
    }
}

#[tokio::test]
async fn salvo_passes_the_adapter_suite() {
    let engine = chanx_adapter_tests::engine();
    let router = Router::new()
        .push(
            Router::new()
                .hoop(user_from_header)
                .push(chanx_salvo::routes(&engine).depot::<MwUser>().router()),
        )
        .push(chanx_salvo::docs(chanx_adapter_tests::docs(&engine), "/asyncapi"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let acceptor = TcpAcceptor::try_from(listener).unwrap();
    tokio::spawn(Server::new(acceptor).serve(router));
    chanx_adapter_tests::run(&addr, &engine, Options::default()).await;
}
