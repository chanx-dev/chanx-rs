use std::sync::Arc;

use chanx_adapter_tests::{MwUser, Options};
use poem::listener::TcpAcceptor;
use poem::{Endpoint, EndpointExt, Request, Result};

async fn user_from_header<E: Endpoint>(next: Arc<E>, mut request: Request) -> Result<E::Output> {
    let user = request.header("x-user").map(str::to_string);
    if let Some(user) = user {
        request.extensions_mut().insert(MwUser(user));
    }
    next.call(request).await
}

#[tokio::test]
async fn poem_passes_the_adapter_suite() {
    let engine = chanx_adapter_tests::engine();
    let app = chanx_poem::mount(poem::Route::new(), &engine);
    let app =
        chanx_poem::mount_docs(app, chanx_adapter_tests::docs(&engine), "/asyncapi").around(user_from_header);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let acceptor = TcpAcceptor::from_tokio(listener).unwrap();
    tokio::spawn(poem::Server::new_with_acceptor(acceptor).run(app));
    chanx_adapter_tests::run(&addr, &engine, Options::default()).await;
}
