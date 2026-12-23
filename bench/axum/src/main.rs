//! The same two routes with axum: `axum::serve` for HTTP/1.1 and axum-server for HTTP/2 with TLS.
//! axum has no HTTP/3, so here its router answers what comes from h3 and quinn.

use std::{net::SocketAddr, sync::Arc};

use axum::{Router, body::Body, extract::{Path, Query}, routing::get, serve::ListenerExt};
use axum_server::{accept::NoDelayAcceptor, tls_rustls::{RustlsAcceptor, RustlsConfig}};
use http_body_util::BodyExt;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tower::ServiceExt;

#[derive(serde::Deserialize)]
struct Page { #[serde(default)] page: i64 }

async fn hello() -> &'static str { "hello" }
async fn show_user(Path(id): Path<i64>, Query(Page { page }): Query<Page>) -> String {
    format!("user {id} page {page}")
}

async fn http3(address: SocketAddr, router: Router) {
    let cert = CertificateDer::from_pem_file("cert.pem").unwrap();
    let key = PrivateKeyDer::from_pem_file("key.pem").unwrap();
    let mut tls = rustls::ServerConfig::builder().with_no_client_auth().with_single_cert(vec![cert], key).unwrap();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap();
    let endpoint = quinn::Endpoint::server(quinn::ServerConfig::with_crypto(Arc::new(crypto)), address).unwrap();
    while let Some(incoming) = endpoint.accept().await {
        let router = router.clone();
        tokio::spawn(async move {
            let Ok(connection) = incoming.await else { return };
            let Ok(mut connection) = h3::server::Connection::new(h3_quinn::Connection::new(connection)).await else { return };
            while let Ok(Some(resolver)) = connection.accept().await {
                let router = router.clone();
                tokio::spawn(async move {
                    let Ok((request, mut stream)) = resolver.resolve_request().await else { return };
                    let Ok(response) = router.oneshot(request.map(|()| Body::empty())).await;
                    let (parts, mut body) = response.into_parts();
                    if stream.send_response(http::Response::from_parts(parts, ())).await.is_err() { return; }
                    while let Some(Ok(frame)) = body.frame().await {
                        if let Ok(data) = frame.into_data() && stream.send_data(data).await.is_err() { return; }
                    }
                    let _ = stream.finish().await;
                });
            }
        });
    }
}

#[tokio::main]
async fn main() {
    rustls::crypto::aws_lc_rs::default_provider().install_default().unwrap();
    let args: Vec<String> = std::env::args().collect();
    let address: SocketAddr = format!("127.0.0.1:{}", args[2]).parse().unwrap();
    let router = Router::new().route("/hello", get(hello)).route("/users/{id}", get(show_user));
    match args[1].as_str() {
        "h1" => {
            let listener = tokio::net::TcpListener::bind(address).await.unwrap()
                .tap_io(|stream| { let _ = stream.set_nodelay(true); });
            axum::serve(listener, router).await.unwrap();
        }
        "h2" => {
            let tls = RustlsConfig::from_pem_file("cert.pem", "key.pem").await.unwrap();
            axum_server::bind(address).acceptor(RustlsAcceptor::new(tls).acceptor(NoDelayAcceptor))
                .serve(router.into_make_service()).await.unwrap();
        }
        _ => http3(address, router).await,
    }
}
