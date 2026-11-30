//! Shared fixtures for the crate's integration tests.

use loonfs_client::{Client, ClientConfig};
use loonfs_server::{
    serve_with_shutdown, AppConfig, AuthConfig, ServerConfig, ServerError, StoreConfig,
    TlsServerConfig, TransportConfig,
};
use std::net::SocketAddr;

pub(crate) struct TestServer {
    pub(crate) server_url: String,
    pub(crate) server: tokio::task::JoinHandle<()>,
}

// The server runs as a task on the test's own runtime, and the tests call it
// through the blocking `ureq` agent. A blocking call holds its worker thread
// until the response arrives, so the tests run with `flavor = "multi_thread"`
// to give the server a second worker.
//
// The server never shuts down gracefully; a test stops it by aborting its
// task. It starts no maintenance scheduler, and its config turns off both
// halves of the scheduler's round, so maintenance traffic never reaches a
// test's request counts.
pub(crate) async fn start_server(mut config: ServerConfig) -> TestServer {
    config.collection_pass = false;
    config.send_operations = false;
    let (listener, addr) = bind_loopback().await;
    let config = config.validate().expect("validate the test config");
    let server = tokio::spawn(async move {
        serve_with_shutdown(
            config,
            AppConfig::default(),
            listener,
            std::future::pending(),
        )
        .await
        .expect("serve app");
    });
    let server_url = format!("http://{addr}");

    TestServer { server_url, server }
}

/// Binds a listener on an unused loopback port.
async fn bind_loopback() -> (tokio::net::TcpListener, SocketAddr) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    (listener, addr)
}

/// A server terminating TLS on loopback with a certificate generated for
/// this test, plus a client that trusts it.
///
/// The server loads the identity from the files on disk and serves through
/// the deployed TLS listener.
pub(crate) struct TlsTestServer {
    pub(crate) client: Client,
    pub(crate) server_url: String,
    pub(crate) addr: SocketAddr,
    pub(crate) auth_token: Option<String>,
    pub(crate) shutdown: tokio::sync::oneshot::Sender<()>,
    pub(crate) server: tokio::task::JoinHandle<Result<(), ServerError>>,
    /// Holds the generated certificate and key on disk for the server's
    /// lifetime.
    _identity_dir: tempfile::TempDir,
}

pub(crate) async fn start_tls_server(config: ServerConfig) -> TlsTestServer {
    start_tls_server_with_certificate(config, tls_certificate_params()).await
}

/// Returns the parameters of the harness's self-signed certificate, which
/// names `localhost` and `127.0.0.1` and keeps rcgen's default validity.
pub(crate) fn tls_certificate_params() -> rcgen::CertificateParams {
    rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
        .expect("certificate parameters")
}

/// Starts the server of [`start_tls_server`] with a certificate self-signed
/// from `certificate`.
pub(crate) async fn start_tls_server_with_certificate(
    mut config: ServerConfig,
    certificate: rcgen::CertificateParams,
) -> TlsTestServer {
    let identity_dir = tempfile::tempdir().expect("tls identity dir");
    let cert_path = identity_dir.path().join("server.crt");
    let key_path = identity_dir.path().join("server.key");
    let signing_key = rcgen::KeyPair::generate().expect("generate signing key");
    let certificate = certificate
        .self_signed(&signing_key)
        .expect("self-sign certificate");
    std::fs::write(&cert_path, certificate.pem()).expect("write certificate");
    std::fs::write(&key_path, signing_key.serialize_pem()).expect("write private key");

    config.transport = Some(TransportConfig::Tls(TlsServerConfig {
        cert_path: cert_path.display().to_string(),
        key_path: key_path.display().to_string(),
    }));
    let auth_token = bearer_token(&config);

    let (listener, addr) = bind_loopback().await;
    let (shutdown, shutdown_signal) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve_with_shutdown(
        config.validate().expect("validate the test config"),
        AppConfig::default(),
        listener,
        async move {
            let _ = shutdown_signal.await;
        },
    ));

    let server_url = format!("https://{addr}");
    let ca_cert_path = cert_path.display().to_string();
    TlsTestServer {
        client: client(&server_url, auth_token.clone(), Some(ca_cert_path)),
        server_url,
        addr,
        auth_token,
        shutdown,
        server,
        _identity_dir: identity_dir,
    }
}

/// Builds a client of the server at `server_url`.
fn client(server_url: &str, auth_token: Option<String>, ca_cert_path: Option<String>) -> Client {
    Client::new(
        ClientConfig {
            server_url: server_url.to_owned(),
            auth_token: auth_token.map(Into::into),
            actor: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: None,
            disable_transient_retry: false,
            ca_cert_path,
        },
        loonfs_types::Context::Service,
    )
    .expect("valid client config")
}

/// Returns the bearer token that a client of a server with `config` sends,
/// or `None` for a server without one.
fn bearer_token(config: &ServerConfig) -> Option<String> {
    match &config.auth {
        Some(AuthConfig::BearerToken { token }) => Some(token.expose().to_owned()),
        Some(AuthConfig::Open) | None => None,
    }
}

pub(crate) fn test_config(
    store: StoreConfig,
    auth_token: &str,
    content_token_secret: &str,
    writer_id: &str,
) -> ServerConfig {
    let mut config: ServerConfig = toml::from_str(
        r#"
bind = "127.0.0.1:0"
writer_id = "unused"

[store]
kind = "local_fs"
root = "unused"
"#,
    )
    .expect("parse the test config");
    config.auth = Some(AuthConfig::BearerToken {
        token: auth_token.into(),
    });
    config.content_token_secret = content_token_secret.into();
    config.writer_id = loonfs_test_support::ids::writer_id(writer_id);
    config.grep = Some(loonfs_server::GrepConfig {
        serve_queries: true,
        max_cache_bytes: None,
        worker: Default::default(),
    });
    config.min_publish_interval_ms = 0;
    config.store = store;
    config
}

pub(crate) mod http_split_support {
    use loonfs_client::PutFileOptions;
    use loonfs_types::DestinationBehavior;

    use loonfs_objectstore::local_fs_store::LocalFsStoreConfig;
    use loonfs_server::{ServerConfig, StoreConfig};

    pub(crate) const TEST_CONTENT_TOKEN_SECRET: &str = "test-content-token-secret";

    pub(crate) fn replace_file_options() -> PutFileOptions {
        PutFileOptions {
            behavior: DestinationBehavior::Replace,
            ..Default::default()
        }
    }

    pub(crate) fn test_config(
        store_root: std::path::PathBuf,
        writer_id: &str,
        key_prefix: &str,
    ) -> ServerConfig {
        super::test_config(
            StoreConfig::LocalFs(LocalFsStoreConfig {
                root: store_root.display().to_string(),
                key_prefix: Some(key_prefix.to_owned()),
            }),
            "test-token",
            TEST_CONTENT_TOKEN_SECRET,
            writer_id,
        )
    }
}
