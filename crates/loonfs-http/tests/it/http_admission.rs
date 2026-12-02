//! Request refusal, probe access, and store traffic at the host limit.

use crate::common::app;
use crate::common::http_split_support::test_config;
use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::stores::{BlockingStore, KeyPredicate, RecordingStore};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;
use tempfile::tempdir;
use tower::ServiceExt;

#[tokio::test]
async fn full_request_admission_refuses_an_unsent_body_and_keeps_probes_available() {
    let directory = tempdir().expect("temporary store");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = test_config(
        directory.path().join("store"),
        "admission-writer",
        "http-tests",
    );
    config.max_in_flight_requests = Some(std::num::NonZeroUsize::MIN);
    config.object_store = Some(store.clone());
    let (router, state) = app(config).await;
    let limit = state.http.request_limit().expect("request limit");
    let before = store.counts();
    let first_polls = Arc::new(AtomicUsize::new(0));
    let mut first = Box::pin(
        router
            .clone()
            .oneshot(create_namespace_request(unsent_body(&first_polls))),
    );
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert_eq!(first_polls.load(Ordering::SeqCst), 1);
    assert_eq!(limit.in_flight(), 1);

    let refused_polls = Arc::new(AtomicUsize::new(0));
    let refused = router
        .clone()
        .oneshot(create_namespace_request(unsent_body(&refused_polls)));
    let refused = loonfs_test_support::clock::bounded(std::time::Duration::from_secs(1), refused)
        .await
        .expect("refusal must not wait for a body")
        .expect("response");
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refused.headers()["retry-after"], "1");
    let request_id = refused.headers()["x-request-id"]
        .to_str()
        .expect("request id")
        .to_owned();
    let body = axum::body::to_bytes(refused.into_body(), 4096)
        .await
        .expect("error body");
    let error: loonfs_types::ErrorResponse = serde_json::from_slice(&body).expect("error envelope");
    assert_eq!(error.code, "server_busy");
    assert_eq!(error.request_id.as_deref(), Some(request_id.as_str()));
    assert_eq!(refused_polls.load(Ordering::SeqCst), 0);

    for path in ["/health", "/readiness?probe=1"] {
        let response = router.clone().oneshot(request(path)).await.expect("probe");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(limit.in_flight(), 1);
    }
    let rendered = loonfs_http::render_metrics(&state.http);
    assert!(rendered.contains("loonfs_server_in_flight_requests 1\n"));
    assert!(rendered.contains("loonfs_server_busy_rejections_total{kind=\"request\"} 1\n"));
    assert!(rendered.contains("method=\"POST\",route=\"/v0/namespaces\",status_class=\"5xx\"} 1\n"));

    // `/metrics` gets one independent scrape slot while general slots are full,
    // and rejects a second concurrent scrape until the first body finishes.
    let first_metrics = router
        .clone()
        .oneshot(request("/metrics"))
        .await
        .expect("first metrics scrape");
    assert_eq!(first_metrics.status(), StatusCode::OK);
    assert_eq!(limit.in_flight(), 1);
    let second_metrics = router
        .clone()
        .oneshot(request("/metrics"))
        .await
        .expect("second concurrent metrics scrape");
    assert_eq!(second_metrics.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(first_metrics);
    let third_metrics = router
        .clone()
        .oneshot(request("/metrics"))
        .await
        .expect("metrics scrape after first finishes");
    assert_eq!(third_metrics.status(), StatusCode::OK);
    drop(third_metrics);

    assert_eq!(store.counts(), before);
    drop(first);
    assert_eq!(limit.in_flight(), 0);

    let response = router
        .clone()
        .oneshot(request("/v0/namespaces/missing"))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(limit.in_flight(), 1);
    let admitted_counts = store.counts();
    assert_ne!(admitted_counts, before);
    axum::body::to_bytes(response.into_body(), 4096)
        .await
        .expect("body");
    assert_eq!(limit.in_flight(), 0);

    store.take();
    let http = &state.http;
    let uncapped = loonfs_http::HttpState::new(
        loonfs_http::HttpConfig {
            max_in_flight_requests: None,
            ..(*http.config).clone()
        },
        loonfs_http::HttpHandles {
            runtime: http.runtime.clone(),
            namespaces: Arc::clone(&http.namespaces),
            maintenance: http.maintenance.clone(),
            direct_transfers: http.direct_transfers.clone(),
            grep_service: http.grep_service.clone(),
            grep_indexing: http.grep_indexing.clone(),
            metrics: Arc::clone(&http.metrics),
            usage_recorder: http.usage_recorder.clone(),
        },
    );
    let response = loonfs_http::router(&uncapped)
        .oneshot(request("/v0/namespaces/missing"))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(store.counts(), admitted_counts);
    drop(response);
    let response = router
        .oneshot(request("/v0/capabilities"))
        .await
        .expect("response");
    assert_eq!(limit.in_flight(), 1);
    drop(response);
    assert_eq!(limit.in_flight(), 0);
    state.http.runtime.shutdown().await.expect("shutdown");
}

fn request(path: &str) -> Request<Body> {
    Request::builder()
        .uri(path)
        .header("authorization", "Bearer test-token")
        .header("Loonfs-Context", "service")
        .body(Body::empty())
        .expect("request")
}

fn create_namespace_request(body: Body) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v0/namespaces")
        .header("authorization", "Bearer test-token")
        .header("Loonfs-Context", "service")
        .header("content-type", "application/json")
        .header("content-length", "128")
        .header("loonfs-actor", "test-actor")
        .body(body)
        .expect("request")
}

fn unsent_body(polls: &Arc<AtomicUsize>) -> Body {
    let polls = Arc::clone(polls);
    Body::from_stream(futures::stream::poll_fn(move |_| {
        polls.fetch_add(1, Ordering::SeqCst);
        Poll::<Option<Result<Bytes, std::io::Error>>>::Pending
    }))
}

#[tokio::test]
async fn a_full_host_answers_busy_before_the_client_sends_any_body_byte() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let directory = tempdir().expect("temporary store");
    let store = Arc::new(BlockingStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        |_| true,
    ));
    let mut config = test_config(
        directory.path().join("store"),
        "unsent-body-writer",
        "http-tests",
    );
    config.max_in_flight_requests = Some(std::num::NonZeroUsize::MIN);
    config.object_store = Some(store.clone());
    let (router, state) = app(config).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    store.arm();
    let mut first = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    first.write_all(b"GET /v0/namespaces/missing HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-token\r\nLoonfs-Context: service\r\nConnection: close\r\n\r\n").await.expect("send headers");
    store.wait_until_blocked().await;

    let mut refused = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    refused.write_all(b"POST /v0/namespaces HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-token\r\nContent-Type: application/json\r\nContent-Length: 128\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n").await.expect("send headers only");
    let mut response = Vec::new();
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(1),
        refused.read_to_end(&mut response),
    )
    .await
    .expect("response before sending body")
    .expect("read response");
    let response = String::from_utf8(response).expect("response text");
    assert!(
        response.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
        "{response}"
    );
    assert!(response.contains("retry-after: 1\r\n"), "{response}");
    assert!(response.contains("\"code\":\"server_busy\""), "{response}");

    let mut probe = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect probe");
    probe
        .write_all(b"GET /readiness HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .expect("probe headers");
    let mut response = Vec::new();
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(1),
        probe.read_to_end(&mut response),
    )
    .await
    .expect("probe at request cap")
    .expect("probe response");
    assert!(response.starts_with(b"HTTP/1.1 200 OK\r\n"));
    store.release();
    first
        .read_to_end(&mut Vec::new())
        .await
        .expect("first response");
    server.abort();
    state.http.runtime.shutdown().await.expect("shutdown");
}
