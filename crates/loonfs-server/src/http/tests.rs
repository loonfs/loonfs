//! Host configuration, operational routes, and shutdown contracts.

mod admission;

use super::serve::{build_handles, RuntimeHandles, Settlement};
use super::{app, serve_with_shutdown, AppConfig};
use crate::{AuthConfig, ServerConfig, ServerError, StoreConfig};
use axum::http::StatusCode;
use loonfs::metrics::MetricValue;
use loonfs::{ConfiguredObjectStoreKind, LoonFs, SharedObjectStore, TraceMode, Writable};
use loonfs_client::{Client, ClientConfig};
use loonfs_http::HttpMetrics;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::local_fs_store::LocalFsStoreConfig;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{BlockingStore, KeyPredicate, OperationSelector, RecordingStore};
use loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS;
use loonfs_types::{CapabilityDocument, API_GROUP_FILESYSTEM_V0, API_GROUP_QUERY_V0};
use std::assert_matches;
use std::path::Path;
use std::sync::Arc;
use tempfile::tempdir;

#[tokio::test]
async fn build_handles_installs_jsonl_object_store_metrics_recorder() {
    let store_dir = tempdir().expect("store tempdir");
    let metrics_dir = tempdir().expect("metrics tempdir");
    let store = Arc::new(LocalFsStore::new(store_dir.path()).expect("store")) as SharedObjectStore;
    let config = test_config(store_dir.path(), "server-writer")
        .validate()
        .expect("valid config");
    let metrics_path = metrics_dir.path().join("object-store.ndjson");

    {
        let RuntimeHandles { runtime, .. } = build_handles(
            &config.config,
            &config.memory,
            config.writer_id.clone(),
            store,
            &HttpMetrics::new(),
            Some(metrics_path.clone().into_os_string()),
        )
        .await
        .expect("build handles");
        runtime
            .create_namespace(&namespace_id("metrics"), &loonfs_test_support::test_actor())
            .await
            .expect("create namespace");
    }

    let jsonl = std::fs::read_to_string(metrics_path).expect("read metrics");
    assert!(!jsonl.is_empty());
    assert!(!jsonl.contains("namespaces/metrics"));
}

/// Checks that a scrape renders every counter and gauge of the metadata
/// cache and the grep cache exactly once, so the recorder's snapshot
/// doesn't include a second copy of any of them.
#[tokio::test]
async fn runtime_and_grep_cache_metrics_render_from_the_cache_stats() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedObjectStore;
    let config = test_config(temp_dir.path(), "cache-metrics-writer");

    let (_router, state) = app(
        config.validate().expect("validate the test config"),
        options_with_store(store),
    )
    .await
    .expect("build app");
    assert!(
        state.http.grep_service.is_some(),
        "the test config serves grep"
    );
    let rendered = super::metrics::render(&state);

    for name in [
        "loonfs_head_cache_gets_total",
        "loonfs_head_cache_evictions_total",
        "loonfs_head_cache_evicted_decoded_bytes_total",
        "loonfs_head_cache_rejections_total",
        "loonfs_head_cache_rejected_decoded_bytes_total",
        "loonfs_segment_cache_gets_total",
        "loonfs_segment_cache_inserts_total",
        "loonfs_segment_cache_evictions_total",
        "loonfs_segment_cache_rejections_total",
        "loonfs_segment_cache_filter_skips_total",
        "loonfs_segment_cache_filter_false_positives_total",
        "loonfs_manifest_cache_gets_total",
        "loonfs_manifest_cache_inserts_total",
        "loonfs_manifest_cache_evictions_total",
        "loonfs_manifest_cache_rejections_total",
        "loonfs_wal_tail_cache_gets_total",
        "loonfs_wal_tail_cache_inserts_total",
        "loonfs_wal_tail_cache_evictions_total",
        "loonfs_wal_tail_cache_evicted_decoded_bytes_total",
        "loonfs_wal_tail_cache_rejections_total",
        "loonfs_wal_tail_cache_rejected_decoded_bytes_total",
        "loonfs_content_object_cache_gets_total",
        "loonfs_content_object_cache_inserts_total",
        "loonfs_content_object_cache_evictions_total",
        "loonfs_grep_cache_gets_total",
        "loonfs_grep_cache_inserts_total",
        "loonfs_grep_cache_evictions_total",
        "loonfs_grep_publications_total",
    ] {
        assert_eq!(
            rendered
                .matches(&format!("# TYPE {name} counter\n"))
                .count(),
            1,
            "counter `{name}`"
        );
    }
    for name in [
        "loonfs_segment_cache_retained_decoded_bytes",
        "loonfs_manifest_cache_retained_decoded_bytes",
        "loonfs_head_cache_retained_decoded_bytes",
        "loonfs_wal_tail_cache_retained_decoded_bytes",
        "loonfs_content_object_cache_retained_decoded_bytes",
        "loonfs_grep_cache_retained_decoded_bytes",
    ] {
        assert_eq!(
            rendered.matches(&format!("# TYPE {name} gauge\n")).count(),
            1,
            "gauge `{name}`"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::disallowed_methods,
    reason = "sleeping handler keeps one connection in flight past the drain budget"
)]
async fn graceful_shutdown_abandons_requests_at_the_deadline_and_settles_the_writer() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedObjectStore;
    let writer = test_runtime(store, "shutdown-deadline-writer").await;
    let handler_started = Arc::new(tokio::sync::Notify::new());
    let handler_signal = handler_started.clone();
    let router = axum::Router::new().route(
        "/slow",
        axum::routing::get(move || {
            let handler_signal = handler_signal.clone();
            async move {
                handler_signal.notify_one();
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                "late"
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    let shutdown_deadline_ms = 25;
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(super::serve::serve_and_settle(
        listener,
        router,
        60_000,
        Settlement {
            requests: None,
            runtime: writer.clone(),
            scheduler: loonfs_http::Scheduler::new(
                test_config(temp_dir.path(), "shutdown-deadline-writer").scheduler_config(),
                Arc::new(loonfs_http::Namespaces::new(writer.clone())),
                None,
                &loonfs::metrics::DefaultMetricsRecorder::new(),
            ),
            deadline_ms: shutdown_deadline_ms,
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    let client = tokio::spawn(async move {
        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connect client");
        stream
            .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("send slow request");
        let mut response = Vec::new();
        let read = stream.read_to_end(&mut response).await;
        (read, response)
    });
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(1),
        handler_started.notified(),
    )
    .await
    .expect("slow handler starts");

    shutdown_tx.send(()).expect("trigger shutdown");
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_millis(shutdown_deadline_ms + 1_000),
        server,
    )
    .await
    .expect("serve_and_settle returns within the drain deadline plus slack")
    .expect("join server task")
    .expect("shutdown settles the writer");
    assert!(writer.is_shutting_down(), "writer shutdown completed");

    // The abandoned request's connection closes without a response, either
    // at end of stream or with a reset.
    let (_read, response) =
        loonfs_test_support::clock::bounded(std::time::Duration::from_secs(5), client)
            .await
            .expect("connection closes once serve_and_settle returns")
            .expect("join client task");
    assert!(
        !String::from_utf8_lossy(&response).contains("200"),
        "abandoned request got a response: {response:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graceful_shutdown_drains_requests_and_settles_the_writer() {
    let temp_dir = tempdir().expect("tempdir");
    let config = test_config(temp_dir.path(), "shutdown-writer");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_with_shutdown(
        config.validate().expect("validate the test config"),
        AppConfig::default(),
        listener,
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    // The server accepts work while running.
    let client = Client::new(
        ClientConfig {
            server_url: format!("http://{addr}"),
            auth_token: Some("test-token".into()),
            actor: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: None,
            disable_transient_retry: false,
            ca_cert_path: None,
        },
        loonfs_types::Context::Service,
    )
    .expect("valid client config");
    client
        .create_namespace(Some(&namespace_id("demo")))
        .await
        .expect("create namespace over http");

    shutdown_tx.send(()).expect("trigger shutdown");
    server
        .await
        .expect("join server task")
        .expect("graceful shutdown settles background work");

    // The listener is closed once serve returns.
    std::net::TcpStream::connect(addr)
        .expect_err("listener should refuse connections after shutdown");
}

/// Writes one file and folds it, so each call leaves one more delta run.
async fn write_and_fold(writer: &LoonFs<Writable>, namespace_id: &loonfs::NamespaceId, path: &str) {
    writer
        .open_namespace(namespace_id)
        .expect("open the namespace")
        .put_file(path, b"body", &loonfs_test_support::test_actor())
        .await
        .expect("write a file");
    writer
        .open_namespace(namespace_id)
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the file");
}

#[tokio::test]
async fn a_round_stops_between_namespaces_and_cancels_streaming_on_shutdown() {
    let temp_dir = tempdir().expect("tempdir");
    let seed = test_runtime(
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")),
        "round-shutdown-seed",
    )
    .await;
    let compacts = namespace_id("a-compacts");
    seed.create_namespace(&compacts, &loonfs_test_support::test_actor())
        .await
        .expect("create the namespace");
    for index in 0..=DEFAULT_MAX_DELTA_RUNS.get() {
        write_and_fold(&seed, &compacts, &format!("/file-{index}")).await;
    }
    let later = ["b-later", "c-later"].map(namespace_id);
    for namespace_id in &later {
        seed.create_namespace(namespace_id, &loonfs_test_support::test_actor())
            .await
            .expect("create the namespace");
    }
    seed.shutdown().await.expect("stop the seed writer");

    let store = Arc::new(RecordingStore::new(
        BlockingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("store"),
            KeyPredicate::metadata_segment(),
            OperationSelector::Put,
        ),
        KeyPredicate::any(),
    ));
    let mut config = test_config(temp_dir.path(), "round-shutdown-server");
    config.max_concurrent_maintenance = std::num::NonZeroUsize::MIN;
    let (router, state) = app(
        config.validate().expect("validate the test config"),
        options_with_store(store.clone()),
    )
    .await
    .expect("build app");
    store.inner().block_next();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(super::serve::serve_and_settle(
        listener,
        router,
        60_000,
        Settlement {
            requests: state.http.request_limit().cloned(),
            runtime: state.http.runtime.clone(),
            scheduler: state.scheduler.clone(),
            deadline_ms: 60_000,
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(10),
        store.inner().wait_until_blocked(),
    )
    .await
    .expect("the round's compaction unit reaches its first segment write");

    shutdown_tx.send(()).expect("trigger shutdown");
    while !state.http.runtime.is_shutting_down() {
        tokio::task::yield_now().await;
    }
    store.inner().release();
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), server)
        .await
        .expect("shutdown waits only for the compaction's next block")
        .expect("join the server task")
        .expect("shutdown settles the round and the runtime");

    let snapshot = state.http.metrics.snapshot();
    let cancelled = snapshot
        .by_name("loonfs.maintenance.compactions")
        .find(|entry| entry.labels == [("outcome", "cancelled")])
        .map(|entry| entry.value.clone());
    assert_eq!(cancelled, Some(MetricValue::Counter(1)));
    for namespace_id in &later {
        let prefix = loonfs_objectstore::keys::namespace_prefix(namespace_id);
        assert!(
            !store
                .snapshot()
                .iter()
                .any(|operation| operation.key().starts_with(&prefix)),
            "no namespace starts its operations after shutdown, so `{namespace_id}` is never read"
        );
    }
}

#[tokio::test]
async fn shutdown_abandons_a_parked_round_at_its_deadline_and_settles_the_runtime() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("parked-collection");
    // The first round collects garbage, and collection lists snapshots first.
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::exact(loonfs_objectstore::keys::snapshot_prefix(&namespace_id)),
        OperationSelector::List,
    ));
    let shutdown_deadline_ms = 25;
    let mut config = test_config(temp_dir.path(), "parked-round-server");
    config.shutdown_deadline_ms = std::num::NonZeroU64::new(shutdown_deadline_ms).expect("nonzero");
    let (router, state) = app(
        config.validate().expect("validate the test config"),
        options_with_store(store.clone()),
    )
    .await
    .expect("build app");
    state
        .http
        .runtime
        .create_namespace(&namespace_id, &loonfs_test_support::test_actor())
        .await
        .expect("create the namespace");
    store.block_next();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(super::serve::serve_and_settle(
        listener,
        router,
        60_000,
        Settlement {
            requests: state.http.request_limit().cloned(),
            runtime: state.http.runtime.clone(),
            scheduler: state.scheduler.clone(),
            deadline_ms: shutdown_deadline_ms,
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(10),
        store.wait_until_blocked(),
    )
    .await
    .expect("the round's collection reaches the parked snapshot listing");

    shutdown_tx.send(()).expect("trigger shutdown");
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), server)
        .await
        .expect("shutdown does not wait for a parked step past its deadline")
        .expect("join the server task")
        .expect("an abandoned step does not fail the shutdown");
    assert!(state.http.runtime.is_shutting_down());
    store.release();
}

/// Checks that the close of a writer session whose fold is still running at
/// the shutdown deadline is dropped: the server settles without waiting for
/// the fold's manifest put, and the commit stays in the namespace's WAL
/// tail for the next writer to replay, as it does after a process dies.
#[tokio::test]
async fn shutdown_drops_a_session_close_at_its_deadline_and_leaves_the_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("parked-close");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
    ));
    let shutdown_deadline_ms = 25;
    let mut config = test_config(temp_dir.path(), "parked-close-server");
    config.grep = None;
    config.collection_pass = false;
    config.send_operations = false;
    config.shutdown_deadline_ms = std::num::NonZeroU64::new(shutdown_deadline_ms).expect("nonzero");
    let (router, state) = app(
        config.validate().expect("validate the test config"),
        options_with_store(store.clone()),
    )
    .await
    .expect("build app");
    let runtime = state.http.runtime.clone();
    runtime
        .create_namespace(&namespace_id, &loonfs_test_support::test_actor())
        .await
        .expect("create the namespace");
    let commit = state
        .http
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open the session")
        .create_directory("/unfolded", &loonfs_test_support::test_actor())
        .await
        .expect("claim and commit");
    store.block_next();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(super::serve::serve_and_settle(
        listener,
        router,
        60_000,
        Settlement {
            requests: state.http.request_limit().cloned(),
            runtime: runtime.clone(),
            scheduler: state.scheduler.clone(),
            deadline_ms: shutdown_deadline_ms,
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    shutdown_tx.send(()).expect("trigger shutdown");
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(10),
        store.wait_until_blocked(),
    )
    .await
    .expect("the close's fold reaches its parked manifest put");
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), server)
        .await
        .expect("shutdown does not wait for a parked close past its deadline")
        .expect("join the server task")
        .expect("a dropped close does not fail the shutdown");
    store.release();
    let stored = test_runtime(store.clone(), "parked-close-reader")
        .await
        .maintenance()
        .diagnostics(&namespace_id)
        .await
        .expect("namespace diagnostics");
    assert_eq!(stored.head_seq, commit.committed_seq);
    assert!(
        stored.wal_tail_oldest_commit_at_ms.is_some(),
        "the dropped close leaves the commit in the tail"
    );
}

/// Checks that, with `collection_pass = false` and `send_operations = false`,
/// `app`
/// builds the scheduler over the HTTP API's table of writer sessions, and
/// that `AppState::run_due_steps` closes an idle session in that table
/// without a store request.
#[tokio::test]
async fn app_state_run_due_steps_closes_an_idle_session_when_the_server_makes_no_round() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    ));
    for (index, mode) in [true, false].into_iter().enumerate() {
        let mut app_config = test_config(temp_dir.path(), "unmaintained-server");
        app_config.grep = None;
        app_config.serve_maintenance_api = mode;
        app_config.collection_pass = false;
        app_config.send_operations = false;
        app_config.idle_session_close_after_ms = std::num::NonZeroU64::MIN;
        let (_, state) = app(
            app_config.validate().expect("validate config"),
            options_with_store(store.clone()),
        )
        .await
        .expect("build app");
        // The table keeps the session open after the handle is dropped,
        // until the scheduler closes it.
        let sessions_open = || {
            state
                .http
                .metrics
                .snapshot()
                .by_name("loonfs.publisher.sessions_open")
                .find_map(|entry| match entry.value {
                    MetricValue::Gauge(value) => Some(value),
                    _ => None,
                })
                .unwrap_or(0)
        };

        let embedded_ns = namespace_id(&format!("unmaintained-embedded-{index}"));
        state
            .http
            .runtime
            .create_namespace(&embedded_ns, &loonfs_test_support::test_actor())
            .await
            .expect("create namespace");
        drop(
            state
                .http
                .namespaces
                .open(&embedded_ns)
                .await
                .expect("open session"),
        );
        assert_eq!(sessions_open(), 1);

        store.take();
        let opened_ms = state.http.runtime.monotonic_timer().monotonic_now_ms();
        while state.http.runtime.monotonic_timer().monotonic_now_ms() <= opened_ms + 1 {
            tokio::task::yield_now().await;
        }
        state.run_due_steps().await;
        assert_eq!(
            sessions_open(),
            0,
            "`AppState::run_due_steps` closes an idle session with `serve_maintenance_api = {mode}`"
        );
        assert!(
            store.take().is_empty(),
            "`AppState::run_due_steps` makes no store request for a session that never published"
        );
        state.http.runtime.shutdown().await.expect("shutdown");
    }
}

#[tokio::test]
async fn metrics_requires_authorization_and_health_and_readiness_do_not() {
    use tower::ServiceExt;

    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedObjectStore;
    let router = app(
        test_config(temp_dir.path(), "server-writer")
            .validate()
            .expect("validate the test config"),
        options_with_store(store),
    )
    .await
    .expect("build app")
    .0;
    for (uri, status) in [
        ("/metrics", StatusCode::UNAUTHORIZED),
        ("/health", StatusCode::OK),
        ("/readiness", StatusCode::OK),
    ] {
        let response = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), status, "GET {uri}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hidden_maintenance_surface_keeps_filesystem_and_query_routes_served() {
    use tower::ServiceExt;

    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedObjectStore;
    let mut config = test_config(temp_dir.path(), "hidden-maintenance-writer");
    config.serve_maintenance_api = false;
    let (router, state) = app(
        config.validate().expect("validate the test config"),
        options_with_store(store),
    )
    .await
    .expect("build app");

    let capabilities_response = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v0/capabilities")
                .header(axum::http::header::AUTHORIZATION, "Bearer test-token")
                .header("Loonfs-Context", "service")
                .header("Loonfs-Actor", "test-actor")
                .body(axum::body::Body::empty())
                .expect("capabilities request"),
        )
        .await
        .expect("capabilities response");
    assert_eq!(capabilities_response.status(), StatusCode::OK);
    let capabilities_body = axum::body::to_bytes(capabilities_response.into_body(), usize::MAX)
        .await
        .expect("capabilities body");
    let capabilities: CapabilityDocument =
        serde_json::from_slice(&capabilities_body).expect("capability document");
    assert_eq!(
        capabilities.api_groups,
        vec![
            API_GROUP_FILESYSTEM_V0.to_owned(),
            API_GROUP_QUERY_V0.to_owned(),
        ]
    );
    assert!(!capabilities
        .features
        .keys()
        .any(|feature| feature.starts_with("maintenance.")));
    capabilities
        .validate()
        .expect("the capability document is well formed");

    let diagnostics_response = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v0/maintenance/namespaces/hidden/diagnostics")
                .header(axum::http::header::AUTHORIZATION, "Bearer test-token")
                .header("Loonfs-Context", "service")
                .header("Loonfs-Actor", "test-actor")
                .body(axum::body::Body::empty())
                .expect("diagnostics request"),
        )
        .await
        .expect("diagnostics response");
    assert_eq!(diagnostics_response.status(), StatusCode::NOT_FOUND);
    let diagnostics_body = axum::body::to_bytes(diagnostics_response.into_body(), usize::MAX)
        .await
        .expect("diagnostics body");
    let diagnostics_error: serde_json::Value =
        serde_json::from_slice(&diagnostics_body).expect("diagnostics error");
    assert_eq!(diagnostics_error["code"], "route_not_found");
    assert!(diagnostics_error.get("feature").is_none());

    let namespace_id = namespace_id("hidden");
    state
        .http
        .runtime
        .create_namespace(&namespace_id, &loonfs_test_support::test_actor())
        .await
        .expect("create namespace");
    let commit_response = router
        .oneshot(
            axum::http::Request::builder()
                .method(axum::http::Method::POST)
                .uri("/v0/namespaces/hidden/commits")
                .header(axum::http::header::AUTHORIZATION, "Bearer test-token")
                .header("Loonfs-Context", "service")
                .header("Loonfs-Actor", "test-actor")
                .header(axum::http::header::CONTENT_TYPE, "application/json")
                .body(axum::body::Body::from(
                    r#"{
                        "commit_id":"hidden-maintenance-commit",
                        "operations":[{"kind":"create_directory","path":"/docs"}]
                    }"#,
                ))
                .expect("commit request"),
        )
        .await
        .expect("commit response");
    assert_eq!(commit_response.status(), StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::disallowed_methods,
    reason = "monotonic time bounds only this shutdown test check"
)]
async fn shutdown_refuses_new_requests_and_keeps_readiness_reachable_until_an_active_request_finishes(
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn get(addr: std::net::SocketAddr, path: &str) -> Vec<u8> {
        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connect to serving listener");
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-token\r\nLoonfs-Context: service\r\nConnection: close\r\n\r\n"
        );
        stream
            .write_all(request.as_bytes())
            .await
            .expect("send request");
        let mut response = Vec::new();
        stream
            .read_to_end(&mut response)
            .await
            .expect("read response");
        response
    }

    let temp_dir = tempdir().expect("tempdir");
    // The active request is a read of namespace `missing`, parked in the store.
    let missing = loonfs_objectstore::keys::namespace_prefix(&namespace_id("missing"));
    let store = Arc::new(BlockingStore::matching(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        move |context| context.key().contains(missing.as_str()),
    ));
    let mut config = test_config(temp_dir.path(), "readiness-shutdown-writer");
    let shutdown_deadline_ms = 1_000;
    config.shutdown_deadline_ms = std::num::NonZeroU64::new(shutdown_deadline_ms).expect("nonzero");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    let (router, state) = app(
        config.validate().expect("validate the test config"),
        options_with_store(store.clone()),
    )
    .await
    .expect("build app");
    store.arm();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(super::serve::serve_and_settle(
        listener,
        router,
        60_000,
        Settlement {
            requests: state.http.request_limit().cloned(),
            runtime: state.http.runtime.clone(),
            scheduler: state.scheduler.clone(),
            deadline_ms: shutdown_deadline_ms,
        },
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    let slow = tokio::spawn(get(addr, "/v0/namespaces/missing"));
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(1),
        store.wait_until_blocked(),
    )
    .await
    .expect("slow request parks in the store");

    shutdown_tx.send(()).expect("trigger shutdown");
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(1), async {
        while !state.http.runtime.is_shutting_down() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown closes admission");

    let readiness = get(addr, "/readiness").await;
    let readiness = String::from_utf8(readiness).expect("readiness is utf-8");
    assert!(
        readiness.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
        "readiness returns 503 during drain: {readiness}"
    );
    assert!(
        readiness.contains("\"code\":\"shutting_down\""),
        "readiness names the shutdown: {readiness}"
    );
    assert!(
        readiness.contains("retry-after: 1\r\n"),
        "readiness tells callers when to retry: {readiness}"
    );
    let late = get(addr, "/v0/namespaces/other").await;
    let late = String::from_utf8(late).expect("late response is utf-8");
    assert!(
        late.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
        "a request that arrives during the drain is refused: {late}"
    );
    assert!(
        late.contains("\"code\":\"shutting_down\""),
        "the refusal names the shutdown: {late}"
    );
    assert!(
        !slow.is_finished(),
        "the original request is still in flight"
    );
    assert!(
        !server.is_finished(),
        "the listener remains serving while the request drains"
    );

    store.release();
    let slow = loonfs_test_support::clock::bounded(std::time::Duration::from_secs(1), slow)
        .await
        .expect("slow request completes")
        .expect("join slow request");
    let slow = String::from_utf8(slow).expect("slow response is utf-8");
    assert!(slow.starts_with("HTTP/1.1 404 Not Found\r\n"), "{slow}");

    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(30), server)
        .await
        .expect("serve_and_settle finishes")
        .expect("join server task")
        .expect("shutdown settles the server");
    tokio::net::TcpStream::connect(addr)
        .await
        .expect_err("the listener stops accepting after the slow request finishes");
}

/// Holds the configured port and gives the store a root that is a regular
/// file. The reservation of the address fails first, so the build, which
/// would fail on the store root, doesn't run.
#[tokio::test]
async fn serve_reserves_the_address_before_it_builds_the_app() {
    let temp_dir = tempdir().expect("tempdir");
    let store_root = temp_dir.path().join("store-root-is-a-file");
    std::fs::write(&store_root, b"not a directory").expect("write the store root file");
    let held = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a port to hold");
    let mut config = test_config(&store_root, "reserve-before-build-writer");
    config.bind = held.local_addr().expect("held address").to_string();

    let error = super::serve::serve_on_address(
        config.validate().expect("validate the test config"),
        AppConfig::default(),
        std::future::pending(),
    )
    .await
    .expect_err("the address is held");

    assert_matches!(
        error,
        ServerError::Bind { .. },
        "a server that built first would report the store root"
    );
}

/// Serves on a configured address, which the server binds itself, and
/// answers a health probe once it listens.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_listens_on_the_configured_address_after_it_builds_the_app() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let temp_dir = tempdir().expect("tempdir");
    let addr = {
        let free = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a free port");
        free.local_addr().expect("free address")
    };
    let mut config = test_config(temp_dir.path(), "listen-after-build-writer");
    config.bind = addr.to_string();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(super::serve::serve_on_address(
        config.validate().expect("validate the test config"),
        AppConfig::default(),
        async move {
            let _ = shutdown_rx.await;
        },
    ));

    // A connection is refused until the socket listens, so the probe retries.
    let mut stream = loop {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(stream) => break stream,
            Err(_) => {
                assert!(
                    !server.is_finished(),
                    "the server stopped before it listened"
                );
                tokio::task::yield_now().await;
            }
        }
    };
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .expect("send the probe");
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .expect("read the probe's response");
    let response = String::from_utf8(response).expect("the response is utf-8");
    assert!(
        response.starts_with("HTTP/1.1 200 OK\r\n"),
        "the health probe is answered: {response}"
    );

    shutdown_tx.send(()).expect("trigger shutdown");
    server
        .await
        .expect("the server task finishes")
        .expect("the server shuts down");
}

fn options_with_store(store: SharedObjectStore) -> AppConfig {
    AppConfig {
        store: Some(store),
        direct_transfers: None,
    }
}

fn test_config(root: &Path, writer_id: &str) -> ServerConfig {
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
        token: "test-token".into(),
    });
    config.content_token_secret = "test-content-token-secret".into();
    config.writer_id = loonfs_test_support::ids::writer_id(writer_id);
    config.grep = Some(crate::config::GrepConfig {
        serve_queries: true,
        max_cache_bytes: None,
        worker: Default::default(),
    });
    config.min_publish_interval_ms = 0;
    config.store = StoreConfig::LocalFs(LocalFsStoreConfig {
        root: root.display().to_string(),
        key_prefix: Some("http-tests".to_owned()),
    });
    config
}

async fn test_runtime(store: SharedObjectStore, writer_id: &str) -> LoonFs<Writable> {
    LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id(writer_id))
        .config(loonfs::RuntimeConfig {
            trace_mode: TraceMode::Remote,
            ..loonfs::RuntimeConfig::default()
        })
        .store_kind(ConfiguredObjectStoreKind::LocalFs)
        .build()
        .await
        .expect("build writer")
}
