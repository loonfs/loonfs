//! The order of a host's shutdown, and the probe routes, in a host that
//! composes only this crate.

use super::serve_until_shutdown;
use crate::{
    metrics_routes, probe_routes, AuthPolicy, HttpConfig, HttpHandles, HttpMetrics, HttpState,
    Namespaces, Scheduler, SchedulerConfig, SchedulerState, DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS,
    DEFAULT_MAINTENANCE_INTERVAL_MS, DEFAULT_MAX_CONCURRENT_DOWNLOADS,
    DEFAULT_MAX_CONCURRENT_MAINTENANCE, DEFAULT_MAX_CONCURRENT_UPLOADS,
    DEFAULT_MAX_IN_FLIGHT_REQUESTS, DEFAULT_METADATA_RETRY_INTERVAL_MS,
    DEFAULT_REQUEST_DEADLINE_MS, DEFAULT_ROUND_INTERVAL_MS,
};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use loonfs::metrics::MetricValue;
use loonfs::{ConfiguredObjectStoreKind, LoonFs, NamespaceId, SharedObjectStore, Writable};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{
    BlockingStore, KeyPredicate, OperationSelector, RecordedOperation, RecordingStore,
};
use loonfs_test_support::test_actor;
use loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tower::ServiceExt as _;

/// A host's state and scheduler over one runtime, as a host composes them.
struct TestHost {
    state: HttpState,
    scheduler: Scheduler,
}

async fn test_host(store: SharedObjectStore, writer_id: &str, config: SchedulerConfig) -> TestHost {
    let metrics = HttpMetrics::new();
    let runtime = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id(writer_id))
        .config(loonfs::RuntimeConfig {
            trace_mode: loonfs::TraceMode::Remote,
            min_publish_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .store_kind(ConfiguredObjectStoreKind::LocalFs)
        .metrics_recorder(metrics.recorder())
        .build()
        .await
        .expect("build the host runtime");
    let namespaces = Arc::new(Namespaces::<SchedulerState>::new(runtime.clone()));
    let scheduler = Scheduler::new(
        config,
        Arc::clone(&namespaces),
        None,
        metrics.recorder().as_ref(),
    );
    let state = HttpState::new(
        HttpConfig::new(
            "test-content-token-secret".into(),
            AuthPolicy::BearerToken("test-token".into()),
        ),
        HttpHandles {
            maintenance: runtime.maintenance(),
            runtime,
            namespaces,
            direct_transfers: None,
            grep_service: None,
            grep_indexing: None,
            metrics,
            usage_recorder: None,
        },
    );
    TestHost { state, scheduler }
}

/// Runs [`serve_until_shutdown`] for `host` in a task, with a listener that
/// a test doesn't connect to, until the returned sender fires.
fn spawn_host(
    host: &TestHost,
    shutdown_deadline_ms: u64,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<loonfs::Result<()>>,
) {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let state = host.state.clone();
    let scheduler = host.scheduler.clone();
    let task = tokio::spawn(async move {
        serve_until_shutdown(
            &state,
            &scheduler,
            shutdown_deadline_ms,
            |stop_accepting| stop_accepting,
            async move {
                let _ = shutdown_rx.await;
            },
        )
        .await
    });
    (shutdown_tx, task)
}

async fn test_runtime(store: SharedObjectStore, writer_id: &str) -> LoonFs<Writable> {
    LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id(writer_id))
        .store_kind(ConfiguredObjectStoreKind::LocalFs)
        .build()
        .await
        .expect("build writer")
}

/// Writes one file and folds it, so each call leaves one more delta run.
async fn write_and_fold(writer: &LoonFs<Writable>, namespace_id: &NamespaceId, path: &str) {
    let namespace = writer
        .open_namespace(namespace_id)
        .expect("open the namespace");
    namespace
        .put_file(path, b"body", &test_actor())
        .await
        .expect("write a file");
    namespace.fold_wal().await.expect("fold the file");
}

#[test]
fn the_config_defaults_are_the_crate_constants() {
    let scheduler = SchedulerConfig::default();
    assert_eq!(
        scheduler.max_concurrent_maintenance,
        DEFAULT_MAX_CONCURRENT_MAINTENANCE
    );
    assert_eq!(
        scheduler.maintenance_interval_ms,
        DEFAULT_MAINTENANCE_INTERVAL_MS
    );
    assert_eq!(
        scheduler.metadata_retry_interval_ms,
        DEFAULT_METADATA_RETRY_INTERVAL_MS
    );
    assert_eq!(scheduler.round_interval_ms, DEFAULT_ROUND_INTERVAL_MS);
    assert_eq!(
        scheduler.idle_session_close_after_ms,
        DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS
    );
    assert!(scheduler.makes_collection_pass && scheduler.sends_jobs);

    let http = HttpConfig::new("secret".into(), AuthPolicy::Open);
    assert!(http.serves_maintenance);
    assert_eq!(
        http.max_download_bytes,
        Some(loonfs::DEFAULT_MAX_READ_CONTENT_BYTES)
    );
    assert_eq!(
        http.max_upload_bytes,
        Some(loonfs::DEFAULT_MAX_READ_CONTENT_BYTES)
    );
    assert_eq!(
        http.max_concurrent_uploads,
        DEFAULT_MAX_CONCURRENT_UPLOADS.get()
    );
    assert_eq!(
        http.max_concurrent_downloads,
        DEFAULT_MAX_CONCURRENT_DOWNLOADS.get()
    );
    assert_eq!(
        http.max_in_flight_requests,
        Some(DEFAULT_MAX_IN_FLIGHT_REQUESTS)
    );
    assert_eq!(http.request_deadline_ms, DEFAULT_REQUEST_DEADLINE_MS);
}

/// Checks that the probes return `ok` and `ready` without a token, and that
/// readiness returns 503 `shutting_down` with `Retry-After: 1` once the
/// runtime's admission is closed while health still returns 200.
#[tokio::test]
async fn probe_routes_answer_without_a_token_and_readiness_refuses_during_shutdown() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let host = test_host(store, "probe-writer", SchedulerConfig::default()).await;
    let probes = probe_routes(&host.state);
    let get = |path: &'static str| {
        probes.clone().oneshot(
            Request::builder()
                .uri(path)
                .body(Body::empty())
                .expect("request"),
        )
    };
    for (path, body) in [("/health", "ok"), ("/readiness", "ready")] {
        let response = get(path).await.expect("response");
        assert_eq!(response.status(), StatusCode::OK, "GET {path}");
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("body");
        assert_eq!(&bytes[..], body.as_bytes(), "GET {path}");
    }

    host.state.runtime.close_admission();
    let response = get("/readiness").await.expect("response");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["retry-after"], "1");
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .expect("body");
    let error: loonfs_types::ErrorResponse = serde_json::from_slice(&bytes).expect("error");
    assert_eq!(error.code, "shutting_down");
    let response = get("/health").await.expect("response");
    assert_eq!(response.status(), StatusCode::OK, "health stays up");
    host.state.runtime.shutdown().await.expect("shutdown");
}

/// Checks that the metrics route refuses a request without the host's token
/// with 401, and with the token returns the Prometheus text in its content
/// type: a counter of the HTTP API's recorder, a gauge that a scrape reads
/// from the state, and the metadata cache's families.
#[tokio::test]
async fn the_metrics_route_requires_the_token_and_returns_the_prometheus_text() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let host = test_host(store, "metrics-writer", SchedulerConfig::default()).await;
    let metrics = metrics_routes(&host.state);
    let get = |token: Option<&'static str>| {
        let mut request = Request::builder().uri("/metrics");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        metrics
            .clone()
            .oneshot(request.body(Body::empty()).expect("request"))
    };

    for token in [None, Some("another-token")] {
        let response = get(token).await.expect("response");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{token:?}");
    }
    let response = get(Some("test-token")).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        crate::METRICS_CONTENT_TYPE
    );
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    let text = String::from_utf8(bytes.to_vec()).expect("the exposition is UTF-8");
    for series in [
        "loonfs_server_busy_rejections_total{kind=\"request\"} 0\n",
        "loonfs_server_upload_permits_available ",
        "# TYPE loonfs_segment_cache_gets_total counter\n",
    ] {
        assert!(text.contains(series), "{series}: {text}");
    }
    host.state.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a host composed from this crate alone closes admission before
/// it closes its listener, and that its shutdown folds the tail of every
/// open session within the deadline, so the store has no tail afterwards.
#[tokio::test]
async fn shutdown_closes_admission_before_the_listener_and_folds_each_open_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let config = SchedulerConfig {
        makes_collection_pass: false,
        sends_jobs: false,
        ..SchedulerConfig::default()
    };
    let host = test_host(store.clone(), "folding-host", config).await;
    let namespace_ids = ["fold-a", "fold-b"].map(namespace_id);
    let mut commits = Vec::new();
    for namespace_id in &namespace_ids {
        host.state
            .runtime
            .create_namespace(namespace_id, &test_actor())
            .await
            .expect("create the namespace");
        let commit = host
            .state
            .namespaces
            .open(namespace_id)
            .await
            .expect("open the session")
            .create_directory("/unfolded", &test_actor())
            .await
            .expect("claim and commit");
        commits.push(commit);
    }

    let runtime = host.state.runtime.clone();
    let admission_closed_at_listener_close = Arc::new(std::sync::Mutex::new(None));
    let observed = Arc::clone(&admission_closed_at_listener_close);
    bounded(
        Duration::from_secs(30),
        serve_until_shutdown(
            &host.state,
            &host.scheduler,
            60_000,
            |stop_accepting| async move {
                stop_accepting.await;
                *observed.lock().expect("lock") = Some(runtime.is_shutting_down());
            },
            std::future::ready(()),
        ),
    )
    .await
    .expect("shutdown finishes within its deadline")
    .expect("shutdown settles the runtime");
    assert_eq!(
        *admission_closed_at_listener_close.lock().expect("lock"),
        Some(true),
        "admission closes before the listener closes"
    );

    let reader = test_runtime(store, "folded-reader").await.maintenance();
    for (namespace_id, commit) in namespace_ids.iter().zip(&commits) {
        let stored = reader
            .diagnostics(namespace_id)
            .await
            .expect("namespace diagnostics");
        assert_eq!(stored.head_seq, commit.committed_seq);
        assert_eq!(
            stored.wal_tail_oldest_commit_at_ms, None,
            "the shutdown's close folds the tail of `{namespace_id}`"
        );
    }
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
    seed.create_namespace(&compacts, &test_actor())
        .await
        .expect("create the namespace");
    for index in 0..=DEFAULT_MAX_DELTA_RUNS.get() {
        write_and_fold(&seed, &compacts, &format!("/file-{index}")).await;
    }
    let later = ["b-later", "c-later"].map(namespace_id);
    for namespace_id in &later {
        seed.create_namespace(namespace_id, &test_actor())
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
    let config = SchedulerConfig {
        max_concurrent_maintenance: std::num::NonZeroUsize::MIN,
        ..SchedulerConfig::default()
    };
    let host = test_host(store.clone(), "round-shutdown-server", config).await;
    store.inner().block_next();
    let (shutdown_tx, server) = spawn_host(&host, 60_000);
    bounded(Duration::from_secs(10), store.inner().wait_until_blocked())
        .await
        .expect("the round's compaction unit reaches its first segment write");

    shutdown_tx.send(()).expect("trigger shutdown");
    while !host.state.runtime.is_shutting_down() {
        tokio::task::yield_now().await;
    }
    store.inner().release();
    bounded(Duration::from_secs(10), server)
        .await
        .expect("shutdown waits only for the compaction's next block")
        .expect("join the server task")
        .expect("shutdown settles the round and the runtime");

    let snapshot = host.state.metrics.snapshot();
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
    let host = test_host(
        store.clone(),
        "parked-round-server",
        SchedulerConfig::default(),
    )
    .await;
    host.state
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    store.block_next();
    let (shutdown_tx, server) = spawn_host(&host, shutdown_deadline_ms);
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the round's collection reaches the parked snapshot listing");

    shutdown_tx.send(()).expect("trigger shutdown");
    bounded(Duration::from_secs(10), server)
        .await
        .expect("shutdown does not wait for a parked step past its deadline")
        .expect("join the server task")
        .expect("an abandoned step does not fail the shutdown");
    assert!(host.state.runtime.is_shutting_down());
    store.release();
}

/// Checks that the close of a writer session whose fold is still running at
/// the shutdown deadline is dropped. The host settles without waiting for
/// the fold's manifest put, and the commit stays in the namespace's WAL
/// tail for the next writer to replay, as it does after a process dies.
///
/// The Tokio clock is paused, and the test moves it past the deadline once
/// the fold's manifest put is parked, so the deadline never races the disk
/// that the fold writes its segments to.
#[tokio::test(start_paused = true)]
async fn shutdown_drops_a_session_close_at_its_deadline_and_leaves_the_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("parked-close");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
    ));
    // Longer than each bound that the test waits under, so the paused clock
    // can't reach the deadline before the test moves it there.
    let shutdown_deadline_ms = 60_000;
    let config = SchedulerConfig {
        makes_collection_pass: false,
        sends_jobs: false,
        ..SchedulerConfig::default()
    };
    let host = test_host(store.clone(), "parked-close-server", config).await;
    host.state
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    let commit = host
        .state
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open the session")
        .create_directory("/unfolded", &test_actor())
        .await
        .expect("claim and commit");
    store.block_next();
    let (shutdown_tx, server) = spawn_host(&host, shutdown_deadline_ms);

    shutdown_tx.send(()).expect("trigger shutdown");
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the close's fold reaches its parked manifest put");
    assert!(
        !server.is_finished(),
        "the shutdown waits for the close until its deadline"
    );
    tokio::time::advance(Duration::from_millis(shutdown_deadline_ms)).await;
    bounded(Duration::from_secs(10), server)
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

/// The number of rounds that the scheduler of `host` finished without a
/// failure.
fn finished_rounds(host: &TestHost) -> u64 {
    let snapshot = host.state.metrics.snapshot();
    let rounds = snapshot
        .by_name("loonfs.maintenance.rounds")
        .find(|entry| entry.labels == [("result", "ok")])
        .map(|entry| entry.value.clone());
    match rounds {
        Some(MetricValue::Counter(rounds)) => rounds,
        _ => 0,
    }
}

/// Moves the paused clock in steps of 1 ms until the scheduler of `host`
/// has finished `rounds` rounds.
async fn wait_for_rounds(host: &TestHost, rounds: u64) {
    bounded(Duration::from_secs(60), async {
        while finished_rounds(host) < rounds {
            tokio::time::advance(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the scheduler finishes its round");
}

/// Checks that a host whose serving future is dropped leaves no scheduler
/// loop running: after the test aborts the task that serves, three round
/// intervals pass on the paused clock without a request to the store. The
/// same state and scheduler then serve again, and the second call's
/// scheduler makes its round at start.
#[tokio::test(start_paused = true)]
async fn dropping_the_serving_future_stops_the_scheduler_and_the_host_can_serve_again() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let round_interval_ms = 1_000;
    let config = SchedulerConfig {
        round_interval_ms: std::num::NonZeroU64::new(round_interval_ms).expect("nonzero"),
        ..SchedulerConfig::default()
    };
    let host = test_host(store.clone(), "dropped-host", config).await;

    let (_shutdown_tx, server) = spawn_host(&host, 60_000);
    wait_for_rounds(&host, 1).await;
    assert!(
        store
            .snapshot()
            .iter()
            .any(|operation| matches!(operation, RecordedOperation::List { .. })),
        "a round lists the store"
    );
    server.abort();
    server
        .await
        .expect_err("the aborted task returns no result");
    store.reset();
    for _ in 0..3 * round_interval_ms {
        tokio::time::advance(Duration::from_millis(1)).await;
    }
    let requests = store.snapshot();
    assert!(
        requests.is_empty(),
        "no scheduler loop runs after the serving future is dropped: {requests:?}"
    );
    assert_eq!(finished_rounds(&host), 1);
    assert!(!host.state.runtime.is_shutting_down());

    let (shutdown_tx, server) = spawn_host(&host, 60_000);
    wait_for_rounds(&host, 2).await;
    shutdown_tx.send(()).expect("trigger shutdown");
    bounded(Duration::from_secs(10), server)
        .await
        .expect("the second call shuts down")
        .expect("join the server task")
        .expect("shutdown settles the host");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
    let host = test_host(
        store.clone(),
        "readiness-shutdown-writer",
        SchedulerConfig::default(),
    )
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    let router = crate::router(host.state.clone()).merge(probe_routes(&host.state));
    store.arm();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = {
        let state = host.state.clone();
        let scheduler = host.scheduler.clone();
        tokio::spawn(async move {
            serve_until_shutdown(
                &state,
                &scheduler,
                1_000,
                |stop_accepting| async move {
                    axum::serve(listener, router)
                        .with_graceful_shutdown(stop_accepting)
                        .await
                        .expect("serve the listener");
                },
                async move {
                    let _ = shutdown_rx.await;
                },
            )
            .await
        })
    };

    let slow = tokio::spawn(get(addr, "/v0/namespaces/missing"));
    bounded(Duration::from_secs(1), store.wait_until_blocked())
        .await
        .expect("slow request parks in the store");

    shutdown_tx.send(()).expect("trigger shutdown");
    bounded(Duration::from_secs(1), async {
        while !host.state.runtime.is_shutting_down() {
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
    let slow = bounded(Duration::from_secs(1), slow)
        .await
        .expect("slow request completes")
        .expect("join slow request");
    let slow = String::from_utf8(slow).expect("slow response is utf-8");
    assert!(slow.starts_with("HTTP/1.1 404 Not Found\r\n"), "{slow}");

    bounded(Duration::from_secs(30), server)
        .await
        .expect("serve_until_shutdown finishes")
        .expect("join server task")
        .expect("shutdown settles the host");
    tokio::net::TcpStream::connect(addr)
        .await
        .expect_err("the listener stops accepting after the slow request finishes");
}
