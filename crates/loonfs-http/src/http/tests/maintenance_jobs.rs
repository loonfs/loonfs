//! Maintenance jobs: the store requests of the metadata job, the retention
//! window job, jobs against namespaces that do not exist or are deleted, and
//! jobs on a pool.

use super::*;
use crate::WriterSessions as _;
use loonfs_objectstore::layout::{parse_object_key, DurableObjectFamily};
use loonfs_test_support::ids::writer_id;
use loonfs_test_support::stores::{RecordedOperation, RecordingStore};
use loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS;
use std::collections::BTreeSet;

async fn run(
    router: &axum::Router,
    namespace_id: &NamespaceId,
    body: &str,
) -> (StatusCode, serde_json::Value) {
    let uri = format!("/v0/maintenance/namespaces/{namespace_id}/jobs");
    send(router, "POST", &uri, body).await
}

async fn send(
    router: &axum::Router,
    method: &str,
    uri: &str,
    body: &str,
) -> (StatusCode, serde_json::Value) {
    let actor = [("Loonfs-Actor", "maintenance-jobs")];
    let request = fixtures::request(method, uri, Some(body), &actor);
    let (status, _, bytes) = fixtures::send(router, request).await;
    (
        status,
        serde_json::from_slice(&bytes).expect("JSON response"),
    )
}

/// Reads the due report of `namespace_id`.
async fn due(router: &axum::Router, namespace_id: &NamespaceId) -> (StatusCode, serde_json::Value) {
    let uri = format!("/v0/maintenance/namespaces/{namespace_id}/due");
    send(router, "GET", &uri, "").await
}

/// Writes enough folded commits to each namespace that a metadata
/// compaction is due, through a runtime that shuts down before the test's
/// app starts, so no writer session compacts the namespaces on its own.
async fn write_delta_runs(store: SharedObjectStore, namespaces: &[&NamespaceId]) {
    let actor = loonfs_test_support::test_actor();
    let writer = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(writer_id("history-writer"))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("writer");
    let maintenance = writer.clone();
    for namespace_id in namespaces {
        writer
            .create_namespace(namespace_id, &actor)
            .await
            .expect("create namespace");
        let namespace = writer.open_namespace(namespace_id).expect("open namespace");
        for index in 0..DEFAULT_MAX_DELTA_RUNS.get() + 2 {
            namespace
                .put_file(&format!("/file-{index}"), b"body", &actor)
                .await
                .expect("put a file");
            // Each fold publishes the commit as its own delta run.
            maintenance
                .open_namespace(namespace_id)
                .expect("open namespace")
                .fold_wal()
                .await
                .expect("fold the tail");
        }
    }
    writer.shutdown().await.expect("shut down the writer");
}

/// The keys of the metadata segments that the store recorded GETs of, in
/// order, and the number of manifest publications that it recorded.
fn segment_gets_and_manifest_puts(store: &RecordingStore<LocalFsStore>) -> (Vec<String>, usize) {
    let mut segment_gets = Vec::new();
    let mut manifest_puts = 0;
    for operation in store.snapshot() {
        let family = parse_object_key(operation.key()).map(|key| key.family());
        match (&operation, family) {
            (
                RecordedOperation::Get { .. } | RecordedOperation::GetWithMetadata { .. },
                Some(DurableObjectFamily::MetadataSegment),
            ) => segment_gets.push(operation.key().to_owned()),
            (
                RecordedOperation::Put { .. } | RecordedOperation::PutStreamed { .. },
                Some(DurableObjectFamily::MetadataManifest),
            ) => manifest_puts += 1,
            _ => {}
        }
    }
    (segment_gets, manifest_puts)
}

/// Checks that one `metadata` run puts the manifest that claims the
/// namespace and one manifest for each compaction unit that it reports, and
/// that it reads each metadata segment at most once: every segment that the
/// units replace, and otherwise only segments that the manifest before or
/// after the run lists.
#[tokio::test]
async fn a_metadata_run_puts_a_manifest_per_unit_and_reads_each_segment_once() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let namespace = namespace_id("compacted");
    write_delta_runs(store.clone(), &[&namespace]).await;
    let mut options = test_options(directory.path(), "metadata-run");
    options.grep = GrepHandles::Disabled;
    let (router, state) = test_app(
        options,
        TestAppOptions {
            store: Some(store.clone()),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");
    let segment_keys = async || {
        loonfs_core::test_support::namespace_store(store.as_ref(), &namespace)
            .load_current_manifest()
            .await
            .expect("current manifest")
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .map(|segment| {
                loonfs_objectstore::keys::metadata_segment(
                    &segment.owner_namespace_id,
                    &segment.segment_id,
                )
            })
            .collect::<BTreeSet<_>>()
    };
    let before = segment_keys().await;

    store.reset();
    let (status, body) = run(&router, &namespace, r#"{"kind":"metadata"}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"], "caught_up");
    let units = body["compaction_units"]
        .as_u64()
        .expect("a count of compaction units");
    assert!(units > 0, "the history needs a compaction unit");
    let (segment_gets, manifest_puts) = segment_gets_and_manifest_puts(&store);
    // The server's session claims the writer epoch with one manifest put
    // before its first unit.
    assert_eq!(
        u64::try_from(manifest_puts).expect("a put count"),
        units + 1,
        "the claim and one manifest put for each unit"
    );

    let after = segment_keys().await;
    let read = segment_gets.iter().cloned().collect::<BTreeSet<_>>();
    assert_eq!(read.len(), segment_gets.len(), "a segment read twice");
    let replaced = before.difference(&after).cloned().collect::<BTreeSet<_>>();
    assert!(
        replaced.is_subset(&read),
        "a replaced segment the units didn't read: {:?}",
        replaced.difference(&read).collect::<Vec<_>>()
    );
    let listed = before.union(&after).cloned().collect::<BTreeSet<_>>();
    assert!(
        read.is_subset(&listed),
        "a read of a segment that neither manifest lists: {:?}",
        read.difference(&listed).collect::<Vec<_>>()
    );
    state.runtime.shutdown().await.expect("shutdown writer");
}

#[tokio::test]
async fn runtime_jobs_and_the_due_report_return_fixed_codes_for_a_missing_and_a_deleted_namespace()
{
    let directory = tempdir().expect("tempdir");
    let (router, state) = test_app(
        test_options(directory.path(), "maintenance-jobs"),
        TestAppOptions::default(),
    )
    .await
    .expect("app");
    let missing = namespace_id("missing");
    let deleted = namespace_id("deleted");
    state
        .runtime
        .create_namespace(&deleted, &loonfs_test_support::test_actor())
        .await
        .expect("create namespace");
    state
        .runtime
        .open_namespace(&deleted)
        .expect("open namespace")
        .delete()
        .await
        .expect("delete namespace");

    let mut results = Vec::new();
    for kind in ["metadata", "gc", "retention", "retention_window"] {
        for namespace_id in [&missing, &deleted] {
            let body = format!(r#"{{"kind":"{kind}"}}"#);
            let (status, body) = run(&router, namespace_id, &body).await;
            let code = body["code"]
                .as_str()
                .unwrap_or_else(|| body["kind"].as_str().expect("job kind"));
            results.push(format!("{kind} {namespace_id}: {} {code}", status.as_u16()));
        }
    }
    for namespace_id in [&missing, &deleted] {
        let (status, body) = due(&router, namespace_id).await;
        let code = body["code"].as_str().expect("an error code");
        results.push(format!("due {namespace_id}: {} {code}", status.as_u16()));
    }
    assert_eq!(
        results,
        [
            "metadata missing: 404 namespace_not_found",
            "metadata deleted: 410 namespace_deleted",
            "gc missing: 404 namespace_not_found",
            "gc deleted: 200 gc",
            "retention missing: 404 namespace_not_found",
            "retention deleted: 410 namespace_deleted",
            "retention_window missing: 404 namespace_not_found",
            "retention_window deleted: 410 namespace_deleted",
            "due missing: 404 namespace_not_found",
            "due deleted: 410 namespace_deleted",
        ]
    );
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// Checks that a pool's `gc` run returns the pool's result, that a pool
/// with nothing under its prefix is `pool_not_found`, and that an invalid
/// pool ID is rejected as the path parameter.
#[tokio::test]
async fn a_pool_run_collects_the_pool_and_rejects_a_missing_or_invalid_pool() {
    let directory = tempdir().expect("tempdir");
    let (router, state) = test_app(
        test_options(directory.path(), "maintenance-jobs"),
        TestAppOptions::default(),
    )
    .await
    .expect("app");
    let pool_id = state
        .runtime
        .create_namespace(&namespace_id("pooled"), &loonfs_test_support::test_actor())
        .await
        .expect("create namespace")
        .pool_id;
    let run_pool = async |pool: &str, body: &str| {
        send(
            &router,
            "POST",
            &format!("/v0/maintenance/pools/{pool}/jobs"),
            body,
        )
        .await
    };

    let (status, body) = run_pool(pool_id.as_str(), r#"{"kind":"gc"}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["kind"], "gc");
    assert_eq!(body["pool_id"], pool_id.as_str());
    assert_eq!(
        body["deleted"],
        serde_json::json!({"content_objects": 0, "upload_sessions": 0})
    );

    let missing = loonfs_types::PoolId::generate();
    let (status, body) = run_pool(missing.as_str(), r#"{"kind":"gc"}"#).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["code"], ErrorCode::PoolNotFound.as_str());
    assert!(body["message"]
        .as_str()
        .expect("message")
        .contains(missing.as_str()));

    let (status, body) = run_pool("pool_NOT-VALID", r#"{"kind":"gc"}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], ErrorCode::InvalidRequest.as_str());
    assert_eq!(body["param"], "pool_id");

    let (status, body) = run_pool(pool_id.as_str(), r#"{"kind":"metadata"}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// Checks that a namespace's retention window is set at creation, changed
/// and cleared by `retention_window` runs, included in the namespace's
/// metadata, and copied by a fork, and that a window of zero, or one shorter
/// than the grace window, is rejected.
#[tokio::test]
async fn a_retention_window_is_set_at_creation_changed_by_runs_and_copied_by_a_fork() {
    let directory = tempdir().expect("tempdir");
    let (router, state) = test_app(
        test_options(directory.path(), "retention-window-runs"),
        TestAppOptions::default(),
    )
    .await
    .expect("app");
    let window = |body: &serde_json::Value| body.get("retention_window_ms").cloned();
    let short_ms = loonfs::GC_GRACE_WINDOW_MS - 1;
    let changed_ms = 2 * loonfs::GC_GRACE_WINDOW_MS;
    let rejected = |(status, body): (StatusCode, serde_json::Value)| {
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            (&body["code"], &body["param"]),
            (
                &serde_json::json!("invalid_request"),
                &serde_json::json!("/retention_window_ms")
            )
        );
    };

    for window_ms in [0, short_ms] {
        rejected(
            send(
                &router,
                "POST",
                "/v0/namespaces",
                &format!(r#"{{"namespace_id":"short","retention_window_ms":{window_ms}}}"#),
            )
            .await,
        );
    }
    let (status, created) = send(
        &router,
        "POST",
        "/v0/namespaces",
        r#"{"retention_window_ms":86400000}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let windowed = NamespaceId::parse(created["namespace_id"].as_str().expect("namespace ID"))
        .expect("the generated namespace ID is valid");
    assert_eq!(window(&created), Some(serde_json::json!(86_400_000)));

    for window_ms in [0, short_ms] {
        rejected(
            run(
                &router,
                &windowed,
                &format!(r#"{{"kind":"retention_window","retention_window_ms":{window_ms}}}"#),
            )
            .await,
        );
    }
    let (status, changed) = run(
        &router,
        &windowed,
        &format!(r#"{{"kind":"retention_window","retention_window_ms":{changed_ms}}}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{changed}");
    assert_eq!(
        changed,
        serde_json::json!({"kind": "retention_window", "namespace_id": windowed.as_str(), "retention_window_ms": changed_ms})
    );
    let (_, shown) = send(&router, "GET", &format!("/v0/namespaces/{windowed}"), "").await;
    assert_eq!(window(&shown), Some(serde_json::json!(changed_ms)));
    let (status, forked) = send(
        &router,
        "POST",
        &format!("/v0/namespaces/{windowed}/forks"),
        "{}",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{forked}");
    assert_eq!(
        window(&forked),
        Some(serde_json::json!(changed_ms)),
        "a fork copies its source's window"
    );

    let manifest_no = || async {
        state
            .maintenance
            .diagnostics(&windowed)
            .await
            .expect("diagnostics")
            .current_manifest_no
    };
    let before = manifest_no().await;
    for _ in 0..2 {
        let (status, cleared) = run(&router, &windowed, r#"{"kind":"retention_window"}"#).await;
        assert_eq!(status, StatusCode::OK, "{cleared}");
        assert_eq!(
            cleared,
            serde_json::json!({"kind": "retention_window", "namespace_id": windowed.as_str()})
        );
    }
    assert_eq!(
        manifest_no().await.map(|number| number.0),
        before.map(|number| number.0 + 1),
        "the first clear publishes a manifest, and the second finds nothing to change"
    );
    let (_, shown) = send(&router, "GET", &format!("/v0/namespaces/{windowed}"), "").await;
    assert_eq!(window(&shown), None);
    let forked_uri = format!(
        "/v0/namespaces/{}",
        forked["namespace_id"].as_str().expect("ID")
    );
    let (_, shown) = send(&router, "GET", &forked_uri, "").await;
    assert_eq!(
        window(&shown),
        Some(serde_json::json!(changed_ms)),
        "the fork keeps its own copy"
    );
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// Checks that a `metadata` job for a namespace that another runtime writes
/// runs as the namespace's writer: the server claims the namespace and folds
/// the other runtime's tail, and the other runtime's next commit returns
/// `writer_fenced`.
#[tokio::test]
async fn a_maintenance_job_for_a_namespace_another_runtime_writes_claims_it() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("written-elsewhere");
    let actor = loonfs_test_support::test_actor();
    let other = loonfs::test_support::writer(store.clone(), "other-runtime").await;
    other
        .create_namespace(&namespace_id, &actor)
        .await
        .expect("create namespace");
    let session = other.open_namespace(&namespace_id).expect("open namespace");
    session
        .put_file("/tail.txt", b"tail", &actor)
        .await
        .expect("a commit in the tail");
    let epoch = || async {
        loonfs_core::test_support::namespace_store(&store, &namespace_id)
            .load_read_state()
            .await
            .expect("the head")
            .writer_epoch
    };
    let before = epoch().await;
    let mut options = test_options(directory.path(), "job-claims");
    options.grep = GrepHandles::Disabled;
    let (router, _state) = test_app(
        options,
        TestAppOptions {
            store: Some(store.clone()),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");

    let (status, body) = run(
        &router,
        &namespace_id,
        r#"{"kind":"metadata","max_wal_tail_objects":1}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        epoch().await.0,
        before.0 + 1,
        "the job claims the namespace"
    );
    let fenced = session
        .put_file("/later.txt", b"later", &actor)
        .await
        .expect_err("the displaced writer's next commit");
    assert_eq!(fenced.code(), loonfs::ErrorCode::WriterFenced);
}

/// The GET, HEAD and LIST requests, and the writes, that `store` recorded
/// since its last reset.
fn requests(store: &RecordingStore<LocalFsStore>) -> [usize; 4] {
    let counts = store.counts();
    [
        counts.gets + counts.gets_with_metadata,
        counts.heads,
        counts.lists,
        counts.puts + counts.deletes,
    ]
}

/// Checks that the due report of an idle namespace reads the store, claims
/// nothing and opens no session, and costs the same whether or not the
/// server has a writer session for the namespace: 6 requests (4 GETs, a
/// HEAD and a LIST), and 9 on a server that builds the grep index, whose
/// check of index work loads the namespace's newest manifest again (2 GETs
/// and a LIST). With the index enabled, the report shows its backfill due,
/// which the check finds without a read of the change feed.
#[tokio::test]
async fn the_due_report_of_an_idle_namespace_costs_the_same_with_or_without_a_session() {
    for (grep, idle_requests, enabled_requests) in [
        (GrepHandles::Disabled, [4, 1, 1, 0], None),
        (GrepHandles::ServeAndBuild, [6, 1, 2, 0], Some([6, 1, 2, 0])),
    ] {
        let directory = tempdir().expect("tempdir");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        ));
        let namespace = namespace_id("idle");
        write_one_folded_commit(store.clone(), &namespace).await;
        let mut options = test_options(directory.path(), "due-report");
        options.grep = grep;
        let (router, state, sessions) = fixtures::test_app_with_sessions(
            options,
            TestAppOptions {
                store: Some(store.clone()),
                ..TestAppOptions::default()
            },
        )
        .await
        .expect("app");
        let index = grep.builds().then_some(false);
        let report = |index: Option<bool>| {
            let mut report = serde_json::json!({
                "namespace_id": "idle",
                "fold": {"due": "on_wal_growth"},
                "compaction": false,
                "retention_advance": {"due": "no_window"},
            });
            if let Some(index) = index {
                report["index"] = serde_json::json!(index);
            }
            report
        };
        // The first report loads the manifest into the manifest cache, as an
        // earlier read does on a server that has run for a while.
        assert_eq!(due(&router, &namespace).await.0, StatusCode::OK);

        store.reset();
        let (status, body) = due(&router, &namespace).await;
        assert_eq!((status, &body), (StatusCode::OK, &report(index)));
        assert_eq!(
            requests(&store),
            idle_requests,
            "{grep:?} without a session"
        );
        assert!(
            sessions.entry(&namespace).is_none(),
            "the report opened a session"
        );

        // A session that commits and folds leaves the tail as the other
        // runtime's fold did.
        let writer = sessions.open(&namespace).await.expect("open the session");
        writer
            .put_file("/second", b"body", &loonfs_test_support::test_actor())
            .await
            .expect("put a file");
        writer.fold_wal().await.expect("fold the tail");
        assert_eq!(due(&router, &namespace).await.0, StatusCode::OK);
        store.reset();
        let (status, body) = due(&router, &namespace).await;
        assert_eq!((status, &body), (StatusCode::OK, &report(index)));
        assert_eq!(requests(&store), idle_requests, "{grep:?} with a session");
        assert!(
            writer.has_current_writer_position(),
            "the session keeps its position"
        );

        if let Some(enabled_requests) = enabled_requests {
            let uri = format!("/v0/maintenance/namespaces/{namespace}/grep/index/enable");
            let (status, enabled) = send(&router, "POST", &uri, "").await;
            assert_eq!(status, StatusCode::OK, "{enabled}");
            assert_eq!(due(&router, &namespace).await.0, StatusCode::OK);
            store.reset();
            let (status, body) = due(&router, &namespace).await;
            assert_eq!((status, &body), (StatusCode::OK, &report(Some(true))));
            assert_eq!(
                requests(&store),
                enabled_requests,
                "with a backfilling index"
            );
        }
        drop(writer);
        state.runtime.shutdown().await.expect("shutdown writer");
    }
}

/// Writes one commit to a new namespace and folds it, through a runtime
/// that shuts down before the test's app starts.
async fn write_one_folded_commit(store: SharedObjectStore, namespace_id: &NamespaceId) {
    let actor = loonfs_test_support::test_actor();
    let writer = loonfs::test_support::writer(store, "history-writer").await;
    writer
        .create_namespace(namespace_id, &actor)
        .await
        .expect("create namespace");
    let namespace = writer.open_namespace(namespace_id).expect("open namespace");
    namespace
        .put_file("/file", b"body", &actor)
        .await
        .expect("put a file");
    namespace.fold_wal().await.expect("fold the tail");
    writer.shutdown().await.expect("shut down the writer");
}

/// Checks that the due report of an initializing namespace, whose creation
/// stopped before its activation, returns `404 namespace_not_found`, as for a
/// missing namespace.
#[tokio::test]
async fn the_due_report_of_an_initializing_namespace_is_not_found() {
    use loonfs_test_support::stores::{FailStore, InjectedError, OperationSelector};

    let directory = tempdir().expect("tempdir");
    let namespace = namespace_id("half");
    let store = Arc::new(FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(loonfs_objectstore::keys::metadata_manifest_object(
            &namespace,
            &loonfs::ManifestNo(2),
        )),
        OperationSelector::Put,
        InjectedError::Transport("activation".into()),
    ));
    let writer = loonfs::test_support::writer(store.clone(), "creator").await;
    store.fail_all();
    writer
        .create_namespace(&namespace, &loonfs_test_support::test_actor())
        .await
        .expect_err("the activation's put fails");
    store.clear();
    writer.shutdown().await.expect("shut down the creator");
    let mut options = test_options(directory.path(), "due-initializing");
    options.grep = GrepHandles::Disabled;
    let (router, state) = test_app(
        options,
        TestAppOptions {
            store: Some(store),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");
    let (status, body) = due(&router, &namespace).await;
    assert_eq!(
        (status, &body["code"]),
        (
            StatusCode::NOT_FOUND,
            &serde_json::json!("namespace_not_found")
        )
    );
    state.runtime.shutdown().await.expect("shutdown writer");
}
