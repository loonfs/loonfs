//! Maintenance jobs: the store requests of the metadata job, the retention
//! window job, jobs against namespaces that do not exist or are deleted,
//! jobs on a pool, and the install of a builder's result.

use super::super::extractors::MAX_JSON_BODY_BYTES;
use super::*;
use crate::WriterSessions as _;
use loonfs::{Build, Namespace, ReadOnly};
use loonfs_objectstore::keys::extension_segment_object_key;
use loonfs_objectstore::layout::{parse_object_key, DurableObjectFamily};
use loonfs_objectstore::ObjectStoreExtension as _;
use loonfs_test_support::ids::writer_id;
use loonfs_test_support::stores::{RecordedOperation, RecordingStore};
use loonfs_types::format::build_result::{
    encode_build_result_json, BuildResultPayload, ExtensionRunChange, ExtensionSegmentChange,
    StoredBuild,
};
use loonfs_types::format::manifest::MetadataRowFamily;
use loonfs_types::format::manifest::{
    ExtensionRunRef, ExtensionSegmentRef, MetadataSegmentRef, EXTENSION_SEGMENT_FORMAT_VERSION,
};
use loonfs_types::format::segment_blocks::BlockHandle;
use loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS;
use loonfs_types::{BuildId, Checksum, ChecksumAlgorithm, ExtensionSegmentId, RunNo};
use loonfs_types::{InstallRequest, RunMaintenanceJobRequest};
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
    let writer = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(writer_id("history-writer"))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let maintenance = writer.clone();
    for namespace_id in namespaces {
        writer
            .create_namespace(namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(namespace_id)
            .await
            .expect("open namespace");
        for index in 0..DEFAULT_MAX_DELTA_RUNS.get() + 2 {
            namespace
                .put_file(&format!("/file-{index}"), b"body")
                .await
                .expect("put a file");
            // Each fold publishes the commit as its own delta run.
            maintenance
                .open_namespace(namespace_id)
                .await
                .expect("open namespace")
                .fold_wal()
                .await
                .expect("fold the tail");
        }
    }
    writer.shutdown().await.expect("shut down the writer");
}

/// The keys of the metadata segments that the store recorded GETs of, in
/// order, each with the number of manifest publications that the store
/// recorded before the GET, and the number of manifest publications.
fn segment_gets_and_manifest_puts(
    store: &RecordingStore<LocalFsStore>,
) -> (Vec<(String, usize)>, usize) {
    let mut segment_gets = Vec::new();
    let mut manifest_puts = 0;
    for operation in store.snapshot() {
        let family = parse_object_key(operation.key()).map(|key| key.family());
        match (&operation, family) {
            (
                RecordedOperation::Get { .. } | RecordedOperation::GetWithMetadata { .. },
                Some(DurableObjectFamily::MetadataSegment),
            ) => segment_gets.push((operation.key().to_owned(), manifest_puts)),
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
/// after the run lists. The one exception is a revision segment, which two
/// units can each read once: the base compaction of the layouts group,
/// which reads the basis's revisions to find the chains that no revision
/// refers to, and the compaction of the revisions group. Each fold writes a
/// layout row and a bytes row to the layouts group and one revision row, so
/// the layouts group has more delta rows and compacts first, and its scan
/// reads the revision segments that the revisions group's compaction then
/// reads again. Each unit ends with its manifest put, so the GETs between
/// two manifest puts are one unit's.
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
    let segment_families = async || {
        loonfs_core::test_support::namespace_store(store.as_ref(), &namespace)
            .load_current_manifest()
            .await
            .expect("current manifest")
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .map(|segment| {
                (
                    loonfs_objectstore::keys::metadata_segment(
                        &segment.owner_namespace_id,
                        &segment.segment_id,
                    ),
                    segment.family,
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let segment_keys = async || {
        segment_families()
            .await
            .into_keys()
            .collect::<BTreeSet<_>>()
    };
    let families = segment_families().await;
    let before = segment_keys().await;

    store.reset();
    let (status, body) = run(&router, &namespace, r#"{"kind":"metadata"}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"]["kind"], "caught_up");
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
    let read = segment_gets
        .iter()
        .map(|(key, _)| key.clone())
        .collect::<BTreeSet<_>>();
    let units_of = |key: &String| {
        segment_gets
            .iter()
            .filter(|(get, _)| get == key)
            .map(|(_, unit)| *unit)
            .collect::<Vec<_>>()
    };
    for key in &read {
        let units = units_of(key);
        let distinct = units.iter().collect::<BTreeSet<_>>();
        assert_eq!(
            distinct.len(),
            units.len(),
            "one unit read `{key}` twice: {units:?}"
        );
        assert!(
            units.len() == 1
                || (units.len() == 2
                    && families.get(key) == Some(&MetadataRowFamily::FileRevisions)),
            "two units read `{key}`, which isn't a revision segment, or more than two \
             did: {units:?}, {:?}",
            families.get(key)
        );
    }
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

/// Checks that, when the runtime's writer sessions don't build, a `metadata`
/// run on an open session over a namespace with a compaction unit due and
/// nothing to fold returns `caught_up` with no unit and sends no put, and
/// that the due report still shows the unit due.
#[tokio::test]
async fn a_metadata_run_that_doesnt_build_reports_only_the_fold_and_the_due_report_shows_the_unit()
{
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let namespace = namespace_id("built-elsewhere");
    write_delta_runs(store.clone(), &[&namespace]).await;
    let mut options = test_options(directory.path(), "metadata-run");
    options.grep = GrepHandles::Disabled;
    let (router, state) = test_app(
        options,
        TestAppOptions {
            store: Some(store.clone()),
            writer_builds: Some(false),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");
    // The open claims the namespace, and the run's own puts are counted
    // after it.
    let _session = state.namespaces.open(&namespace).await.expect("open");

    store.reset();
    let (status, body) = run(&router, &namespace, r#"{"kind":"metadata"}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["outcome"]["kind"], "caught_up", "{body}");
    assert_eq!(body["compaction_units"], 0, "{body}");
    assert_eq!(
        store.count(OperationSelector::Put),
        0,
        "{:#?}",
        store.snapshot()
    );
    let (status, body) = due(&router, &namespace).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["compaction_due"], true, "{body}");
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
        .create_namespace(&deleted)
        .await
        .expect("create namespace");
    state
        .runtime
        .open_namespace(&deleted)
        .await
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
        .create_namespace(&namespace_id("pooled"))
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
    let other = loonfs::test_support::writer(store.clone(), "other-runtime").await;
    other
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let session = other
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    session
        .put_file("/tail.txt", b"tail")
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
        .put_file("/later.txt", b"later")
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
                "compaction_due": false,
                "retention_advance": {"due": "no_window"},
            });
            if let Some(index) = index {
                report["grep_index_due"] = serde_json::json!(index);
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
            .put_file("/second", b"body")
            .await
            .expect("put a file");
        writer.fold_wal().await.expect("fold the tail");
        assert_eq!(due(&router, &namespace).await.0, StatusCode::OK);
        store.reset();
        let (status, body) = due(&router, &namespace).await;
        assert_eq!((status, &body), (StatusCode::OK, &report(index)));
        assert_eq!(requests(&store), idle_requests, "{grep:?} with a session");
        assert!(
            loonfs::test_support::writer_position_manifest_no(&state.runtime, &namespace).is_some(),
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

/// Checks that, when the runtime's writer sessions don't build, an enable of
/// an index that another runtime enabled marks no index work on the session
/// that the request opened.
#[tokio::test]
async fn an_enable_that_doesnt_build_marks_no_index_work() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace = namespace_id("indexed-elsewhere");
    write_one_folded_commit(store.clone(), &namespace).await;
    let enabler = loonfs::test_support::writer(store.clone(), "enabler").await;
    let enabled = enabler
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    GrepWorker::new(
        enabler.object_store(),
        enabler.read_only(),
        loonfs_grep::GrepStepBudget::default(),
    )
    .enable(&enabled)
    .await
    .expect("enable the index");
    drop(enabled);
    enabler.shutdown().await.expect("shut down the enabler");
    let (router, state, sessions) = fixtures::test_app_with_sessions(
        test_options(directory.path(), "enable-route"),
        TestAppOptions {
            store: Some(store),
            writer_builds: Some(false),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");

    let uri = format!("/v0/maintenance/namespaces/{namespace}/grep/index/enable");
    let (status, body) = send(&router, "POST", &uri, "").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let entry = sessions.entry(&namespace).expect("the enable's session");
    assert_eq!(entry.lock().expect("entry").index_marks, 0);
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// Writes one commit to a new namespace and folds it, through a runtime
/// that shuts down before the test's app starts.
async fn write_one_folded_commit(store: SharedObjectStore, namespace_id: &NamespaceId) {
    let writer = loonfs::test_support::writer(store, "history-writer").await;
    writer
        .create_namespace(namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(namespace_id)
        .await
        .expect("open namespace");
    namespace
        .put_file("/file", b"body")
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
        .create_namespace(&namespace)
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

/// A read-only runtime over `store`, the builder of the `install` tests,
/// with a handle of `namespace_id`.
async fn builder(store: SharedObjectStore, namespace_id: &NamespaceId) -> Namespace<ReadOnly> {
    LoonFs::builder_with_store(store, loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("builder")
        .namespace(namespace_id)
}

/// The body of an `install` job of the build result under `build_id`.
fn install_job(build_id: &BuildId) -> String {
    serde_json::to_string(&RunMaintenanceJobRequest::Install(InstallRequest {
        build_id: build_id.clone(),
    }))
    .expect("encode an install job")
}

/// Writes `build` to `namespace_id` in `store` as a builder does, and returns
/// the body of an `install` job of the result.
async fn install_body(
    store: &Arc<RecordingStore<LocalFsStore>>,
    namespace_id: &NamespaceId,
    build: &Build,
) -> String {
    let build_id = builder(store.clone(), namespace_id)
        .await
        .put_build(build)
        .await
        .expect("write a build result");
    install_job(&build_id)
}

/// Writes a build result object of `namespace_id` to `store` whose build is
/// `build` after `edit` changes its JSON, and returns the body of an
/// `install` job of the object. The object is written without a builder's
/// checks, so it can record a build that no builder writes.
async fn edited_install_body(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
    build: &Build,
    edit: impl FnOnce(&mut serde_json::Value),
) -> String {
    let mut encoded = serde_json::to_value(StoredBuild::from(build)).expect("encode a build");
    edit(&mut encoded);
    let build_id = BuildId::generate();
    let object = encode_build_result_json(BuildResultPayload {
        build_id: build_id.clone(),
        build: serde_json::from_value(encoded).expect("the edited build decodes"),
    })
    .expect("encode a build result");
    store
        .put(
            &loonfs_objectstore::keys::build_result(namespace_id, &build_id),
            Bytes::from(object.into_bytes()),
            PutMode::CreateIfAbsent,
        )
        .await
        .expect("write a build result");
    install_job(&build_id)
}

/// The requests that `store` recorded after the first, which is checked to
/// be an `install` job's GET of its build result.
fn requests_after_the_result_get(store: &RecordingStore<LocalFsStore>) -> Vec<RecordedOperation> {
    let mut requests = store.snapshot();
    assert!(!requests.is_empty(), "the job reads its build result");
    let first = requests.remove(0);
    assert!(
        matches!(first, RecordedOperation::Get { .. })
            && parse_object_key(first.key()).map(|key| key.family())
                == Some(DurableObjectFamily::BuildResult),
        "the job's first request is a GET of its build result: {first:?}"
    );
    requests
}

/// The output segment descriptors of `build`, a compaction unit's result.
fn output_segments(build: &Build) -> Vec<MetadataSegmentRef> {
    let StoredBuild::Compaction {
        output_segments, ..
    } = StoredBuild::from(build)
    else {
        panic!("a compaction unit's build result");
    };
    output_segments
}

/// The number of HEADs of metadata segments and the number of manifest
/// puts that `store` recorded.
fn segment_heads_and_manifest_puts(store: &RecordingStore<LocalFsStore>) -> (usize, usize) {
    let mut heads = 0;
    let mut manifest_puts = 0;
    for operation in store.snapshot() {
        let family = parse_object_key(operation.key()).map(|key| key.family());
        match (&operation, family) {
            (RecordedOperation::Head { .. }, Some(DurableObjectFamily::MetadataSegment)) => {
                heads += 1;
            }
            (
                RecordedOperation::Put { .. } | RecordedOperation::PutStreamed { .. },
                Some(DurableObjectFamily::MetadataManifest),
            ) => manifest_puts += 1,
            _ => {}
        }
    }
    (heads, manifest_puts)
}

/// The current manifest of `namespace_id` in `store`.
async fn current_manifest(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
) -> loonfs_types::format::manifest::NamespaceManifestPayload {
    loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("current manifest")
        .payload()
        .clone()
}

/// A store of a namespace with a compaction unit due, the test's app, whose
/// runtime isn't the namespace's writer yet, and a build of the unit by a
/// read-only runtime over the same store.
async fn built_unit(
    name: &str,
) -> (
    tempfile::TempDir,
    Arc<RecordingStore<LocalFsStore>>,
    NamespaceId,
    axum::Router,
    HttpState,
    Build,
) {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let namespace = namespace_id(name);
    write_delta_runs(store.clone(), &[&namespace]).await;
    let mut options = test_options(directory.path(), name);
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
    let build = builder(store.clone(), &namespace)
        .await
        .build_compaction_unit()
        .await
        .expect("build")
        .expect("a compaction unit is due");
    (directory, store, namespace, router, state, build)
}

/// Checks that an `install` job of a builder's compaction unit, sent to a
/// server that isn't the namespace's writer, reads the result that the
/// builder wrote with one GET, claims the namespace (the writer epoch rises
/// by one), sends one HEAD for each output and two manifest puts (the
/// claim's and the install's), and returns `installed` with the manifest
/// that readers then see, and that the same request again sends the GET and
/// the HEADs and no put and returns `refused` because its inputs are gone.
/// A job of an ID that no builder wrote returns `build_not_found` after its
/// GET and claims nothing.
#[tokio::test]
async fn an_install_job_claims_installs_a_builders_unit_and_refuses_it_again() {
    let (_directory, store, namespace, router, state, build) = built_unit("installed").await;
    let outputs = output_segments(&build).len();
    let before = current_manifest(&store, &namespace).await;
    let body = install_body(&store, &namespace, &build).await;

    store.reset();
    let (status, error) = run(&router, &namespace, &install_job(&BuildId::generate())).await;
    assert_eq!(
        (status, error["code"].as_str()),
        (StatusCode::NOT_FOUND, Some("build_not_found")),
        "{error}"
    );
    assert_eq!(requests_after_the_result_get(&store), []);

    store.reset();
    let (status, installed) = run(&router, &namespace, &body).await;
    assert_eq!(status, StatusCode::OK, "{installed}");
    assert_eq!(installed["kind"], "install");
    assert_eq!(installed["outcome"]["kind"], "installed", "{installed}");
    requests_after_the_result_get(&store);
    assert_eq!(segment_heads_and_manifest_puts(&store), (outputs, 2));
    let after = current_manifest(&store, &namespace).await;
    assert_eq!(installed["outcome"]["manifest_no"], after.manifest_no.0);
    assert_eq!(after.writer_epoch.0, before.writer_epoch.0 + 1, "one claim");
    let (_, due) = due(&router, &namespace).await;
    assert_eq!(
        installed["outcome"]["compaction_due"],
        due["compaction_due"]
    );
    let reader = builder(store.clone(), &namespace).await;
    for index in 0..DEFAULT_MAX_DELTA_RUNS.get() + 2 {
        let file = reader
            .strong()
            .read_file(&format!("/file-{index}"))
            .await
            .expect("read a file after the install");
        assert_eq!(file.bytes, b"body");
    }

    store.reset();
    let (status, refused) = run(&router, &namespace, &body).await;
    assert_eq!(status, StatusCode::OK, "{refused}");
    assert_eq!(
        refused["outcome"],
        serde_json::json!({"kind": "refused", "reason": {"kind": "inputs_gone"}})
    );
    requests_after_the_result_get(&store);
    assert_eq!(segment_heads_and_manifest_puts(&store), (outputs, 0));
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// Checks that an `install` job keeps the compaction permit of its read of
/// the result until it returns, so while the job waits for an output's HEAD
/// the runtime's budget counts one compaction, and none once the job has
/// returned.
#[tokio::test]
async fn an_install_job_keeps_a_compaction_permit_until_it_returns() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::metadata_segment(),
        OperationSelector::Head,
    ));
    let namespace = namespace_id("install-permit");
    write_delta_runs(store.clone(), &[&namespace]).await;
    let mut options = test_options(directory.path(), "install-permit");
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
    let reader = builder(store.clone(), &namespace).await;
    let build = reader
        .build_compaction_unit()
        .await
        .expect("build")
        .expect("a compaction unit is due");
    let build_id = reader.put_build(&build).await.expect("write the result");
    let running = || state.runtime.execution_budget().stats().compactions_running;
    assert_eq!(running(), 0);

    store.block_next();
    let job = tokio::spawn({
        let (router, namespace) = (router.clone(), namespace.clone());
        async move { run(&router, &namespace, &install_job(&build_id)).await }
    });
    store.wait_until_blocked().await;
    assert_eq!(running(), 1, "the install has its read's permit");
    store.release();
    let (status, installed) = job.await.expect("join");
    assert_eq!(status, StatusCode::OK, "{installed}");
    assert_eq!(installed["outcome"]["kind"], "installed", "{installed}");
    assert_eq!(running(), 0);
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// Checks that a body that doesn't decode is refused before any store
/// request, that an object that isn't a build result, a compaction result
/// without an input run, a result that lists an input run or an output
/// twice, and a result planned from another namespace are refused after the
/// job's one GET, so before the job opens a session, and that an `install`
/// job whose output is missing returns `refused` with `output_missing` and
/// writes nothing. A result whose document is over the route's body limit
/// is read like any other, and is refused here for the output that it
/// repeats.
#[tokio::test]
async fn an_install_job_refuses_a_missing_output_and_rejects_a_bad_result_before_any_claim() {
    let (_directory, store, namespace, router, state, build) = built_unit("refused").await;
    let outputs = output_segments(&build);
    let missing = loonfs_objectstore::keys::metadata_segment_object_key(&outputs[0]);
    store.delete(&missing).await.expect("delete an output");

    for body in [
        r#"{"kind":"install"}"#,
        r#"{"kind":"install","build_id":"seg_3s0drmj8em84yb4mnetqkz2j0x"}"#,
        r#"{"kind":"install","build_id":"bld_3s0drmj8em84yb4mnetqkz2j0x","build":{}}"#,
    ] {
        store.reset();
        let (status, error) = run(&router, &namespace, body).await;
        assert_eq!(
            (status, error["code"].as_str()),
            (StatusCode::BAD_REQUEST, Some("invalid_request")),
            "{body}"
        );
        assert!(store.snapshot().is_empty(), "{body}: a store request");
    }

    // A descriptor repeated until the result passes the route's body limit.
    let descriptor = serde_json::to_string(&outputs[0]).expect("encode a descriptor");
    let repeats = MAX_JSON_BODY_BYTES / descriptor.len() + 1;
    let output = serde_json::to_value(&outputs[0]).expect("encode a descriptor");
    let large = edited_install_body(&store, &namespace, &build, |build| {
        build["output_segments"] = serde_json::Value::Array(vec![output.clone(); repeats]);
    })
    .await;
    let without_inputs = edited_install_body(&store, &namespace, &build, |build| {
        build["input_runs"] = serde_json::json!([]);
    })
    .await;
    let run_twice = edited_install_body(&store, &namespace, &build, |build| {
        let first = build["input_runs"][0].clone();
        build["input_runs"]
            .as_array_mut()
            .expect("the input runs")
            .push(first);
    })
    .await;
    let output_twice = edited_install_body(&store, &namespace, &build, |build| {
        build["output_segments"] = serde_json::json!([output, output]);
    })
    .await;
    let not_a_result = BuildId::generate();
    store
        .put(
            &loonfs_objectstore::keys::build_result(&namespace, &not_a_result),
            Bytes::from_static(b"not a build result"),
            PutMode::CreateIfAbsent,
        )
        .await
        .expect("write an object");
    let elsewhere = namespace_id("elsewhere");
    let planned_elsewhere = edited_install_body(&store, &elsewhere, &build, |_| {}).await;
    for (route, body, refused) in [
        (&namespace, install_job(&not_a_result), "is invalid"),
        (&namespace, without_inputs, "input"),
        (&namespace, run_twice, "twice"),
        (&namespace, output_twice, "twice"),
        (&namespace, large, "twice"),
        (&elsewhere, planned_elsewhere, "namespace `refused`"),
    ] {
        store.reset();
        let (status, error) = run(&router, route, &body).await;
        assert_eq!(
            (status, error["code"].as_str()),
            (StatusCode::BAD_REQUEST, Some("invalid_request")),
            "{refused}: {error}"
        );
        let message = error["message"].as_str().expect("an error message");
        assert!(message.contains(refused), "{refused}: {message}");
        assert_eq!(
            requests_after_the_result_get(&store),
            [],
            "{refused}: a request after the GET"
        );
    }

    // The open claims the namespace, and the job's own writes are counted
    // after it.
    let _session = state.namespaces.open(&namespace).await.expect("open");
    let body = install_body(&store, &namespace, &build).await;
    store.reset();
    let (status, refused) = run(&router, &namespace, &body).await;
    assert_eq!(status, StatusCode::OK, "{refused}");
    assert_eq!(
        refused["outcome"],
        serde_json::json!({
            "kind": "refused",
            "reason": {"kind": "output_missing", "object_key": missing}
        })
    );
    assert!(
        loonfs_test_support::stores::write_keys(&store.snapshot(), &KeyPredicate::any()).is_empty(),
        "a refusal of the outputs writes nothing"
    );
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// The requests with which a writer session confirms its position before
/// an `install` job of an extension's change reads the entry there: a HEAD
/// of the manifest after the position's and a read of the manifest
/// boundary.
const CONFIRMED_ENTRY_READ_REQUESTS: usize = 2;

/// Checks that an `install` job of a grep builder's change, a step that a
/// read-only runtime ran, sends one HEAD for each index segment that the
/// change adds and one manifest put, returns `installed`, and leaves the
/// changed entry in the manifest at the next change number, and that a
/// newer entry version, a state that grep doesn't decode, a disabled index
/// that lists runs, a reorganization whose input segment the entry after the
/// change doesn't list, an entry that moves the index's position back, and
/// an extension that the server doesn't build return `invalid_request`, and
/// a change of another change number returns `refused` with `inputs_gone`.
/// The job reads grep's entry from the session's position, which the
/// session confirms with [`CONFIRMED_ENTRY_READ_REQUESTS`] requests, and
/// sends no HEAD before a refusal, and an extension that the server doesn't
/// build is refused with no request after the job's GET of the result. A
/// change of another namespace returns `invalid_request` with no request
/// after the GET too, and not `inputs_gone`, which a builder would retry.
#[tokio::test]
async fn an_install_job_installs_a_grep_builders_change() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let namespace = namespace_id("indexed");
    write_one_folded_commit(store.clone(), &namespace).await;
    let other = namespace_id("other-indexed");
    write_one_folded_commit(store.clone(), &other).await;
    let (router, state) = test_app(
        test_options(directory.path(), "grep-install"),
        TestAppOptions {
            store: Some(store.clone()),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");
    let uri = format!("/v0/maintenance/namespaces/{namespace}/grep/index/enable");
    let (status, enabled) = send(&router, "POST", &uri, "").await;
    assert_eq!(status, StatusCode::OK, "{enabled}");
    let reader = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("builder");
    let worker = GrepWorker::new(
        store.clone() as SharedObjectStore,
        reader,
        loonfs_grep::GrepStepBudget::default(),
    );
    let build = worker
        .build(&namespace, GramIndexBuildPolicy::default())
        .await
        .expect("build")
        .expect("the backfill changes the entry");
    let StoredBuild::Extension {
        name,
        started_from_change_no,
        state: entry_state,
        runs,
        ..
    } = StoredBuild::from(&build)
    else {
        panic!("an extension's build result");
    };
    let mut added = Vec::new();
    for run in &runs {
        let ExtensionRunChange::Listed { segments, .. } = run else {
            panic!("the enabled entry has no run to keep");
        };
        for segment in segments {
            let ExtensionSegmentChange::Added(segment) = segment else {
                panic!("the enabled entry has no segment to keep");
            };
            added.push(segment.clone());
        }
    }
    assert!(!added.is_empty(), "the backfill writes index segments");

    for (body, refused) in [
        (
            edited_install_body(&store, &namespace, &build, |build| {
                build["format_version"] = serde_json::json!(2)
            })
            .await,
            "version `2` is not supported",
        ),
        (
            edited_install_body(&store, &namespace, &build, |build| {
                build["state"]["bogus"] = serde_json::json!(1)
            })
            .await,
            "members don't decode",
        ),
        (
            edited_install_body(&store, &namespace, &build, |build| {
                build["state"] = serde_json::json!({"status": {"kind": "disabled"}});
            })
            .await,
            "disabled grep entry lists segments",
        ),
        (
            edited_install_body(&store, &namespace, &build, |build| {
                build["state"]["reorganization"] = serde_json::json!({
                    "input_segment_ids": ["xseg_3s0drmj8em84yb4mnetqkz2j0x"],
                    "output_segment_ids": [],
                    "cursor_row_key": "",
                    "output_level": 1,
                    "output_run_no": 99
                });
            })
            .await,
            "reorganization input references missing segment",
        ),
        (
            edited_install_body(&store, &namespace, &build, |build| {
                build["state"]["status"]["captured_seq"] = serde_json::json!(0);
            })
            .await,
            "can't follow",
        ),
        (
            edited_install_body(&store, &namespace, &build, |build| {
                build["name"] = serde_json::json!("vectors")
            })
            .await,
            "extension `vectors`",
        ),
    ] {
        store.reset();
        let (status, error) = run(&router, &namespace, &body).await;
        assert_eq!(
            (status, error["code"].as_str()),
            (StatusCode::BAD_REQUEST, Some("invalid_request")),
            "{body}"
        );
        assert_eq!(error["param"], "/build_id", "{error}");
        let message = error["message"].as_str().expect("an error message");
        assert!(message.contains(refused), "{message}");
        let requests = requests_after_the_result_get(&store);
        let expected = if refused.starts_with("extension") {
            0
        } else {
            CONFIRMED_ENTRY_READ_REQUESTS
        };
        assert_eq!(requests.len(), expected, "{body}: {requests:?}");
    }
    let stale = edited_install_body(&store, &namespace, &build, |build| {
        build["started_from_change_no"] = serde_json::json!(99);
    })
    .await;
    store.reset();
    let (status, refused) = run(&router, &namespace, &stale).await;
    assert_eq!(status, StatusCode::OK, "{refused}");
    assert_eq!(refused["outcome"]["reason"]["kind"], "inputs_gone");
    let requests = requests_after_the_result_get(&store);
    assert_eq!(
        requests.len(),
        CONFIRMED_ENTRY_READ_REQUESTS,
        "{requests:?}"
    );

    let of_another_namespace = edited_install_body(&store, &other, &build, |_| {}).await;
    store.reset();
    let (status, error) = run(&router, &other, &of_another_namespace).await;
    assert_eq!(
        (status, error["code"].as_str()),
        (StatusCode::BAD_REQUEST, Some("invalid_request")),
        "{error}"
    );
    let requests = requests_after_the_result_get(&store);
    assert!(
        requests.is_empty(),
        "a change of another namespace is rejected before any claim: {requests:?}"
    );

    let body = install_body(&store, &namespace, &build).await;
    store.reset();
    let (status, installed) = run(&router, &namespace, &body).await;
    assert_eq!(status, StatusCode::OK, "{installed}");
    assert_eq!(installed["outcome"]["kind"], "installed", "{installed}");
    let heads = store
        .snapshot()
        .iter()
        .filter(|operation| {
            matches!(operation, RecordedOperation::Head { .. })
                && parse_object_key(operation.key()).map(|key| key.family())
                    == Some(DurableObjectFamily::ExtensionSegment)
        })
        .count();
    assert_eq!(
        (heads, segment_heads_and_manifest_puts(&store).1),
        (added.len(), 1),
        "one HEAD for each index segment that the entry adds, and one put"
    );
    let published = current_manifest(&store, &namespace).await.extensions[&name].clone();
    assert_eq!(
        Some(published.change_no),
        started_from_change_no.map(|change_no| change_no.successor().expect("a next number"))
    );
    assert_eq!(published.runs.len(), runs.len());
    assert_eq!(
        published
            .runs
            .iter()
            .flat_map(|run| run.segments.clone())
            .collect::<Vec<_>>(),
        added
    );
    assert_eq!(published.state(), &entry_state);
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// Writes `count` small objects as grep segments of `namespace_id`, from
/// number `first` on, and returns their descriptors. Nothing reads a
/// segment's rows during an install, so each object contains only its
/// number.
async fn write_grep_segments(
    store: &impl ObjectStore,
    namespace_id: &NamespaceId,
    first: u64,
    count: u64,
) -> Vec<ExtensionSegmentRef> {
    let mut segments = Vec::new();
    for number in first..first + count {
        let bytes = number.to_be_bytes();
        let handle = |offset| BlockHandle {
            offset,
            stored_bytes: 10,
            decoded_bytes: 10,
            crc32c: 0,
        };
        let segment = ExtensionSegmentRef {
            owner_namespace_id: namespace_id.clone(),
            segment_id: ExtensionSegmentId::parse(format!("xseg_{number:026}"))
                .expect("segment id"),
            checksum: Checksum::compute(ChecksumAlgorithm::Crc64nvme, &bytes),
            format_version: EXTENSION_SEGMENT_FORMAT_VERSION,
            row_count: 1,
            min_row_key: "text-a".to_owned(),
            max_row_key: "text-a".to_owned(),
            index_block: handle(10),
            filter_block: handle(0),
            filter_inline: None,
        };
        store
            .put_if_absent(
                &extension_segment_object_key(&grep_extension_name(), &segment),
                bytes::Bytes::copy_from_slice(&bytes),
            )
            .await
            .expect("write a grep segment");
        segments.push(segment);
    }
    segments
}

/// Checks that the result of a change that adds one segment to an existing
/// run of a grep entry of more than 1 MiB takes less than 16 KiB, because
/// the result keeps the entry's other runs by their numbers and the run's
/// other segments by their IDs. The install sends one HEAD, for the added
/// segment, and one manifest put.
#[tokio::test]
async fn an_install_job_of_a_change_to_a_large_entry_reads_a_small_result() {
    const RUNS: u64 = 40;
    const SEGMENTS_PER_RUN: u64 = 100;
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let namespace = namespace_id("large-entry");
    write_one_folded_commit(store.clone(), &namespace).await;
    let grep_state = serde_json::json!({"status": {
        "kind": "active", "captured_seq": 1, "built_through_seq": 1, "next_event_index": 0
    }})
    .as_object()
    .cloned()
    .expect("an object");
    let mut runs = Vec::new();
    for run_no in 0..RUNS {
        let segments = write_grep_segments(
            &*store,
            &namespace,
            run_no * SEGMENTS_PER_RUN,
            SEGMENTS_PER_RUN,
        )
        .await;
        runs.push(ExtensionRunRef {
            run_no: RunNo(run_no),
            level: 0,
            segments,
        });
    }
    // Another runtime publishes the large entry and shuts down, so the
    // test's app has no session of the namespace when the job arrives.
    let seed = loonfs::test_support::writer(store.clone(), "large-entry-seed").await;
    let handle = seed
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    let basis = handle.load_extension_basis().await.expect("basis");
    let installed = handle
        .install(Build::Extension(loonfs::engine::ExtensionBuild::new(
            &basis,
            grep_extension_name(),
            1,
            runs.clone(),
            grep_state.clone(),
        )))
        .await
        .expect("install the large entry");
    assert_matches!(installed, loonfs::InstallOutcome::Installed { .. });
    seed.shutdown().await.expect("shut down the seed runtime");
    let large =
        current_manifest(&store, &namespace).await.extensions[&grep_extension_name()].clone();
    let large_bytes = serde_json::to_vec(&large).expect("encode the entry").len();
    assert!(
        large_bytes > 1024 * 1024,
        "the entry takes {large_bytes} bytes"
    );

    let builder = builder(store.clone(), &namespace).await;
    let basis = builder.load_extension_basis().await.expect("basis");
    let last = runs.last_mut().expect("a run");
    last.segments
        .extend(write_grep_segments(&*store, &namespace, RUNS * SEGMENTS_PER_RUN, 1).await);
    let build = Build::Extension(loonfs::engine::ExtensionBuild::new(
        &basis,
        grep_extension_name(),
        1,
        runs.clone(),
        grep_state,
    ));
    let body = install_body(&store, &namespace, &build).await;
    let result_bytes = serde_json::to_vec(&StoredBuild::from(&build))
        .expect("encode the result")
        .len();
    assert!(
        result_bytes < 16 * 1024,
        "the change of one segment takes {result_bytes} bytes"
    );
    let (router, state) = test_app(
        test_options(directory.path(), "large-entry"),
        TestAppOptions {
            store: Some(store.clone()),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");
    // The open claims the namespace, and the jobs' own requests are counted
    // after it.
    let _session = state.namespaces.open(&namespace).await.expect("open");
    let stale = edited_install_body(&store, &namespace, &build, |build| {
        build["started_from_change_no"] = serde_json::json!(7);
    })
    .await;
    store.reset();
    let (status, refused) = run(&router, &namespace, &stale).await;
    assert_eq!(status, StatusCode::OK, "{refused}");
    assert_eq!(refused["outcome"]["reason"]["kind"], "inputs_gone");
    let requests = requests_after_the_result_get(&store);
    assert!(
        requests.iter().all(
            |operation| !matches!(operation, RecordedOperation::Head { .. })
                || parse_object_key(operation.key()).map(|key| key.family())
                    != Some(DurableObjectFamily::ExtensionSegment)
        ),
        "no HEAD of a segment"
    );
    assert_eq!(
        requests.len(),
        CONFIRMED_ENTRY_READ_REQUESTS,
        "the session confirms its position and reads the entry there: {requests:?}"
    );
    store.reset();
    let (status, response) = run(&router, &namespace, &body).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["outcome"]["kind"], "installed", "{response}");
    let heads = store
        .snapshot()
        .iter()
        .filter(|operation| {
            matches!(operation, RecordedOperation::Head { .. })
                && parse_object_key(operation.key()).map(|key| key.family())
                    == Some(DurableObjectFamily::ExtensionSegment)
        })
        .count();
    assert_eq!(
        (heads, segment_heads_and_manifest_puts(&store).1),
        (1, 1),
        "one HEAD for the added segment, and the install's put"
    );
    let changed =
        current_manifest(&store, &namespace).await.extensions[&grep_extension_name()].clone();
    assert_eq!(
        changed.change_no,
        large.change_no.successor().expect("a next number")
    );
    assert_eq!(changed.runs, runs);
    state.runtime.shutdown().await.expect("shutdown writer");
}

/// Checks that an `install` job whose output records another namespace as
/// its owner returns `refused` with `output_of_another_namespace` and sends
/// no HEAD, that one to a namespace that doesn't exist, under whose prefix
/// a result is stored, returns `namespace_not_found` from its session's
/// open, and that one to a deleted namespace whose result and outputs exist
/// returns `namespace_deleted` from the open.
#[tokio::test]
async fn an_install_job_refuses_foreign_outputs_and_meets_a_missing_or_deleted_namespace() {
    let (_directory, store, namespace, router, state, build) = built_unit("foreign").await;
    let foreign = edited_install_body(&store, &namespace, &build, |build| {
        build["output_segments"][0]["owner_namespace_id"] = serde_json::json!("elsewhere");
    })
    .await;
    // The open claims the namespace, and the job's own requests are counted
    // after it.
    let session = state.namespaces.open(&namespace).await.expect("open");
    store.reset();
    let (status, refused) = run(&router, &namespace, &foreign).await;
    assert_eq!(status, StatusCode::OK, "{refused}");
    assert_eq!(
        refused["outcome"]["reason"]["kind"],
        "output_of_another_namespace"
    );
    assert_eq!(segment_heads_and_manifest_puts(&store), (0, 0));

    let missing = namespace_id("missing");
    let to_missing = edited_install_body(&store, &missing, &build, |build| {
        build["planned_from"]["owner_namespace_id"] = serde_json::json!("missing");
        for output in build["output_segments"]
            .as_array_mut()
            .expect("output descriptors")
        {
            output["owner_namespace_id"] = serde_json::json!("missing");
        }
    })
    .await;
    let (status, error) = run(&router, &missing, &to_missing).await;
    assert_eq!(
        (status, error["code"].as_str()),
        (StatusCode::NOT_FOUND, Some("namespace_not_found")),
        "{error}"
    );

    let body = install_body(&store, &namespace, &build).await;
    session.delete().await.expect("delete namespace");
    let (status, error) = run(&router, &namespace, &body).await;
    assert_eq!(
        (status, error["code"].as_str()),
        (StatusCode::GONE, Some("namespace_deleted")),
        "{error}"
    );
    state.runtime.shutdown().await.expect("shutdown writer");
}
