//! A writable session's own metadata compaction: started by its folds, and
//! cancelled by close and shutdown.

use super::*;
use crate::test_support::compactions;
use loonfs_core::control::LoadedManifest;
use loonfs_types::format::manifest::RunTier;
use loonfs_types::format::segment_blocks::DEFAULT_MIN_COMPACTION_RUNS;
use std::num::NonZeroU64;

/// Each write publishes one WAL object, so each write is folded.
const FOLD_EVERY_WRITE: NonZeroU64 = NonZeroU64::MIN;

/// Writes one file and waits for its fold and the compaction that fold
/// starts, so each call leaves one more delta run unless the session
/// compacted.
async fn write_and_settle(
    writer: &crate::LoonFs<crate::Writable>,
    namespace: &crate::Namespace<crate::Writable>,
    path: &str,
) {
    namespace.put_file(path, b"body").await.expect("put a file");
    namespace
        .wait_for_fold()
        .await
        .expect("the write's fold settles");
    writer.drain().await.expect("the fold's compaction settles");
}

async fn current_manifest<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> LoadedManifest {
    loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest")
}

/// Opens a session on a new namespace and writes until one more fold makes
/// compaction due.
///
/// The first fold writes each group's base, and every later fold adds a
/// delta run of about the same size, so the fold that brings the manifest to
/// a tier's worth of runs makes compaction due.
async fn session_one_fold_short<S: ObjectStore + ?Sized>(
    writer: &crate::LoonFs<crate::Writable>,
    store: &S,
    name: &str,
) -> crate::Namespace<crate::Writable> {
    let namespace_id = NamespaceId::parse(name).expect("namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    for write in 0..DEFAULT_MIN_COMPACTION_RUNS.get() {
        let runs = current_manifest(store, &namespace_id)
            .await
            .payload()
            .runs
            .len();
        if runs == DEFAULT_MIN_COMPACTION_RUNS.get() - 1 {
            return namespace;
        }
        write_and_settle(writer, &namespace, &format!("/file-{write}")).await;
    }
    panic!("every write should leave one more run");
}

/// A budget whose compactions run one at a time.
fn one_compaction_at_a_time() -> ExecutionBudget {
    ExecutionBudget::builder()
        .max_concurrent_compactions(NonZeroUsize::MIN)
        .build()
}

fn delta_runs(manifest: &LoadedManifest) -> usize {
    manifest
        .payload()
        .runs
        .iter()
        .filter(|run| run.tier == RunTier::Delta)
        .count()
}

/// A session whose compaction unit is parked at its first segment write.
/// Compaction became due on the session's own fold.
struct ParkedCompaction {
    _temp_dir: tempfile::TempDir,
    store: Arc<BlockingStore<LocalFsStore>>,
    recorder: Arc<DefaultMetricsRecorder>,
    writer: crate::LoonFs<crate::Writable>,
    namespace_id: NamespaceId,
    namespace: crate::Namespace<crate::Writable>,
}

impl ParkedCompaction {
    async fn manifest(&self) -> LoadedManifest {
        current_manifest(self.store.inner(), &self.namespace_id).await
    }
}

async fn park_a_session_compaction() -> ParkedCompaction {
    park_a_session_compaction_at(OperationSelector::Put).await
}

/// Parks the session's compaction unit at its first request to a metadata
/// segment that `operation` selects: its first segment write for `Put`, and
/// its install's first HEAD of an output for `Head`.
async fn park_a_session_compaction_at(operation: OperationSelector) -> ParkedCompaction {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::metadata_segment(),
        operation,
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .session_fold_at_wal_objects(FOLD_EVERY_WRITE)
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace = session_one_fold_short(&writer, store.inner(), "parked-compaction").await;
    let namespace_id = namespace.id().clone();

    // The unit waits for a permit until the gate is armed, so the first
    // segment write it parks at is its own.
    let mut permits = Vec::new();
    for _ in 0..crate::DEFAULT_MAX_CONCURRENT_COMPACTIONS.get() {
        permits.push(writer.execution_budget().compaction_permit().await);
    }
    namespace
        .put_file("/file-due", b"body")
        .await
        .expect("put the file whose fold makes compaction due");
    namespace.wait_for_fold().await.expect("the fold settles");
    store.block_next();
    drop(permits);
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the compaction unit reaches its first parked request");
    ParkedCompaction {
        _temp_dir: temp_dir,
        store,
        recorder,
        writer,
        namespace_id,
        namespace,
    }
}

#[tokio::test]
async fn a_session_streaming_compaction_survives_its_own_next_fold() {
    let parked = park_a_session_compaction().await;
    let parked_manifest_no = parked.manifest().await.manifest().manifest_no;

    parked
        .namespace
        .put_file("/during-compaction", b"written mid-job")
        .await
        .expect("put a file while the job is parked");
    parked
        .namespace
        .wait_for_fold()
        .await
        .expect("the fold publishes while the job is parked");
    assert_eq!(
        parked.manifest().await.manifest().manifest_no,
        parked_manifest_no.successor().expect("next manifest"),
        "the fold published around the parked job"
    );

    parked.store.release();
    parked.writer.drain().await.expect("the compaction settles");
    assert!(compactions(&parked.recorder, "completed") >= 1);
    for outcome in ["refused", "cancelled", "failed"] {
        assert_eq!(
            compactions(&parked.recorder, outcome),
            0,
            "the parked job must publish over the fold, not end `{outcome}`"
        );
    }
    let manifest = parked.manifest().await;
    assert!(
        delta_runs(&manifest) < DEFAULT_MIN_COMPACTION_RUNS.get(),
        "found {} delta runs",
        delta_runs(&manifest)
    );
    assert_eq!(
        parked
            .writer
            .namespace(&parked.namespace_id)
            .read_file("/during-compaction")
            .await
            .expect("read the file the fold published")
            .bytes,
        b"written mid-job"
    );
    parked.writer.shutdown().await.expect("shut down writer");
}

/// The session's compaction plans each unit from the current manifest and
/// takes the tail from the session's position. So while two of the session's
/// writes wait unfolded above the manifest, and the loop's own unit and the
/// next fold publish manifests under it, the loop reads none of the WAL
/// objects that the session wrote.
#[tokio::test]
async fn a_session_compaction_reads_no_wal_objects() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("compaction-reads").expect("namespace id");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    ));
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .session_fold_at_wal_objects(FOLD_EVERY_WRITE)
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace = session_one_fold_short(&writer, store.inner(), namespace_id.as_str()).await;

    // The session's compaction finds a unit due after this fold, and waits
    // for a permit while two more writes wait for their fold.
    let mut compaction_permits = Vec::new();
    for _ in 0..crate::DEFAULT_MAX_CONCURRENT_COMPACTIONS.get() {
        compaction_permits.push(writer.execution_budget().compaction_permit().await);
    }
    namespace
        .put_file("/file-due", b"body")
        .await
        .expect("put the file whose fold makes compaction due");
    namespace.wait_for_fold().await.expect("the fold settles");
    let mut fold_permits = Vec::new();
    for _ in 0..crate::DEFAULT_MAX_CONCURRENT_FOLDS.get() {
        fold_permits.push(writer.execution_budget().fold_permit().await);
    }
    for path in ["/unfolded-1", "/unfolded-2"] {
        namespace
            .put_file(path, b"body")
            .await
            .expect("put a file whose fold waits for a permit");
    }
    let budget = writer.execution_budget();
    bounded(Duration::from_secs(10), async {
        while budget.stats().compactions_waiting == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the session's compaction waits for a permit");
    let before = current_manifest(store.inner(), &namespace_id)
        .await
        .manifest()
        .manifest_no;
    store.reset();

    drop(compaction_permits);
    bounded(Duration::from_secs(10), async {
        loop {
            let stats = budget.stats();
            if stats.compactions_running + stats.compactions_waiting == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the compaction unit finishes while the folds wait");
    drop(fold_permits);
    bounded(Duration::from_secs(10), writer.drain())
        .await
        .expect("the fold and the compactions settle")
        .expect("drain");

    let after = current_manifest(store.inner(), &namespace_id).await;
    assert!(
        after.manifest().manifest_no.0 >= before.0 + 2,
        "the unit and the fold both published"
    );
    assert!(delta_runs(&after) < DEFAULT_MIN_COMPACTION_RUNS.get());
    assert_eq!(
        store.take_get_keys(),
        Vec::<String>::new(),
        "the compaction loop reads no WAL objects"
    );
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that the session's own compaction unit after a fold goes through
/// the install that a result built elsewhere takes. After the unit reads
/// its inputs and writes its outputs, it sends one HEAD for each output and
/// nothing else, then its manifest put and one read of the manifest
/// boundary.
#[tokio::test]
async fn a_session_unit_after_a_fold_heads_each_output_then_puts_its_manifest() {
    use loonfs_test_support::stores::RecordedOperation;

    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("unit-install-requests").expect("namespace id");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .session_fold_at_wal_objects(FOLD_EVERY_WRITE)
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace = session_one_fold_short(&writer, store.inner(), namespace_id.as_str()).await;

    // The unit waits for a permit while the test records the store's
    // requests, so the requests that follow are the unit's alone.
    let mut permits = Vec::new();
    for _ in 0..crate::DEFAULT_MAX_CONCURRENT_COMPACTIONS.get() {
        permits.push(writer.execution_budget().compaction_permit().await);
    }
    namespace
        .put_file("/file-due", b"body")
        .await
        .expect("put the file whose fold makes compaction due");
    namespace.wait_for_fold().await.expect("the fold settles");
    let before = current_manifest(store.inner(), &namespace_id).await;
    store.reset();
    drop(permits);
    bounded(Duration::from_secs(30), writer.drain())
        .await
        .expect("the unit settles")
        .expect("drain");
    // The session may run more units after the first, so the test reads the
    // first unit's requests, which end at its boundary read.
    let requests = store.take();
    let segments = loonfs_objectstore::keys::metadata_segment_prefix(&namespace_id);
    let first_head = requests
        .iter()
        .position(|operation| matches!(operation, RecordedOperation::Head { .. }))
        .expect("the install heads its outputs");
    let (build, install) = requests.split_at(first_head);
    assert!(
        build.iter().all(|operation| {
            operation.key().starts_with(&segments)
                && matches!(
                    operation,
                    RecordedOperation::Get { .. }
                        | RecordedOperation::GetWithMetadata { .. }
                        | RecordedOperation::Put { .. }
                )
        }),
        "the build reads its inputs and writes its outputs, and nothing else: {build:?}"
    );
    let mut outputs = build
        .iter()
        .filter(|operation| matches!(operation, RecordedOperation::Put { .. }))
        .map(|operation| operation.key().to_owned())
        .collect::<Vec<_>>();
    outputs.sort();
    assert!(!outputs.is_empty(), "the unit wrote output segments");
    let heads = install
        .iter()
        .take_while(|operation| matches!(operation, RecordedOperation::Head { .. }))
        .count();
    let (heads, publication) = install.split_at(heads);
    let mut headed = heads
        .iter()
        .map(|operation| operation.key().to_owned())
        .collect::<Vec<_>>();
    headed.sort();
    assert_eq!(headed, outputs, "one HEAD for each output");
    let publication = &publication[..publication.len().min(2)];
    let manifest_key = loonfs_objectstore::keys::metadata_manifest_object(
        &namespace_id,
        &before
            .manifest()
            .manifest_no
            .successor()
            .expect("next number"),
    );
    let boundary_key = loonfs_objectstore::keys::boundary(&namespace_id);
    assert_matches!(
        publication,
        [
            RecordedOperation::Put {
                key: put,
                mode: PutMode::CreateIfAbsent,
                ..
            },
            RecordedOperation::GetWithMetadata { key: read, .. },
        ] if *put == manifest_key && *read == boundary_key,
        "{install:?}"
    );
    writer.shutdown().await.expect("shut down writer");
}

/// Returns the observation count and the sum of the histogram of the
/// document bytes of each manifest that a session published.
fn manifest_document_bytes(recorder: &DefaultMetricsRecorder) -> (u64, f64) {
    let snapshot = recorder.snapshot();
    let entry = snapshot
        .by_name("loonfs.publisher.manifest_document_bytes")
        .next()
        .expect("the histogram is registered");
    match entry.value {
        crate::metrics::MetricValue::Histogram { count, sum, .. } => (count, sum),
        ref other => panic!("expected a histogram, found {other:?}"),
    }
}

/// Checks that a session of a runtime whose writer sessions don't build
/// folds and starts no compaction unit after a fold that makes one due, so
/// the only segments put are the fold's, and that a metadata call then
/// returns `caught_up` without a request while the due report still shows
/// the unit due.
#[tokio::test]
async fn a_session_that_doesnt_build_folds_and_leaves_its_compaction_unit_due() {
    use loonfs_objectstore::keys::metadata_segment_object_key;
    use loonfs_test_support::stores::RecordedOperation;

    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            writer_builds: false,
            ..crate::RuntimeConfig::default()
        })
        .session_fold_at_wal_objects(FOLD_EVERY_WRITE)
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace = session_one_fold_short(&writer, store.inner(), "built-elsewhere").await;
    let namespace_id = namespace.id().clone();
    let segment_keys = |manifest: &LoadedManifest| {
        manifest
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .map(metadata_segment_object_key)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = current_manifest(store.inner(), &namespace_id).await;
    let (manifests_before, bytes_before) = manifest_document_bytes(&recorder);

    store.reset();
    write_and_settle(&writer, &namespace, "/file-due").await;
    let after = current_manifest(store.inner(), &namespace_id).await;
    assert_eq!(
        after.manifest().manifest_no,
        before
            .manifest()
            .manifest_no
            .successor()
            .expect("next manifest"),
        "the fold published one manifest"
    );
    assert_eq!(
        after.payload().runs.len(),
        DEFAULT_MIN_COMPACTION_RUNS.get(),
        "no unit compacted the runs that the fold made due"
    );
    let added: Vec<_> = segment_keys(&after)
        .difference(&segment_keys(&before))
        .cloned()
        .collect();
    let mut segment_puts: Vec<_> = store
        .snapshot()
        .iter()
        .filter(|operation| {
            matches!(
                operation,
                RecordedOperation::Put { .. } | RecordedOperation::PutStreamed { .. }
            ) && KeyPredicate::metadata_segment().matches(operation.key())
        })
        .map(|operation| operation.key().to_owned())
        .collect();
    segment_puts.sort();
    assert_eq!(segment_puts, added, "only the fold's segments are put");
    assert_eq!(compactions(&recorder, "completed"), 0);
    let (manifests, bytes) = manifest_document_bytes(&recorder);
    assert_eq!(manifests, manifests_before + 1);
    assert_eq!(
        bytes - bytes_before,
        after.envelope().document_bytes() as f64,
        "the histogram records the document bytes of the fold's manifest"
    );

    store.reset();
    let response = namespace
        .maintain_metadata(&crate::MaintenanceCancellation::new())
        .await
        .expect("the metadata call");
    assert_eq!(
        (response.outcome, response.compaction_units),
        (crate::MetadataMaintenanceOutcome::CaughtUp, 0)
    );
    let requests = store.snapshot();
    assert!(requests.is_empty(), "{requests:#?}");
    assert!(
        writer
            .maintenance()
            .due(&namespace_id)
            .await
            .expect("the due report")
            .compaction_due,
        "the due report shows the unit that the session left"
    );
    writer.shutdown().await.expect("shut down writer");
}

/// A writer whose sessions don't build, over `store`.
async fn writer_that_doesnt_build(
    store: crate::SharedObjectStore,
) -> crate::LoonFs<crate::Writable> {
    crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            writer_builds: false,
            ..crate::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor())
}

/// Checks that, when the runtime's writer sessions don't build, each metadata
/// call folds the tail that reached its threshold and reports `caught_up`
/// with no unit, also the call whose fold makes a compaction unit due, and
/// that a tail waiting for the fold age reports `due` with its time.
#[tokio::test]
async fn a_metadata_call_that_doesnt_build_reports_its_fold_and_the_fold_age() {
    let temp_dir = tempdir().expect("tempdir");
    let store: crate::SharedObjectStore =
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let writer = writer_that_doesnt_build(store.clone()).await;
    let namespace_id = NamespaceId::parse("folded-here").expect("namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer.open_namespace(&namespace_id).await.expect("open");
    let every_object = crate::MaintainMetadataOptions {
        max_wal_tail_objects: NonZeroU64::MIN,
    };
    let cancellation = crate::MaintenanceCancellation::new();
    let mut unit_due = false;
    for write in 0..2 * DEFAULT_MIN_COMPACTION_RUNS.get() {
        namespace
            .put_file(&format!("/file-{write}"), b"body")
            .await
            .expect("put a file");
        let before = current_manifest(store.as_ref(), &namespace_id).await;
        let response = namespace
            .maintain_metadata_with_options(&cancellation, &every_object)
            .await
            .expect("the metadata call");
        assert_eq!(
            (response.outcome, response.compaction_units),
            (crate::MetadataMaintenanceOutcome::CaughtUp, 0),
            "write {write}"
        );
        let after = current_manifest(store.as_ref(), &namespace_id).await;
        assert!(after.manifest().manifest_no > before.manifest().manifest_no);
        unit_due = writer
            .maintenance()
            .due(&namespace_id)
            .await
            .expect("the due report")
            .compaction_due;
        if unit_due {
            break;
        }
    }
    assert!(unit_due, "a call's fold makes a compaction unit due");

    namespace
        .put_file("/young", b"body")
        .await
        .expect("put a file");
    let response = namespace
        .maintain_metadata(&cancellation)
        .await
        .expect("the metadata call");
    assert!(
        matches!(
            response.outcome,
            crate::MetadataMaintenanceOutcome::DueAt { .. }
        ),
        "the tail waits for the fold age: {response:?}"
    );
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that, when the runtime's writer sessions don't build, a metadata
/// call whose fold publishes after a close of the session started returns
/// the session's refusal, as a call that compacts does.
#[tokio::test]
async fn a_metadata_call_that_doesnt_build_returns_the_refusal_of_a_closing_session() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("closed-during-fold").expect("namespace id");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::Put,
    ));
    let writer = writer_that_doesnt_build(store.clone()).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer.open_namespace(&namespace_id).await.expect("open");
    namespace
        .put_file("/file", b"body")
        .await
        .expect("put a file");

    store.block_next();
    let caller = namespace.clone();
    let call = tokio::spawn(async move {
        caller
            .maintain_metadata_with_options(
                &crate::MaintenanceCancellation::new(),
                &crate::MaintainMetadataOptions {
                    max_wal_tail_objects: NonZeroU64::MIN,
                },
            )
            .await
    });
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the call's fold reaches its manifest put");
    let mut close = Box::pin(namespace.close());
    assert!(
        futures::poll!(close.as_mut()).is_pending(),
        "the close waits for the call"
    );
    store.release();
    let error = bounded(Duration::from_secs(10), call)
        .await
        .expect("the call returns")
        .expect("the call's task")
        .expect_err("the closing session refuses");
    assert_eq!(
        error.code(),
        crate::ErrorCode::WriterSessionClosed,
        "{error:?}"
    );
    bounded(Duration::from_secs(10), close)
        .await
        .expect("the close returns");
    writer.shutdown().await.expect("shut down writer");
}

#[tokio::test]
async fn closing_a_session_cancels_its_compaction_and_returns() {
    let parked = park_a_session_compaction().await;
    let parked_manifest_no = parked.manifest().await.manifest().manifest_no;

    let mut close = Box::pin(parked.namespace.clone().close());
    assert!(
        futures::poll!(close.as_mut()).is_pending(),
        "close waits for the parked compaction"
    );
    parked.store.release();
    let report = bounded(Duration::from_secs(10), close)
        .await
        .expect("close returns once the job reaches its next block");

    assert!(report.closed.is_some());
    assert_eq!(compactions(&parked.recorder, "cancelled"), 1);
    assert_eq!(compactions(&parked.recorder, "completed"), 0);
    assert_eq!(
        parked.manifest().await.manifest().manifest_no,
        parked_manifest_no,
        "a cancelled job publishes nothing"
    );
    parked.writer.shutdown().await.expect("shut down writer");
}

#[tokio::test]
async fn shutdown_drains_session_compactions() {
    let parked = park_a_session_compaction().await;
    let parked_manifest_no = parked.manifest().await.manifest().manifest_no;

    let mut shutdown = Box::pin(parked.writer.shutdown());
    assert!(
        futures::poll!(shutdown.as_mut()).is_pending(),
        "shutdown waits for the parked compaction"
    );
    parked.store.release();
    bounded(Duration::from_secs(10), shutdown)
        .await
        .expect("shutdown returns once the job reaches its next block")
        .expect("shut down writer");

    assert_eq!(compactions(&parked.recorder, "cancelled"), 1);
    assert_eq!(compactions(&parked.recorder, "completed"), 0);
    assert_eq!(
        parked.manifest().await.manifest().manifest_no,
        parked_manifest_no,
        "a cancelled job publishes nothing"
    );
}

/// Checks that a close and a shutdown while the unit's install waits for a
/// HEAD of an output end the unit as cancelled, without waiting for that
/// HEAD, so a slow store doesn't delay either one.
#[tokio::test]
async fn a_close_or_a_shutdown_during_a_units_output_checks_returns_while_the_head_is_held() {
    for ending in ["close", "shutdown"] {
        let parked = park_a_session_compaction_at(OperationSelector::Head).await;
        let parked_manifest_no = parked.manifest().await.manifest().manifest_no;

        let ended = async {
            match ending {
                "close" => {
                    assert!(parked.namespace.clone().close().await.closed.is_some());
                }
                _ => parked.writer.shutdown().await.expect("shut down writer"),
            }
        };
        bounded(Duration::from_secs(10), ended)
            .await
            .unwrap_or_else(|_| panic!("the {ending} returns while the output's HEAD is held"));

        assert_eq!(compactions(&parked.recorder, "cancelled"), 1, "{ending}");
        assert_eq!(compactions(&parked.recorder, "completed"), 0, "{ending}");
        parked.store.release();
        assert_eq!(
            parked.manifest().await.manifest().manifest_no,
            parked_manifest_no,
            "a unit cancelled during its output checks publishes nothing"
        );
        if ending == "close" {
            parked.writer.shutdown().await.expect("shut down writer");
        }
    }
}

/// Checks that a unit whose install waits for its turn in the publication
/// lane, behind a fold whose manifest put is held, returns `Cancelled` once
/// its caller cancels it, before the fold's put returns, and never takes the
/// turn.
#[tokio::test]
async fn a_cancelled_unit_waiting_for_the_lane_returns_without_its_turn() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("cancelled-in-lane").expect("namespace id");
    let store = Arc::new(BlockingStore::new(
        RecordingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("store"),
            KeyPredicate::metadata_segment(),
        ),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::Put,
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    // The session folds only when the test asks, so it starts no compaction
    // of its own.
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer.open_namespace(&namespace_id).await.expect("open");
    for write in 0.. {
        let runs = current_manifest(store.inner().inner(), &namespace_id)
            .await
            .payload()
            .runs
            .len();
        if runs >= DEFAULT_MIN_COMPACTION_RUNS.get() {
            break;
        }
        assert!(
            write < 2 * DEFAULT_MIN_COMPACTION_RUNS.get(),
            "each fold adds a run"
        );
        namespace
            .put_file(&format!("/file-{write}"), b"body")
            .await
            .expect("put a file");
        namespace.fold_wal().await.expect("fold the write");
    }
    let due = current_manifest(store.inner().inner(), &namespace_id).await;

    // A fold keeps the lane while its manifest put is held.
    namespace
        .put_file("/held-fold", b"body")
        .await
        .expect("put the file whose fold is held");
    store.block_next();
    let fold = tokio::spawn({
        let namespace = namespace.clone();
        async move { namespace.fold_wal().await }
    });
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the fold's manifest put is held");
    store.inner().reset();

    // The unit builds, checks each output, and waits for the lane.
    let cancellation = crate::MaintenanceCancellation::new();
    let maintained = namespace.maintain_metadata(&cancellation);
    tokio::pin!(maintained);
    bounded(Duration::from_secs(30), async {
        loop {
            assert!(futures::poll!(maintained.as_mut()).is_pending());
            let outputs = store.inner().count(OperationSelector::Put);
            if outputs > 0 && store.inner().count(OperationSelector::Head) == outputs {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the unit checks each output");
    assert!(futures::poll!(maintained.as_mut()).is_pending());
    cancellation.cancel();
    let response = bounded(Duration::from_secs(10), maintained)
        .await
        .expect("the unit returns while the fold keeps the lane")
        .expect("cancellation is not a failure");
    assert_eq!(response.outcome, crate::MetadataMaintenanceOutcome::Due);
    assert_eq!(compactions(&recorder, "cancelled"), 1);
    assert_eq!(
        current_manifest(store.inner().inner(), &namespace_id)
            .await
            .manifest(),
        due.manifest(),
        "the fold's put is still held"
    );

    store.release();
    bounded(Duration::from_secs(10), fold)
        .await
        .expect("the fold finishes")
        .expect("join the fold")
        .expect("fold");
    let after = current_manifest(store.inner().inner(), &namespace_id).await;
    assert_eq!(
        after.manifest().manifest_no,
        due.manifest().manifest_no.successor().expect("next number"),
        "only the fold published"
    );
    assert_eq!(compactions(&recorder, "completed"), 0);
    writer.shutdown().await.expect("shut down writer");
}

#[tokio::test]
async fn a_runtime_runs_no_more_compactions_at_once_than_its_compaction_limit() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(segment_write_watch(temp_dir.path()));
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .session_fold_at_wal_objects(FOLD_EVERY_WRITE)
        .execution_budget(one_compaction_at_a_time())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let mut sessions = Vec::new();
    for index in 0..4 {
        sessions.push(
            session_one_fold_short(&writer, store.inner(), &format!("compaction-bound-{index}"))
                .await,
        );
    }

    // Every session's next fold makes compaction due while the one permit is
    // held, so all of them are ready to compact when it is released.
    let permit = writer.execution_budget().compaction_permit().await;
    futures::future::try_join_all(
        sessions
            .iter()
            .map(|namespace| namespace.put_file("/file-due", b"body")),
    )
    .await
    .expect("every session writes at once");
    for namespace in &sessions {
        namespace.wait_for_fold().await.expect("the fold settles");
    }
    store.reset_peak();
    drop(permit);
    bounded(Duration::from_secs(60), writer.drain())
        .await
        .expect("every session's compaction finishes")
        .expect("drain");

    assert_eq!(
        store.peak_namespaces(),
        1,
        "one compaction at a time, across every session"
    );
    for namespace in &sessions {
        let manifest = current_manifest(store.inner(), namespace.id()).await;
        assert!(
            delta_runs(&manifest) < DEFAULT_MIN_COMPACTION_RUNS.get(),
            "`{}` still has {} delta runs",
            namespace.id(),
            delta_runs(&manifest)
        );
    }
    writer.shutdown().await.expect("shut down writer");
}

#[tokio::test]
async fn closing_a_session_does_not_wait_for_another_sessions_compaction() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::metadata_segment(),
        OperationSelector::Put,
    ));
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .session_fold_at_wal_objects(FOLD_EVERY_WRITE)
        .execution_budget(one_compaction_at_a_time())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let compacting = session_one_fold_short(&writer, store.inner(), "compacting").await;
    let closing = session_one_fold_short(&writer, store.inner(), "closing").await;

    // The other session's compaction takes the only permit and parks at its first
    // segment write.
    let permit = writer.execution_budget().compaction_permit().await;
    compacting
        .put_file("/file-due", b"body")
        .await
        .expect("put the file whose fold makes compaction due");
    compacting.wait_for_fold().await.expect("the fold settles");
    store.block_next();
    drop(permit);
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the other compaction parks holding the permit");
    let parked_manifest_no = current_manifest(store.inner(), compacting.id())
        .await
        .manifest()
        .manifest_no;

    // This session's compaction is due and waits for that permit.
    closing
        .put_file("/file-due", b"body")
        .await
        .expect("put the file whose fold makes compaction due");
    closing.wait_for_fold().await.expect("the fold settles");
    let report = bounded(Duration::from_secs(10), closing.clone().close())
        .await
        .expect("close does not wait for the other session's compaction");
    assert!(report.closed.is_some());
    assert_eq!(
        current_manifest(store.inner(), compacting.id())
            .await
            .manifest()
            .manifest_no,
        parked_manifest_no,
        "the other compaction was still parked when close returned"
    );

    store.release();
    writer.drain().await.expect("the other compaction finishes");
    assert!(
        delta_runs(&current_manifest(store.inner(), compacting.id()).await)
            < DEFAULT_MIN_COMPACTION_RUNS.get()
    );
    assert_eq!(
        writer.execution_budget().stats(),
        crate::ExecutionBudgetStats::default(),
        "the cancelled wait took no permit with it"
    );

    let reopened = writer
        .open_namespace(closing.id())
        .await
        .expect("reopen the closed namespace");
    write_and_settle(&writer, &reopened, "/after-close").await;
    assert!(
        delta_runs(&current_manifest(store.inner(), reopened.id()).await)
            < DEFAULT_MIN_COMPACTION_RUNS.get(),
        "a later fold on a reopened session compacts"
    );
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that the session's compaction loop stops after three refused
/// units in a row. Each unit's outputs are older than an install takes, as
/// the outputs of a build over a slow store would be, here because the
/// store reports every segment as written at time zero, and the next unit
/// plans the same window from the same position, so without the limit the
/// loop would run units without end.
#[tokio::test]
async fn the_compaction_loop_stops_after_three_refused_units() {
    let temp_dir = tempdir().expect("tempdir");
    let aged = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let store = Arc::new(loonfs_test_support::stores::MetadataMapStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::metadata_segment(),
        {
            let aged = Arc::clone(&aged);
            move |mut metadata| {
                if aged.load(AtomicOrdering::SeqCst) {
                    metadata.last_modified_at_ms = Some(0);
                }
                metadata
            }
        },
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .session_fold_at_wal_objects(FOLD_EVERY_WRITE)
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace = session_one_fold_short(&writer, store.inner(), "slow-compaction").await;

    // The unit waits for a permit until the store dates every segment at
    // time zero, so only the unit's HEADs of its outputs see that date.
    let mut permits = Vec::new();
    for _ in 0..crate::DEFAULT_MAX_CONCURRENT_COMPACTIONS.get() {
        permits.push(writer.execution_budget().compaction_permit().await);
    }
    namespace
        .put_file("/file-due", b"body")
        .await
        .expect("put the file whose fold makes compaction due");
    namespace.wait_for_fold().await.expect("the fold settles");
    let due = current_manifest(store.inner(), namespace.id()).await;
    aged.store(true, AtomicOrdering::SeqCst);
    drop(permits);
    bounded(Duration::from_secs(30), writer.drain())
        .await
        .expect("the compaction loop stops")
        .expect("drain");

    assert_eq!(compactions(&recorder, "refused"), 3);
    assert_eq!(compactions(&recorder, "completed"), 0);
    assert_eq!(
        current_manifest(store.inner(), namespace.id())
            .await
            .manifest(),
        due.manifest(),
        "a refused unit publishes nothing"
    );
    aged.store(false, AtomicOrdering::SeqCst);
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a session's compaction keeps running while its calls publish
/// units, so a backlog of more units than one call publishes drains with no
/// further fold or write. The writes are folded by the namespace's fold
/// call, which starts no compaction, so the backlog builds up until the
/// test starts the session's compaction once.
#[tokio::test]
async fn a_session_compaction_drains_a_backlog_longer_than_one_call() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = NamespaceId::parse("backlog").expect("namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    // One unit compacts at most eight runs of one family group, and each
    // folded write adds a run to several groups, so these folds leave more
    // units than one call publishes.
    for index in 0..4 * loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS.get() {
        namespace
            .put_file(&format!("/file-{index}"), b"body")
            .await
            .expect("put a file");
        namespace.fold_wal().await.expect("fold the write");
    }
    assert_eq!(compactions(&recorder, "completed"), 0);

    let publisher = namespace.session().publisher.clone();
    publisher.start_compaction();
    bounded(Duration::from_secs(60), publisher.wait_for_compaction())
        .await
        .expect("the session's compaction ends")
        .expect("the compaction task");

    assert!(
        compactions(&recorder, "completed")
            > loonfs_types::u64_from_usize(crate::publisher::MAX_COMPACTION_UNITS_PER_CALL),
        "the task publishes more units than one call"
    );
    let response = namespace
        .maintain_metadata(&crate::MaintenanceCancellation::new())
        .await
        .expect("the metadata call");
    assert_eq!(
        (response.outcome, response.compaction_units),
        (crate::MetadataMaintenanceOutcome::CaughtUp, 0),
        "the session's compaction left nothing due"
    );
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that once the runtime's admission closes, a session's compaction
/// ends with the call in progress and leaves the rest of the backlog due. The
/// first unit is parked at its first segment write when admission closes.
#[tokio::test]
async fn a_session_compaction_ends_with_its_call_once_admission_closes() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::metadata_segment(),
        OperationSelector::Put,
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = NamespaceId::parse("backlog").expect("namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    for index in 0..4 * loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS.get() {
        namespace
            .put_file(&format!("/file-{index}"), b"body")
            .await
            .expect("put a file");
        namespace.fold_wal().await.expect("fold the write");
    }

    let publisher = namespace.session().publisher.clone();
    store.block_next();
    publisher.start_compaction();
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the first unit writes its first segment");
    writer.close_admission();
    store.release();
    bounded(Duration::from_secs(10), publisher.wait_for_compaction())
        .await
        .expect("the session's compaction ends")
        .expect("the compaction task");

    assert!(
        compactions(&recorder, "completed") <= 1,
        "only the unit in progress may publish after admission closes"
    );
    let due = writer.maintenance().due(&namespace_id).await.expect("due");
    assert!(due.compaction_due, "the rest of the backlog is still due");
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a fold that publishes while the session's compaction checks
/// an older manifest makes the compaction check again. The runtime keeps no
/// manifest, so each check reads its manifest from the store. The fold that
/// makes a unit due is parked at its manifest put, and the compaction's
/// check is parked at its read of the manifest before that one. The fold
/// then publishes, the check finds nothing due on the older manifest, and
/// the drain that follows leaves nothing for a metadata call to compact.
#[tokio::test]
async fn a_fold_during_the_compactions_last_check_makes_it_check_again() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("fold-during-check").expect("namespace id");
    let reads = BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::Read,
    );
    let store = Arc::new(BlockingStore::new(
        reads,
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::Put,
    ));
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .session_fold_at_wal_objects(FOLD_EVERY_WRITE)
        .metadata_cache(
            crate::MetadataCache::builder()
                .max_manifest_bytes(0)
                .build(),
        )
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace =
        session_one_fold_short(&writer, store.inner().inner(), namespace_id.as_str()).await;

    store.block_next();
    namespace
        .put_file("/file-due", b"body")
        .await
        .expect("put the file whose fold makes compaction due");
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the fold reaches its manifest put");
    store.inner().block_next();
    namespace.session().publisher.start_compaction();
    bounded(Duration::from_secs(10), store.inner().wait_until_blocked())
        .await
        .expect("the compaction's check reads the manifest before the fold's");
    store.release();
    bounded(Duration::from_secs(10), namespace.wait_for_fold())
        .await
        .expect("the fold publishes while the check is parked")
        .expect("the fold task");
    store.inner().release();
    bounded(Duration::from_secs(30), writer.drain())
        .await
        .expect("the session's compaction ends")
        .expect("drain");

    let response = namespace
        .maintain_metadata(&crate::MaintenanceCancellation::new())
        .await
        .expect("the metadata call");
    assert_eq!(
        (response.outcome, response.compaction_units),
        (crate::MetadataMaintenanceOutcome::CaughtUp, 0),
        "the session's compaction left nothing due"
    );
    writer.shutdown().await.expect("shut down writer");
}
