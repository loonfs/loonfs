//! Building outside the writer, where a runtime other than the namespace's
//! writer builds a compaction unit through a read-only handle and the writer
//! installs the result. The build claims nothing and writes only segments,
//! and the install checks the result against the writer's newest manifest.

use loonfs::engine::InstallRefusal;
use loonfs::{
    Build, ErrorCode, ExecutionBudget, InstallOutcome, LoonFs, Namespace, ReadOnly, Writable,
};
use loonfs_objectstore::keys::{
    boundary, build_result, metadata_manifest_object, metadata_manifest_prefix,
    metadata_segment_object_key, metadata_segment_prefix,
};
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::{
    write_keys, KeyPredicate, MemoryStore, RecordedOperation, RecordingStore,
};
use loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS;
use loonfs_types::{ChecksumAlgorithm, NamespaceId};
use std::assert_matches;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

type Recorded = Arc<RecordingStore<Arc<MemoryStore>>>;

/// One store with a namespace whose folds left more delta runs than one
/// compaction unit merges, a writer over it, and a read-only builder over it,
/// each runtime with its own record of the requests it sends.
struct Fixture {
    store: Arc<MemoryStore>,
    namespace_id: NamespaceId,
    writer_store: Recorded,
    writer: LoonFs<Writable>,
    session: Namespace<Writable>,
    builder_store: Recorded,
    builder: Namespace<ReadOnly>,
}

async fn fixture(name: &str) -> Fixture {
    let store = Arc::new(MemoryStore::new(ChecksumAlgorithm::Crc64nvme));
    let namespace_id = namespace_id(name);
    let (writer_store, writer) = writer(&store, "builds-writer").await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let session = writer.open_namespace(&namespace_id).await.expect("open");
    // A fold per commit leaves a delta run per commit, and a fold that a
    // host calls starts no compaction of the session's.
    for index in 0..2 * DEFAULT_MAX_DELTA_RUNS.get() {
        session
            .put_file(&format!("/note-{index}"), b"data")
            .await
            .expect("publish");
        session.fold_wal().await.expect("fold");
    }
    let builder_store = Arc::new(RecordingStore::new(store.clone(), KeyPredicate::any()));
    let builder = LoonFs::builder_with_store(builder_store.clone(), loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("builder")
        .namespace(&namespace_id);
    Fixture {
        store,
        namespace_id,
        writer_store,
        writer,
        session,
        builder_store,
        builder,
    }
}

/// A writer runtime over `store`, with its own record of its requests.
async fn writer(store: &Arc<MemoryStore>, id: &str) -> (Recorded, LoonFs<Writable>) {
    let recorded = Arc::new(RecordingStore::new(store.clone(), KeyPredicate::any()));
    let runtime = LoonFs::builder_with_store(recorded.clone(), loonfs::Context::Service)
        .writer_id(writer_id(id))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    (recorded, runtime)
}

impl Fixture {
    /// Builds the compaction unit that the namespace has due.
    async fn build(&self) -> Build {
        self.builder
            .build_compaction_unit()
            .await
            .expect("build")
            .expect("a compaction unit is due")
    }

    /// Returns the number of the namespace's current manifest.
    async fn current_manifest_no(&self) -> loonfs::ManifestNo {
        loonfs_core::test_support::namespace_store(&self.store, &self.namespace_id)
            .load_current_manifest()
            .await
            .expect("the current manifest")
            .payload()
            .manifest_no
    }
}

/// Returns the manifests that `operations` put.
fn manifest_puts(operations: &[RecordedOperation], namespace_id: &NamespaceId) -> Vec<String> {
    let manifests = metadata_manifest_prefix(namespace_id);
    write_keys(operations, &KeyPredicate::any())
        .into_iter()
        .filter(|key| key.starts_with(&manifests))
        .collect()
}

/// Checks that a build through a read-only handle writes its output
/// segments and nothing else (no WAL object, no manifest, no delete), so it
/// claims nothing, and that the writer installs the result with one manifest
/// put and no claim, after which readers see the compacted manifest.
#[tokio::test]
async fn a_reader_builds_a_unit_that_the_writer_installs() {
    let fixture = fixture("reader-builds").await;
    fixture.builder_store.reset();
    let build = fixture.build().await;

    let requests = fixture.builder_store.take();
    let segments = metadata_segment_prefix(&fixture.namespace_id);
    let writes = write_keys(&requests, &KeyPredicate::any());
    assert!(!writes.is_empty(), "the build writes its outputs");
    assert!(
        writes.iter().all(|key| key.starts_with(&segments)),
        "the build writes segments alone: {writes:?}"
    );
    assert!(
        !requests
            .iter()
            .any(|operation| matches!(operation, RecordedOperation::Delete { .. })),
        "the build deletes nothing"
    );

    let Build::Compaction(compaction) = &build else {
        panic!("a compaction unit's build");
    };
    let mut outputs = compaction
        .output_segments()
        .iter()
        .map(metadata_segment_object_key)
        .collect::<Vec<_>>();
    outputs.sort();
    let before = fixture.current_manifest_no().await;
    fixture.writer_store.reset();
    let installed = fixture.session.install(build).await.expect("install");
    let InstallOutcome::Installed {
        manifest,
        compaction_due,
    } = installed
    else {
        panic!("the writer installs the build: {installed:?}");
    };
    let mut requests = fixture.writer_store.take();
    loonfs_test_support::stores::sort_head_runs(&mut requests);
    let manifest_key = metadata_manifest_object(
        &fixture.namespace_id,
        &before.successor().expect("next number"),
    );
    let lines = requests
        .iter()
        .map(|operation| match operation {
            RecordedOperation::Head { key } => format!("head {key}"),
            RecordedOperation::Put { key, .. } => format!("put {key}"),
            RecordedOperation::GetWithMetadata { key, .. } => format!("get {key}"),
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>();
    let expected = outputs
        .iter()
        .map(|key| format!("head {key}"))
        .chain([
            format!("put {manifest_key}"),
            format!("get {}", boundary(&fixture.namespace_id)),
        ])
        .collect::<Vec<_>>();
    assert_eq!(
        lines, expected,
        "one HEAD for each output, the manifest put and the boundary read, so the writer \
         kept its epoch and didn't claim"
    );
    assert_eq!(
        manifest_puts(&requests, &fixture.namespace_id),
        [manifest_key]
    );
    assert_eq!(
        fixture.current_manifest_no().await,
        manifest.manifest_no,
        "readers see the compacted manifest"
    );
    for index in 0..2 * DEFAULT_MAX_DELTA_RUNS.get() {
        let file = fixture
            .builder
            .strong()
            .read_file(&format!("/note-{index}"))
            .await
            .expect("read a file after the install");
        assert_eq!(file.bytes, b"data");
    }
    assert!(
        compaction_due,
        "the backlog has more runs than one unit merges"
    );
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks that a builder writes its result to the namespace's store with
/// one put of a build result object and nothing else, so it claims nothing,
/// that the writer's runtime reads the same build under the result's ID
/// with one GET and installs it, and that an ID that no builder wrote
/// returns `build_not_found`.
#[tokio::test]
async fn a_builder_writes_its_result_and_the_writers_runtime_reads_and_installs_it() {
    let fixture = fixture("stored-result").await;
    let build = fixture.build().await;
    fixture.builder_store.reset();
    let build_id = fixture
        .builder
        .put_build(&build)
        .await
        .expect("write the result");
    let key = build_result(&fixture.namespace_id, &build_id);
    assert_matches!(
        fixture.builder_store.take().as_slice(),
        [RecordedOperation::Put { key: put, .. }] if *put == key
    );

    let reader = fixture.writer.read_only().namespace(&fixture.namespace_id);
    fixture.writer_store.reset();
    let (read, _permit) = reader.get_build(&build_id).await.expect("read the result");
    assert_eq!(read, build);
    assert_matches!(
        fixture.writer_store.take().as_slice(),
        [RecordedOperation::Get { key: got, .. }] if *got == key
    );
    let missing = reader
        .get_build(&loonfs::BuildId::generate())
        .await
        .expect_err("no result under a fresh ID");
    assert_eq!(missing.code(), ErrorCode::BuildNotFound);

    let installed = fixture.session.install(read).await.expect("install");
    assert_matches!(installed, InstallOutcome::Installed { .. });
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks that a read of a build result returns with a compaction permit
/// that its caller keeps, so on a runtime with one compaction permit a
/// second read sends no GET until the first's caller drops the permit.
#[tokio::test]
async fn a_read_of_a_result_keeps_a_compaction_permit_until_its_caller_drops_it() {
    let fixture = fixture("result-permit").await;
    let build = fixture.build().await;
    let build_id = fixture
        .builder
        .put_build(&build)
        .await
        .expect("write the result");
    let budget = ExecutionBudget::builder()
        .max_concurrent_compactions(NonZeroUsize::MIN)
        .build();
    let host_store = Arc::new(RecordingStore::new(
        fixture.store.clone(),
        KeyPredicate::any(),
    ));
    let host = LoonFs::builder_with_store(host_store.clone(), loonfs::Context::Service)
        .read_only()
        .execution_budget(budget.clone())
        .build()
        .await
        .expect("host")
        .namespace(&fixture.namespace_id);

    let (first, permit) = host.get_build(&build_id).await.expect("the first read");
    host_store.reset();
    let second = tokio::spawn({
        let (host, build_id) = (host.clone(), build_id.clone());
        async move { host.get_build(&build_id).await }
    });
    loonfs_test_support::clock::bounded(Duration::from_secs(30), async {
        while budget.stats().compactions_waiting == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the second read waits for a permit");
    assert_eq!(budget.stats().compactions_running, 1);
    assert!(host_store.take().is_empty(), "a waiting read sends no GET");

    drop(permit);
    let (again, _permit) = second.await.expect("join").expect("the second read");
    assert_eq!(again, first);
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks that two builds of the same unit, installed at once, install once
/// and are refused once because their inputs are gone, as the lane orders
/// them, and that a retry of the install that published is refused the same
/// way.
#[tokio::test]
async fn two_builds_of_one_unit_install_once() {
    let fixture = fixture("two-builds").await;
    let first = fixture.build().await;
    let second = fixture.build().await;
    assert_ne!(first, second, "each build writes outputs with fresh IDs");

    let (a, b) = tokio::join!(
        fixture.session.install(first.clone()),
        fixture.session.install(second.clone())
    );
    let outcomes = [a.expect("install"), b.expect("install")];
    let installed = outcomes
        .iter()
        .filter(|report| matches!(report, InstallOutcome::Installed { .. }))
        .count();
    let refused = outcomes
        .iter()
        .filter(|report| matches!(report, InstallOutcome::Refused(InstallRefusal::InputsGone)))
        .count();
    assert_eq!((installed, refused), (1, 1));

    let winner = if matches!(outcomes[0], InstallOutcome::Installed { .. }) {
        first
    } else {
        second
    };
    let retried = fixture.session.install(winner).await.expect("retry");
    assert!(matches!(
        retried,
        InstallOutcome::Refused(InstallRefusal::InputsGone)
    ));
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks that a result built from a manifest that a fold of the writer has
/// since replaced installs, because the fold leaves the result's inputs
/// listed.
#[tokio::test]
async fn a_build_from_a_manifest_that_a_fold_replaced_installs() {
    let fixture = fixture("fold-between").await;
    let build = fixture.build().await;
    fixture
        .session
        .put_file("/after.txt", b"after")
        .await
        .expect("commit");
    fixture.session.fold_wal().await.expect("fold");

    let installed = fixture.session.install(build).await.expect("install");
    let InstallOutcome::Installed { manifest, .. } = installed else {
        panic!("the fold kept the inputs: {installed:?}");
    };
    assert_eq!(
        manifest.head_seq,
        fixture.session.last_published_seq().expect("a commit"),
        "the install publishes over the fold's manifest"
    );
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks that a claim by a third runtime between the build and the install
/// leaves the result installable by the new writer, because the result
/// refers to no writer, and that the displaced writer's install of it
/// returns `writer_fenced`.
#[tokio::test]
async fn a_claim_between_the_build_and_the_install_installs_under_the_new_writer() {
    let fixture = fixture("claim-between").await;
    let build = fixture.build().await;
    let (_, third) = writer(&fixture.store, "builds-third").await;
    let claimed = third
        .open_namespace(&fixture.namespace_id)
        .await
        .expect("open");
    claimed
        .put_file("/third.txt", b"third")
        .await
        .expect("the third runtime claims the namespace");

    let fenced = fixture
        .session
        .install(build.clone())
        .await
        .expect_err("the displaced writer's install");
    assert_eq!(fenced.code(), ErrorCode::WriterFenced, "{fenced:?}");
    let installed = claimed.install(build).await.expect("install");
    assert!(matches!(installed, InstallOutcome::Installed { .. }));
    third.shutdown().await.expect("shutdown");
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks that a result planned from a manifest ahead of a writer's
/// position, which another writer's claim and fold published, returns
/// `writer_fenced` from the displaced writer's session, which finds the
/// claim with the check that a strong read makes and puts no manifest,
/// instead of a refusal that the caller would retry against the same
/// session.
#[tokio::test]
async fn a_result_planned_ahead_of_a_fenced_session_returns_writer_fenced() {
    let fixture = fixture("planned-ahead").await;
    let (_, third) = writer(&fixture.store, "builds-ahead").await;
    let claimed = third
        .open_namespace(&fixture.namespace_id)
        .await
        .expect("open");
    claimed
        .put_file("/ahead.txt", b"ahead")
        .await
        .expect("the third runtime claims the namespace");
    claimed.fold_wal().await.expect("fold ahead of the writer");
    let build = fixture.build().await;
    assert!(
        build.planned_from().head_seq > fixture.session.last_published_seq().expect("a commit"),
        "the build planned from a manifest ahead of the writer's position"
    );

    fixture.writer_store.reset();
    let fenced = fixture
        .session
        .install(build)
        .await
        .expect_err("the displaced writer's install");
    assert_eq!(fenced.code(), ErrorCode::WriterFenced, "{fenced:?}");
    assert_eq!(
        manifest_puts(&fixture.writer_store.take(), &fixture.namespace_id),
        Vec::<String>::new(),
        "the fenced session puts no manifest"
    );
    third.shutdown().await.expect("shutdown");
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks that a build of a deleted namespace returns `namespace_deleted`,
/// and a build of a namespace that doesn't exist `namespace_not_found`, and
/// that neither writes anything.
#[tokio::test]
async fn a_build_of_a_deleted_or_missing_namespace_returns_its_error_and_writes_nothing() {
    let fixture = fixture("deleted-build").await;
    fixture.session.delete().await.expect("delete");
    let reader =
        LoonFs::builder_with_store(fixture.builder_store.clone(), loonfs::Context::Service)
            .read_only()
            .build()
            .await
            .expect("builder");
    for (namespace, code) in [
        (fixture.namespace_id.clone(), ErrorCode::NamespaceDeleted),
        (namespace_id("never-created"), ErrorCode::NamespaceNotFound),
    ] {
        fixture.builder_store.reset();
        let error = reader
            .namespace(&namespace)
            .build_compaction_unit()
            .await
            .expect_err("no build");
        assert_eq!(error.code(), code, "{error:?}");
        assert_eq!(
            write_keys(&fixture.builder_store.take(), &KeyPredicate::any()),
            Vec::<String>::new()
        );
    }
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks that an install through a closed session returns
/// `writer_session_closed` and sends no request.
#[tokio::test]
async fn an_install_on_a_closed_session_returns_its_refusal_and_sends_nothing() {
    let fixture = fixture("closed-install").await;
    let build = fixture.build().await;
    let handle = fixture.session.clone();
    fixture.session.clone().close().await;
    fixture.writer_store.reset();
    let error = handle.install(build).await.expect_err("a closed session");
    assert_eq!(error.code(), ErrorCode::WriterSessionClosed, "{error:?}");
    assert_eq!(fixture.writer_store.take(), Vec::<RecordedOperation>::new());
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Returns the observation count and the sum of the histogram of the
/// document bytes of each manifest that a writer session published.
fn manifest_document_bytes(recorder: &loonfs::metrics::DefaultMetricsRecorder) -> (u64, f64) {
    let snapshot = recorder.snapshot();
    let entry = snapshot
        .by_name("loonfs.publisher.manifest_document_bytes")
        .next()
        .expect("the histogram is registered");
    match entry.value {
        loonfs::metrics::MetricValue::Histogram { count, sum, .. } => (count, sum),
        ref other => panic!("expected a histogram, found {other:?}"),
    }
}

/// Checks that a writer whose sessions don't build installs a compaction
/// unit that a read-only runtime built, records the installed manifest's
/// document bytes, reports whether another unit is due as the due report
/// does, and builds nothing in a metadata call of its own.
#[tokio::test]
async fn a_writer_that_doesnt_build_installs_a_builders_result() {
    let store = Arc::new(MemoryStore::new(ChecksumAlgorithm::Crc64nvme));
    let namespace_id = namespace_id("built-elsewhere");
    let recorder = Arc::new(loonfs::metrics::DefaultMetricsRecorder::new());
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(writer_id("installs-only"))
        .metrics_recorder(recorder.clone())
        .config(loonfs::RuntimeConfig {
            writer_builds: false,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let session = writer.open_namespace(&namespace_id).await.expect("open");
    for index in 0..2 * DEFAULT_MAX_DELTA_RUNS.get() {
        session
            .put_file(&format!("/note-{index}"), b"data")
            .await
            .expect("publish");
        session.fold_wal().await.expect("fold");
    }
    let response = session
        .maintain_metadata(&loonfs::MaintenanceCancellation::new())
        .await
        .expect("the metadata call");
    assert_eq!(
        (response.outcome, response.compaction_units),
        (loonfs::MetadataMaintenanceOutcome::CaughtUp, 0),
        "the writer builds nothing"
    );
    let builder = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("builder")
        .namespace(&namespace_id);
    let build = builder
        .build_compaction_unit()
        .await
        .expect("build")
        .expect("a compaction unit is due");

    let (manifests_before, bytes_before) = manifest_document_bytes(&recorder);
    let outcome = session.install(build).await.expect("install");
    let InstallOutcome::Installed { compaction_due, .. } = outcome else {
        panic!("the install publishes, found {outcome:?}");
    };
    let installed = loonfs_core::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("the installed manifest");
    let (manifests, bytes) = manifest_document_bytes(&recorder);
    assert_eq!(manifests, manifests_before + 1);
    assert_eq!(
        bytes - bytes_before,
        installed.envelope().document_bytes() as f64,
        "the histogram records the document bytes of the installed manifest"
    );
    let due = writer
        .maintenance()
        .due(&namespace_id)
        .await
        .expect("the due report");
    assert_eq!(compaction_due, due.compaction_due);
    writer.shutdown().await.expect("shutdown");
}
