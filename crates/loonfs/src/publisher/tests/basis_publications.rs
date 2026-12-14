//! Manifest publications that build on a live session's writer position,
//! which put the position's successor without a request first and read
//! neither the manifest boundary nor a WAL object before the put. A
//! retention advance checks the position first, and its fold then puts the
//! successor of the checked position. The session's manifest publications
//! take their turns in its publication lane, each at its own manifest
//! number, while its commits continue.

use super::*;
use loonfs_objectstore::layout::manifest_no_of;
use loonfs_test_support::stores::RecordedOperation;
use loonfs_types::{ExtensionName, ManifestNo};
use std::num::NonZeroU64;

type Recording = Arc<RecordingStore<LocalFsStore>>;

struct Fixture {
    _directory: tempfile::TempDir,
    store: Recording,
    /// Blocks a create-if-absent put of a manifest of the namespace once the
    /// test arms it.
    manifest_gate: Arc<BlockingStore<Recording>>,
    /// Blocks a create-if-absent put of a snapshot record of the namespace
    /// once the test arms it.
    snapshot_gate: Arc<BlockingStore<Arc<BlockingStore<Recording>>>>,
    writer: crate::LoonFs<crate::Writable>,
    namespace_id: NamespaceId,
    namespace: crate::Namespace<crate::Writable>,
}

impl Fixture {
    /// Creates a writer built by `configure`, with its namespace created and
    /// opened, and the session's first commit published.
    async fn new(
        configure: impl FnOnce(
            crate::LoonFsBuilder<crate::Writable>,
        ) -> crate::LoonFsBuilder<crate::Writable>,
    ) -> Self {
        let directory = tempdir().expect("tempdir");
        let namespace_id = NamespaceId::parse("basis").expect("namespace id");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        ));
        let manifest_gate = Arc::new(BlockingStore::new(
            Arc::clone(&store),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
        ));
        let snapshot_gate = Arc::new(BlockingStore::new(
            Arc::clone(&manifest_gate),
            KeyPredicate::prefix(loonfs_objectstore::keys::snapshot_prefix(&namespace_id)),
            OperationSelector::PutCreateIfAbsent,
        ));
        let builder = crate::LoonFs::builder_with_store(
            snapshot_gate.clone() as SharedStore,
            crate::Context::Service,
        )
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..crate::RuntimeConfig::default()
        })
        .monotonic_timer(Arc::new(ManualClock::new(0)));
        let writer = configure(builder)
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "first", "first",
            )))
            .await
            .expect("the session's first commit");
        writer.drain().await.expect("drain");
        Self {
            _directory: directory,
            store,
            manifest_gate,
            snapshot_gate,
            writer,
            namespace_id,
            namespace,
        }
    }

    /// Returns the numbers of the manifest puts in the request log, in the
    /// order of the log, and clears the log.
    fn manifest_puts(&self) -> Vec<ManifestNo> {
        let manifests = metadata_manifest_prefix(&self.namespace_id);
        self.store
            .take()
            .iter()
            .filter(|operation| {
                matches!(operation, RecordedOperation::Put { .. })
                    && operation.key().starts_with(&manifests)
            })
            .map(|operation| manifest_no_of(operation.key()).expect("a manifest key"))
            .collect()
    }

    /// Returns the snapshot record puts in the request log.
    fn snapshot_record_puts(&self) -> usize {
        let snapshots = loonfs_objectstore::keys::snapshot_prefix(&self.namespace_id);
        self.store
            .snapshot()
            .iter()
            .filter(|operation| {
                matches!(operation, RecordedOperation::Put { .. })
                    && operation.key().starts_with(&snapshots)
            })
            .count()
    }

    /// Clears the request log.
    fn reset_requests(&self) {
        self.store.reset();
    }

    fn manifest(&self, manifest_no: ManifestNo) -> String {
        loonfs_objectstore::keys::metadata_manifest_object(&self.namespace_id, &manifest_no)
    }

    /// Returns the logged manifest requests, and checks that the log has no
    /// read of a WAL object and no request for the manifest boundary before
    /// the first manifest put.
    fn manifest_requests(&self) -> Vec<(&'static str, String)> {
        let operations = self.store.take();
        let wal = wal_prefix(&self.namespace_id);
        let boundary = loonfs_objectstore::keys::boundary(&self.namespace_id);
        let manifests = metadata_manifest_prefix(&self.namespace_id);
        let first_put = operations
            .iter()
            .position(|operation| {
                matches!(operation, RecordedOperation::Put { .. })
                    && operation.key().starts_with(&manifests)
            })
            .unwrap_or(operations.len());
        assert!(
            !operations[..first_put]
                .iter()
                .any(|operation| operation.key() == boundary),
            "{operations:?}"
        );
        assert!(
            !operations
                .iter()
                .any(|operation| operation.key().starts_with(&wal)
                    && !matches!(operation, RecordedOperation::Put { .. })),
            "{operations:?}"
        );
        operations
            .iter()
            .filter(|operation| operation.key().starts_with(&manifests))
            .map(|operation| {
                let kind = match operation {
                    RecordedOperation::Head { .. } => "head",
                    RecordedOperation::Put { .. } => "put",
                    _ => "get",
                };
                (kind, operation.key().to_owned())
            })
            .collect()
    }

    async fn current_manifest_no(&self) -> ManifestNo {
        current_manifest_no(self.store.as_ref(), &self.namespace_id).await
    }

    async fn shut_down(self) {
        self.writer.shutdown().await.expect("shut down writer");
    }
}

/// Checks that an explicit fold in a runtime with the namespace's live
/// session folds the session's position, and puts the position's successor
/// without a request first.
#[tokio::test]
async fn an_explicit_fold_from_a_live_session_puts_on_its_basis_with_no_request_first() {
    let fixture = Fixture::new(|builder| builder).await;
    fixture.writer.drain().await.expect("drain");
    let next = fixture
        .current_manifest_no()
        .await
        .successor()
        .expect("next manifest number");
    fixture.reset_requests();
    let folded = bounded(
        Duration::from_secs(10),
        fixture
            .writer
            .open_namespace(&fixture.namespace_id)
            .await
            .expect("open namespace")
            .fold_wal(),
    )
    .await
    .expect("the fold returns")
    .expect("fold");
    assert_eq!(folded.outcome, FoldWalOutcome::Published);
    assert_eq!(folded.manifest_no, next);
    assert_eq!(
        fixture.manifest_requests(),
        vec![("put", fixture.manifest(next))]
    );
    fixture.shut_down().await;
}

/// Checks that a retention advance in a runtime with the namespace's live
/// session checks the session's position as a strong read does, and then
/// publishes its floor on the session's position. The check is a HEAD of the
/// manifest after the position's manifest and a read of the manifest
/// boundary. The tail is folded, so the advance's ordinary fold sends
/// nothing, and the advance's manifest is the advance's one
/// put.
#[tokio::test]
async fn a_retention_advance_from_a_live_session_checks_the_position_and_folds_on_its_basis() {
    let clock = Arc::new(ManualClock::at_system_time());
    let fixture = Fixture::new({
        let clock = Arc::clone(&clock);
        move |builder| builder.wall_clock(clock)
    })
    .await;
    let maintenance = fixture.writer.clone();
    maintenance
        .open_namespace(&fixture.namespace_id)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the first commit");
    fixture.writer.drain().await.expect("drain");
    // Every commit is a grace window old, so the advance can pass them.
    clock.advance_ms(crate::GC_GRACE_WINDOW_MS);
    let next = fixture
        .current_manifest_no()
        .await
        .successor()
        .expect("next manifest number");
    fixture.reset_requests();
    let advanced = bounded(
        Duration::from_secs(10),
        maintenance
            .open_namespace(&fixture.namespace_id)
            .await
            .expect("open namespace")
            .advance_retention_floor(),
    )
    .await
    .expect("the advance returns")
    .expect("advance the floor");
    assert!(advanced.retention_floor_seq > CommitSeq(0));
    let manifest = format!("basis MetadataManifest {:020}", next.0);
    let expected = [
        // The check of the position.
        vec![format!("head {manifest}"), "get basis Boundary".to_owned()],
        // The check that the planned manifest's segments exist.
        vec!["head basis MetadataSegment".to_owned(); 5],
        // The advance's manifest.
        vec![format!("put {manifest}"), "get basis Boundary".to_owned()],
    ]
    .concat();
    assert_eq!(
        loonfs_test_support::stores::request_lines(&fixture.store.take()),
        expected
    );
    fixture.shut_down().await;
}

/// Checks that the session's fold at the write stop puts the position's
/// successor without a request first, and that the commit waiting for the
/// fold then commits.
#[tokio::test]
async fn a_fold_at_the_write_stop_puts_on_its_basis_with_no_request_first() {
    let fixture = Fixture::new(|builder| builder).await;
    let publisher = fixture.namespace.session().publisher.clone();
    let tail_objects = || async {
        publisher
            .lock_engine()
            .await
            .wal_tail_objects()
            .unwrap_or(0)
    };
    // No fold starts while the test has every fold permit, so the session
    // commits until its tail reaches the write stop.
    let permits = hold_every_fold_permit(&fixture.writer).await;
    for fill in 0.. {
        if tail_objects().await >= MAX_UNFOLDED_WAL_OBJECTS {
            break;
        }
        let name = format!("fill-{fill}");
        fixture
            .namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(&name, &name)))
            .await
            .expect("fill the tail to the write stop");
    }
    let namespace = fixture.namespace.clone();
    let commit = tokio::spawn(async move {
        namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "at-the-stop",
                "at-the-stop",
            )))
            .await
    });
    bounded(Duration::from_secs(10), async {
        while queued_candidates(&publisher_state(&publisher)) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the commit waits at the write stop");
    let next = fixture
        .current_manifest_no()
        .await
        .successor()
        .expect("next manifest number");
    fixture.reset_requests();
    drop(permits);
    bounded(Duration::from_secs(10), commit)
        .await
        .expect("the commit settles")
        .expect("join the commit")
        .expect("the commit is committed after the fold");
    let requests = fixture.manifest_requests();
    assert_eq!(
        requests[..1],
        [("put", fixture.manifest(next))],
        "{requests:?}"
    );
    fixture.shut_down().await;
}

/// Takes every compaction permit, and then writes files until a write's fold
/// makes the session's compaction wait for a permit, and returns the permits.
async fn write_until_compaction_waits<'a>(
    fixture: &'a Fixture,
    files: &mut usize,
) -> Vec<BudgetPermit<'a>> {
    let budget = fixture.writer.execution_budget();
    let publisher = fixture.namespace.session().publisher.clone();
    let mut permits = Vec::new();
    for _ in 0..crate::DEFAULT_MAX_CONCURRENT_COMPACTIONS.get() {
        permits.push(budget.compaction_permit().await);
    }
    for _ in 0..32 {
        *files += 1;
        fixture
            .namespace
            .put_file(&format!("/file-{files}"), b"body")
            .await
            .expect("put a file");
        fixture
            .namespace
            .wait_for_fold()
            .await
            .expect("the write's fold settles");
        // The fold starts the session's compaction before its task exits,
        // and the compaction either finds nothing due and exits, or waits
        // for a permit.
        let waits = bounded(Duration::from_secs(10), async {
            tokio::select! {
                finished = publisher.wait_for_compaction() => {
                    finished.expect("the compaction finds nothing due");
                    false
                }
                () = async {
                    while budget.stats().compactions_waiting == 0 {
                        tokio::task::yield_now().await;
                    }
                } => true,
            }
        })
        .await
        .expect("the session's compaction settles or waits");
        if waits {
            return permits;
        }
    }
    panic!("each write's fold adds a run, so compaction should become due");
}

/// Checks that a session's compaction unit plans from the session's
/// position, and puts the position's successor without a request first.
#[tokio::test]
async fn a_session_compaction_unit_puts_on_its_basis_with_no_request_first() {
    // The fold threshold is one WAL object, so each write is folded.
    let fixture = Fixture::new(|builder| {
        builder
            .session_fold_at_wal_objects(NonZeroU64::MIN)
            .config(crate::RuntimeConfig {
                min_publish_interval_ms: 0,
                ..crate::RuntimeConfig::default()
            })
    })
    .await;
    let mut files = 0;
    let permits = write_until_compaction_waits(&fixture, &mut files).await;
    let next = fixture
        .current_manifest_no()
        .await
        .successor()
        .expect("next manifest number");
    fixture.reset_requests();
    drop(permits);
    bounded(Duration::from_secs(10), fixture.writer.drain())
        .await
        .expect("the compaction settles")
        .expect("drain");
    let requests = fixture.manifest_requests();
    assert_eq!(
        requests[..1],
        [("put", fixture.manifest(next))],
        "{requests:?}"
    );
    fixture.shut_down().await;
}

/// Checks what a publication returns when its position is behind on both of
/// its runs: `writer_fenced` when another writer claimed the namespace after
/// the session loaded its position again, which the server sends once more
/// in a new session, and `head_moved` when the session is still the writer,
/// so both manifests that it lost to were its own, such as puts whose
/// outcome was unknown.
#[tokio::test]
async fn a_publication_behind_on_both_runs_returns_what_the_writers_load_finds() {
    for claimed in [true, false] {
        let fixture = Fixture::new(|builder| builder).await;
        let publisher = fixture.namespace.session().publisher.clone();
        let rival = crate::LoonFs::builder_with_store(
            fixture.store.clone() as SharedStore,
            crate::Context::Service,
        )
        .writer_id(loonfs_test_support::ids::writer_id("rival"))
        .build()
        .await
        .expect("the rival's runtime")
        .with_actor(loonfs_test_support::test_actor());
        let runs = std::sync::atomic::AtomicUsize::new(0);
        let (rival_ref, runs_ref, namespace_id) = (&rival, &runs, &fixture.namespace_id);
        let published: crate::Result<()> = publisher
            .run_from_position(move |_position| {
                let run = runs_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    if claimed && run == 1 {
                        rival_ref
                            .open_namespace(namespace_id)
                            .await
                            .expect("open on the rival")
                            .create_directory("/rival")
                            .await
                            .expect("the rival claims with a commit");
                    }
                    Err(CoreError::HeadMoved("behind".to_owned()))
                }
            })
            .await;
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 2);
        let error = published.expect_err("both runs are behind");
        let expected = if claimed {
            crate::ErrorCode::WriterFenced
        } else {
            crate::ErrorCode::StoreContention
        };
        assert_eq!(error.code(), expected, "claimed={claimed}: {error:?}");
        assert_matches!(
            (claimed, &error),
            (true, Error::Core(CoreError::WriterFenced(_)))
                | (false, Error::Core(CoreError::HeadMoved(_)))
        );
        rival.shutdown().await.expect("shutdown the rival");
        fixture.writer.shutdown().await.expect("shutdown");
    }
}

/// Returns a retention window that differs from every earlier one in a test,
/// so each change publishes a manifest.
fn retention_window(extra_ms: u64) -> crate::RetentionWindow {
    crate::RetentionWindow::new(2 * crate::GC_GRACE_WINDOW_MS + extra_ms)
        .expect("a window longer than the grace window")
}

/// Returns the manifest numbers from `first` on, `count` of them.
fn numbers_from(first: ManifestNo, count: usize) -> Vec<ManifestNo> {
    std::iter::successors(Some(first), |manifest_no| manifest_no.successor().ok())
        .take(count)
        .collect()
}

/// Checks that a fold and a compaction unit of one session never put one
/// manifest number (the problem measured in `small-publication-rate-20261126`):
/// both are items of the session's publication lane, so the fold that a
/// commit starts while the unit's put is in flight waits for the unit, and
/// then puts the next number. The commit is acknowledged meanwhile.
#[tokio::test]
async fn a_fold_and_a_compaction_never_put_one_manifest_number() {
    // The fold threshold is one WAL object, so each write is folded.
    let fixture =
        Fixture::new(|builder| builder.session_fold_at_wal_objects(NonZeroU64::MIN)).await;
    let mut files = 0;
    let permits = write_until_compaction_waits(&fixture, &mut files).await;
    let next = fixture
        .current_manifest_no()
        .await
        .successor()
        .expect("next manifest number");
    fixture.reset_requests();
    fixture.manifest_gate.block_next();
    drop(permits);
    bounded(
        Duration::from_secs(10),
        fixture.manifest_gate.wait_until_blocked(),
    )
    .await
    .expect("the compaction unit reaches its manifest put");
    bounded(
        Duration::from_secs(10),
        fixture.namespace.put_file("/during", b"body"),
    )
    .await
    .expect("the commit is acknowledged while the unit's put is in flight")
    .expect("put the file whose commit starts a fold");
    assert_matches!(
        bounded(
            Duration::from_millis(200),
            fixture.namespace.wait_for_fold()
        )
        .await,
        Err(_),
        "the fold waits for the compaction unit's put"
    );
    fixture.manifest_gate.release();
    bounded(Duration::from_secs(10), fixture.writer.drain())
        .await
        .expect("the fold and the unit settle")
        .expect("drain");
    let puts = fixture.manifest_puts();
    assert!(puts.len() >= 2, "the unit and the fold publish: {puts:?}");
    assert_eq!(
        puts,
        numbers_from(next, puts.len()),
        "one manifest put per number"
    );
    fixture.shut_down().await;
}

/// Checks that the writer's snapshot isn't refused by the session's own
/// window change: the snapshot writes and verifies its record as a
/// publication of the session's lane, so a window change that starts while
/// the record's put is in flight waits for the verification, and the
/// snapshot writes one record.
#[tokio::test]
async fn the_writers_snapshot_is_not_refused_by_its_own_window_change() {
    let fixture = Fixture::new(|builder| builder).await;
    fixture.namespace.fold_wal().await.expect("fold the tail");
    fixture.writer.drain().await.expect("drain");
    fixture.reset_requests();
    fixture.snapshot_gate.block_next();
    let snapshotting = fixture.namespace.clone();
    let snapshot = tokio::spawn(async move { snapshotting.create_snapshot().await });
    bounded(
        Duration::from_secs(10),
        fixture.snapshot_gate.wait_until_blocked(),
    )
    .await
    .expect("the snapshot reaches its record put");
    {
        let mut change = std::pin::pin!(fixture
            .namespace
            .set_retention_window(Some(retention_window(0))));
        assert_matches!(
            bounded(Duration::from_millis(200), change.as_mut()).await,
            Err(_),
            "the window change waits for the snapshot's verification"
        );
        fixture.snapshot_gate.release();
        change.await.expect("change the window");
    }
    bounded(Duration::from_secs(10), snapshot)
        .await
        .expect("the snapshot settles")
        .expect("join the snapshot")
        .expect("the snapshot is verified at its first attempt");
    assert_eq!(fixture.snapshot_record_puts(), 1);
    fixture.shut_down().await;
}

/// Checks that a new session's claim comes before every item of its
/// publication lane: the open of the session publishes the claim's
/// manifest, the session writes a snapshot's record as an item of its
/// lane, and a commit that arrives while the record's put is in flight
/// publishes no manifest and is acknowledged before the record's put
/// returns, so the snapshot isn't refused by a claim's manifest.
#[tokio::test]
async fn a_new_sessions_claim_comes_before_its_lane_items() {
    let fixture = Fixture::new(|builder| builder).await;
    fixture.namespace.fold_wal().await.expect("fold the tail");
    fixture.writer.drain().await.expect("drain");
    let other = crate::LoonFs::builder_with_store(
        fixture.snapshot_gate.clone() as SharedStore,
        crate::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("writer-b"))
    .config(crate::RuntimeConfig {
        min_publish_interval_ms: 0,
        ..crate::RuntimeConfig::default()
    })
    .monotonic_timer(Arc::new(ManualClock::new(0)))
    .build()
    .await
    .expect("build the other writer")
    .with_actor(loonfs_test_support::test_actor());
    let claim = fixture
        .current_manifest_no()
        .await
        .successor()
        .expect("next manifest number");
    fixture.reset_requests();
    let namespace = other
        .open_namespace(&fixture.namespace_id)
        .await
        .expect("open a new session");
    assert_eq!(fixture.manifest_puts(), [claim], "the open claims");
    // The fold folds the claim's fence, so the snapshot finds the tail
    // folded and writes its record on the fold's manifest.
    namespace.fold_wal().await.expect("fold the claim's fence");
    fixture.reset_requests();
    fixture.snapshot_gate.block_next();
    let snapshotting = namespace.clone();
    let snapshot = tokio::spawn(async move { snapshotting.create_snapshot().await });
    bounded(
        Duration::from_secs(10),
        fixture.snapshot_gate.wait_until_blocked(),
    )
    .await
    .expect("the snapshot reaches its record put");
    bounded(
        Duration::from_secs(10),
        namespace.commit_candidate(CommitCandidate::new(create_directory_request(
            "claimed", "claimed",
        ))),
    )
    .await
    .expect("the commit doesn't wait for the snapshot")
    .expect("the commit commits");
    assert_eq!(
        fixture.manifest_puts(),
        [],
        "no manifest while the snapshot's record put is in flight"
    );
    fixture.snapshot_gate.release();
    bounded(Duration::from_secs(10), snapshot)
        .await
        .expect("the snapshot settles")
        .expect("join the snapshot")
        .expect("the snapshot is verified at its first attempt");
    assert_eq!(fixture.snapshot_record_puts(), 1);
    other.shutdown().await.expect("shut down the other writer");
}

/// Checks that a window change and an extension's entry take their turns
/// with a fold in the session's publication lane: both wait while the
/// fold's put is in flight, and then each puts the next manifest number
/// once, on the manifest before it, without a collision or a rebuild.
#[tokio::test]
async fn a_window_change_and_an_extension_entry_take_their_turns_with_a_fold() {
    let fixture = Fixture::new(|builder| builder).await;
    let next = fixture
        .current_manifest_no()
        .await
        .successor()
        .expect("next manifest number");
    let name = ExtensionName::parse("grep").expect("extension name");
    let basis = fixture
        .namespace
        .load_extension_basis()
        .await
        .expect("the extension's basis");
    fixture.reset_requests();
    fixture.manifest_gate.block_next();
    let folding = fixture.namespace.clone();
    let fold = tokio::spawn(async move { folding.fold_wal().await });
    bounded(
        Duration::from_secs(10),
        fixture.manifest_gate.wait_until_blocked(),
    )
    .await
    .expect("the fold reaches its manifest put");
    {
        let mut change = std::pin::pin!(fixture
            .namespace
            .set_retention_window(Some(retention_window(0))));
        let mut entry = std::pin::pin!(fixture.namespace.install(loonfs_core::Build::Extension(
            loonfs_core::ExtensionBuild::new(
                &basis,
                name.clone(),
                1,
                Vec::new(),
                serde_json::Map::new(),
            )
        )));
        assert_matches!(
            bounded(Duration::from_millis(200), async {
                futures::future::select(change.as_mut(), entry.as_mut()).await;
            })
            .await,
            Err(_),
            "the window change and the entry wait for the fold's put"
        );
        fixture.manifest_gate.release();
        let (changed, published) = tokio::join!(change, entry);
        changed.expect("change the window");
        assert_matches!(
            published.expect("publish the entry"),
            loonfs_core::InstallOutcome::Installed { .. }
        );
    }
    let folded = bounded(Duration::from_secs(10), fold)
        .await
        .expect("the fold settles")
        .expect("join the fold")
        .expect("fold");
    assert_eq!(folded.manifest_no, next);
    assert_eq!(
        fixture.manifest_requests(),
        numbers_from(next, 3)
            .into_iter()
            .map(|manifest_no| ("put", fixture.manifest(manifest_no)))
            .collect::<Vec<_>>()
    );
    fixture.shut_down().await;
}

/// Checks that a commit is acknowledged while a publication of the session's
/// lane has its put in flight, because the commit queue and the lane are
/// separate queues. This pins behavior that the lane keeps: a commit doesn't
/// wait for a manifest put before the lane either.
#[tokio::test]
async fn a_commit_is_acknowledged_while_a_lane_items_put_is_in_flight() {
    let fixture = Fixture::new(|builder| builder).await;
    fixture.manifest_gate.block_next();
    let changing = fixture.namespace.clone();
    let change = tokio::spawn(async move {
        changing
            .set_retention_window(Some(retention_window(0)))
            .await
    });
    bounded(
        Duration::from_secs(10),
        fixture.manifest_gate.wait_until_blocked(),
    )
    .await
    .expect("the window change reaches its manifest put");
    bounded(
        Duration::from_secs(10),
        fixture
            .namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "during", "during",
            ))),
    )
    .await
    .expect("the commit is acknowledged while the window change's put is in flight")
    .expect("commit");
    fixture.manifest_gate.release();
    bounded(Duration::from_secs(10), change)
        .await
        .expect("the window change settles")
        .expect("join the window change")
        .expect("change the window");
    fixture.shut_down().await;
}

/// Checks the order of the session's locks under contention (the fold lock,
/// the fold permit, the publication lane, then the engine): a retention
/// advance or a deletion that arrives during a fold waits for it at the fold
/// lock, the commits that arrive meanwhile are acknowledged, and each
/// operation finishes once the fold's put returns.
#[tokio::test]
async fn an_advance_a_deletion_and_commits_finish_beside_a_fold() {
    let clock = Arc::new(ManualClock::at_system_time());
    let fixture = Fixture::new({
        let clock = Arc::clone(&clock);
        move |builder| builder.wall_clock(clock)
    })
    .await;
    fixture
        .namespace
        .fold_wal()
        .await
        .expect("fold the first commit");
    fixture.writer.drain().await.expect("drain");
    // Every commit is a grace window old, so the advance can pass them.
    clock.advance_ms(crate::GC_GRACE_WINDOW_MS);
    for (round, deletes) in [(0, false), (1, true)] {
        let commit = |name: &str| {
            fixture
                .namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(name, name)))
        };
        commit(&format!("tail-{round}"))
            .await
            .expect("a commit for the fold");
        fixture.manifest_gate.block_next();
        let folding = fixture.namespace.clone();
        let fold = tokio::spawn(async move { folding.fold_wal().await });
        bounded(
            Duration::from_secs(10),
            fixture.manifest_gate.wait_until_blocked(),
        )
        .await
        .expect("the fold reaches its manifest put");
        let other = fixture.namespace.clone();
        let mut operation = tokio::spawn(async move {
            if deletes {
                other.delete().await.map(drop)
            } else {
                other.advance_retention_floor().await.map(drop)
            }
        });
        bounded(Duration::from_secs(10), commit(&format!("during-{round}")))
            .await
            .expect("a commit is acknowledged while the fold's put is in flight")
            .expect("commit");
        assert_matches!(
            bounded(Duration::from_millis(200), &mut operation).await,
            Err(_),
            "the operation waits for the fold"
        );
        fixture.manifest_gate.release();
        assert_matches!(
            bounded(Duration::from_secs(10), fold).await,
            Ok(Ok(Ok(_))),
            "the fold finishes"
        );
        assert_matches!(
            bounded(Duration::from_secs(10), operation).await,
            Ok(Ok(Ok(()))),
            "the operation finishes after the fold"
        );
    }
    fixture.shut_down().await;
}

/// Checks that two opens of a new session at once claim once: the second
/// open waits for the first open's claim, which waits at its manifest put,
/// and shares the session. A commit through the session then commits from
/// the position that the claim kept, and a fold after it writes its
/// segments from the position that the commit kept, without a load, so it
/// folds the commit.
#[tokio::test]
async fn an_open_that_waits_for_a_claim_shares_the_session_and_its_position() {
    let fixture = Fixture::new(|builder| builder).await;
    let other = crate::LoonFs::builder_with_store(
        fixture.snapshot_gate.clone() as SharedStore,
        crate::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("writer-b"))
    .config(crate::RuntimeConfig {
        min_publish_interval_ms: 0,
        ..crate::RuntimeConfig::default()
    })
    .monotonic_timer(Arc::new(ManualClock::new(0)))
    .build()
    .await
    .expect("build the other writer")
    .with_actor(loonfs_test_support::test_actor());
    let claim = fixture
        .current_manifest_no()
        .await
        .successor()
        .expect("next manifest number");
    fixture.reset_requests();
    fixture.manifest_gate.block_next();
    let opening = other.clone();
    let namespace_id = fixture.namespace_id.clone();
    let first_open = tokio::spawn(async move { opening.open_namespace(&namespace_id).await });
    bounded(
        Duration::from_secs(10),
        fixture.manifest_gate.wait_until_blocked(),
    )
    .await
    .expect("the first open's claim reaches its manifest put");
    let opening = other.clone();
    let namespace_id = fixture.namespace_id.clone();
    let mut second_open = tokio::spawn(async move { opening.open_namespace(&namespace_id).await });
    assert_matches!(
        bounded(Duration::from_millis(200), &mut second_open).await,
        Err(_),
        "the second open waits for the first open's claim"
    );
    fixture.manifest_gate.release();
    let namespace = bounded(Duration::from_secs(10), first_open)
        .await
        .expect("the first open settles")
        .expect("join the first open")
        .expect("the first open claims");
    let shared = bounded(Duration::from_secs(10), second_open)
        .await
        .expect("the second open settles")
        .expect("join the second open")
        .expect("the second open shares the session");
    assert!(
        std::ptr::eq(namespace.session(), shared.session()),
        "both opens return the same session"
    );
    assert_eq!(fixture.manifest_puts(), [claim], "one claim");
    let committed = bounded(
        Duration::from_secs(10),
        shared.commit_candidate(CommitCandidate::new(create_directory_request(
            "claimed", "claimed",
        ))),
    )
    .await
    .expect("the commit settles")
    .expect("the commit commits");
    let folded = bounded(Duration::from_secs(10), namespace.fold_wal())
        .await
        .expect("the fold settles")
        .expect("fold");
    assert_eq!(
        folded.manifest_head_seq, committed.committed_seq,
        "the fold folds the commit"
    );
    let operations = fixture.store.snapshot();
    let wal = wal_prefix(&fixture.namespace_id);
    let commit_put = operations
        .iter()
        .rposition(|operation| {
            matches!(operation, RecordedOperation::Put { .. }) && operation.key().starts_with(&wal)
        })
        .expect("the commit's WAL put");
    assert!(
        !operations[commit_put..].iter().any(|operation| {
            operation.key().starts_with(&wal) && !matches!(operation, RecordedOperation::Put { .. })
        }),
        "the fold reads no WAL object after the commit: {operations:?}"
    );
    assert_eq!(
        fixture.manifest_puts(),
        [claim.successor().expect("next manifest number")],
        "the fold's manifest after the claim"
    );
    other.shutdown().await.expect("shut down the other writer");
}

/// Checks that a fold writes its segments before it takes the session's
/// publication lane, so a window change that arrives while the fold writes
/// takes its turn first, and that the fold then publishes over the window
/// change's manifest without writing its segments again.
#[tokio::test]
async fn a_fold_writes_its_segments_once_whatever_publishes_before_its_turn() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("segments-first").expect("namespace id");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let segments = loonfs_objectstore::keys::metadata_segment_prefix(&namespace_id);
    let gate = Arc::new(BlockingStore::new(
        Arc::clone(&store),
        KeyPredicate::prefix(segments.clone()),
        OperationSelector::Put,
    ));
    let writer =
        crate::LoonFs::builder_with_store(gate.clone() as SharedStore, crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
            .config(crate::RuntimeConfig {
                min_publish_interval_ms: 0,
                ..crate::RuntimeConfig::default()
            })
            .monotonic_timer(Arc::new(ManualClock::new(0)))
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "first", "first",
        )))
        .await
        .expect("the session's first commit");
    writer.drain().await.expect("drain");
    let before = current_manifest_no(store.as_ref(), &namespace_id).await;
    store.reset();
    gate.block_next();
    let folding = namespace.clone();
    let fold = tokio::spawn(async move { folding.fold_wal().await });
    bounded(Duration::from_secs(10), gate.wait_until_blocked())
        .await
        .expect("the fold writes its segments");
    let changed = bounded(
        Duration::from_secs(2),
        namespace.set_retention_window(Some(retention_window(0))),
    )
    .await
    .expect("the window change doesn't wait for the fold's segments");
    changed.expect("change the window");
    gate.release();
    let folded = bounded(Duration::from_secs(10), fold)
        .await
        .expect("the fold settles")
        .expect("join the fold")
        .expect("fold");
    let window_change = before.successor().expect("next manifest number");
    assert_eq!(
        folded.manifest_no,
        window_change.successor().expect("next manifest number"),
        "the fold publishes over the window change"
    );
    let segment_puts = store
        .take()
        .iter()
        .filter(|operation| {
            matches!(operation, RecordedOperation::Put { .. })
                && operation.key().starts_with(&segments)
        })
        .count();
    let listed = loonfs_core::test_support::namespace_store(store.as_ref(), &namespace_id)
        .load_current_manifest()
        .await
        .expect("the fold's manifest")
        .payload()
        .runs
        .last()
        .expect("the fold's run")
        .segments
        .len();
    assert_eq!(segment_puts, listed, "the fold writes each segment once");
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a window change that the session's newest published manifest
/// already has, whose confirmation runs while a commit's unknown outcome ends
/// the session, returns `writer_session_closed` and publishes nothing.
///
/// The confirmation keeps no lock of the session, so the commit doesn't
/// wait for it.
#[tokio::test]
async fn a_confirmation_whose_session_ends_while_it_waits_publishes_nothing() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("confirm-claims").expect("namespace id");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let failing = Arc::new(
        FailStore::new(
            Arc::clone(&store),
            KeyPredicate::prefix(wal_prefix(&namespace_id)),
            OperationSelector::PutCreateIfAbsent,
            InjectedError::Transport("lost acknowledgment".into()),
        )
        .apply_then_fail(),
    );
    let gate = Arc::new(BlockingStore::new(
        Arc::clone(&failing),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::Head,
    ));
    let writer =
        crate::LoonFs::builder_with_store(gate.clone() as SharedStore, crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
            .config(crate::RuntimeConfig {
                min_publish_interval_ms: 0,
                ..crate::RuntimeConfig::default()
            })
            .monotonic_timer(Arc::new(ManualClock::new(0)))
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "first", "first",
        )))
        .await
        .expect("the session's first commit");
    namespace
        .set_retention_window(Some(retention_window(0)))
        .await
        .expect("set the window");
    writer.drain().await.expect("drain");
    store.reset();
    gate.block_next();
    let changing = namespace.clone();
    let change = tokio::spawn(async move {
        changing
            .set_retention_window(Some(retention_window(0)))
            .await
    });
    bounded(Duration::from_secs(10), gate.wait_until_blocked())
        .await
        .expect("the confirmation checks the position");
    failing.fail_next(1);
    bounded(
        Duration::from_secs(10),
        recv_unknown_outcome(
            admit_commit(
                &namespace.session().publisher,
                &namespace_id,
                create_directory_request("unknown", "unknown"),
            ),
            "unknown",
        ),
    )
    .await
    .expect("the commit settles while the confirmation waits");
    gate.release();
    let refused = bounded(Duration::from_secs(10), change)
        .await
        .expect("the window change settles")
        .expect("join the window change")
        .expect_err("the window change of the ended session");
    assert_eq!(refused.code(), crate::ErrorCode::WriterSessionClosed);
    let manifests = metadata_manifest_prefix(&namespace_id);
    let manifest_puts = store
        .take()
        .iter()
        .filter(|operation| {
            matches!(operation, RecordedOperation::Put { .. })
                && operation.key().starts_with(&manifests)
        })
        .count();
    assert_eq!(manifest_puts, 0, "the window change publishes nothing");
    writer.shutdown().await.expect("shut down writer");
}

/// Checks the requests that a check of an extension's basis sends, in the
/// writer's runtime, whose session has a fresh position, and in a read-only
/// runtime with nothing cached. Each check finds the current manifest from
/// the manifest boundary.
#[tokio::test]
async fn the_check_of_an_extensions_basis_sends_these_requests_in_order() {
    let fixture = Fixture::new(|builder| builder).await;
    let basis = fixture
        .namespace
        .load_extension_basis()
        .await
        .expect("the extension's basis");
    fixture.reset_requests();
    fixture
        .namespace
        .ensure_basis_current(&basis)
        .await
        .expect("the basis is current");
    let fresh = loonfs_test_support::stores::request_lines(&fixture.store.take());

    let cold = crate::LoonFs::builder_with_store(
        fixture.store.clone() as SharedStore,
        crate::Context::Service,
    )
    .read_only()
    .build()
    .await
    .expect("build a reader")
    .namespace(&fixture.namespace_id);
    fixture.reset_requests();
    cold.ensure_basis_current(&basis)
        .await
        .expect("the basis is current");
    let cold = loonfs_test_support::stores::request_lines(&fixture.store.take());
    // Finding the current manifest reads the boundary, lists the manifests
    // above it, and reads the boundary again to confirm that no collection
    // moved it. The writer's runtime has the manifest in its cache, so only
    // the cold runtime reads the manifest.
    assert_eq!(
        fresh,
        [
            "get basis Boundary",
            "list namespaces/basis/manifests/",
            "get basis Boundary",
        ]
    );
    assert_eq!(
        cold,
        [
            "get basis Boundary",
            "list namespaces/basis/manifests/",
            "get basis MetadataManifest 00000000000000000003",
            "get basis Boundary",
        ]
    );
    fixture.shut_down().await;
}

/// Checks that a check of a basis from another namespace's manifest returns
/// `invalid_request` without sending a request.
#[tokio::test]
async fn the_check_of_another_namespaces_basis_is_an_invalid_request() {
    let fixture = Fixture::new(|builder| builder).await;
    let basis = fixture
        .namespace
        .load_extension_basis()
        .await
        .expect("the extension's basis");
    let other_id = NamespaceId::parse("other").expect("namespace id");
    fixture
        .writer
        .create_namespace(&other_id)
        .await
        .expect("create the other namespace");
    let other = fixture
        .writer
        .open_namespace(&other_id)
        .await
        .expect("open the other namespace");
    fixture.reset_requests();
    let error = other
        .ensure_basis_current(&basis)
        .await
        .expect_err("the basis belongs to another namespace");
    assert_matches!(error, Error::InvalidRequest { param: "basis", .. });
    assert_eq!(
        loonfs_test_support::stores::request_lines(&fixture.store.take()),
        Vec::<String>::new()
    );
    fixture.shut_down().await;
}
