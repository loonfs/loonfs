//! Tests of the wait of a compaction's install for the commit unit in flight.
//!
//! In each test, `/a` and `/b` share a folded whole object A, and a fold's
//! doubling rule combines A into a new object. The compaction that follows
//! drops the layout row that lists A. A commit unit that planned from that
//! row before the fold must write its WAL object before the install
//! publishes, so a pool collection keeps A. A unit whose put ends the session
//! leaves the install nothing to publish, a cancelled install stops waiting,
//! and a unit that plans after the fold lists only objects that the install
//! keeps.

use super::*;
use crate::test_support::compactions;
use loonfs_core::control::LoadedManifest;
use loonfs_test_support::stores::MetadataMapStore;
use loonfs_types::format::manifest::RunTier;
use loonfs_types::format::segment_blocks::DEFAULT_MIN_COMPACTION_RUNS;

/// A size over the inline threshold, so a fold writes it to an object.
const BIG: usize = 128 * 1024;

/// Returns the number of delta runs that `manifest` lists.
fn delta_runs(manifest: &LoadedManifest) -> usize {
    manifest
        .payload()
        .runs
        .iter()
        .filter(|run| run.tier == RunTier::Delta)
        .count()
}

/// Returns the current manifest of `namespace_id`.
async fn current_manifest<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> LoadedManifest {
    loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest")
}

/// A namespace in which `/a` and `/b` share the folded whole object A, the
/// layout row that lists A is in a delta run that the next compaction merges,
/// and `/a` has a committed, unfolded append of `BIG` bytes. The store can
/// park the next WAL put or manifest put, and lose the response to a WAL put
/// that it applies. The tests of reads after a fold and a compaction share it.
pub(super) struct SharedObject {
    temp_dir: tempfile::TempDir,
    pub(super) store: Arc<BlockingStore<FailStore<LocalFsStore>>>,
    recorder: Arc<DefaultMetricsRecorder>,
    pub(super) namespace_id: NamespaceId,
    pub(super) writer: crate::LoonFs<crate::Writable>,
    pub(super) namespace: crate::Namespace<crate::Writable>,
    pub(super) pool_id: loonfs_types::PoolId,
    pub(super) a_bytes: Vec<u8>,
    pub(super) objects_before: Vec<String>,
}

impl SharedObject {
    pub(super) async fn new() -> Self {
        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = NamespaceId::parse("dropped-extent").expect("namespace id");
        let wal = KeyPredicate::prefix(wal_prefix(&namespace_id));
        let manifests = KeyPredicate::manifest(&namespace_id);
        let store = Arc::new(BlockingStore::matching(
            FailStore::new(
                LocalFsStore::new(temp_dir.path()).expect("store"),
                KeyPredicate::prefix(wal_prefix(&namespace_id)),
                OperationSelector::PutCreateIfAbsent,
                InjectedError::Transport("lost WAL put acknowledgement".to_owned()),
            )
            .apply_then_fail(),
            move |operation| {
                (wal.matches(operation.key()) || manifests.matches(operation.key()))
                    && OperationSelector::Put.matches(operation.kind())
            },
        ));
        let recorder = Arc::new(DefaultMetricsRecorder::new());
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
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        // The first fold writes each group's base, so the layout that lists A
        // is in a delta run that a later delta compaction merges.
        namespace
            .put_file("/filler-0", b"body")
            .await
            .expect("filler");
        namespace.fold_wal().await.expect("fold the base");
        let a_bytes = vec![b'a'; BIG];
        namespace.put_file("/a", &a_bytes).await.expect("put /a");
        namespace
            .copy_path("/a", "/b")
            .await
            .expect("copy /a to /b");
        namespace.fold_wal().await.expect("fold /a and /b");
        writer.drain().await.expect("settle");
        let mut filler = 1;
        while delta_runs(&current_manifest(store.inner(), &namespace_id).await)
            < DEFAULT_MIN_COMPACTION_RUNS.get() - 1
        {
            namespace
                .put_file(&format!("/filler-{filler}"), b"body")
                .await
                .expect("filler");
            namespace.fold_wal().await.expect("fold a filler");
            writer.drain().await.expect("settle");
            filler += 1;
        }
        let pool_id = current_manifest(store.inner(), &namespace_id)
            .await
            .payload()
            .pool_id
            .clone();
        let objects_before = store
            .inner()
            .list_prefix(&loonfs_objectstore::keys::content_prefix(&pool_id))
            .await
            .expect("list content");
        namespace
            .append_file("/a", &vec![b'b'; BIG])
            .await
            .expect("append to /a");
        Self {
            temp_dir,
            store,
            recorder,
            namespace_id,
            writer,
            namespace,
            pool_id,
            a_bytes,
            objects_before,
        }
    }

    /// Returns a new store handle on the namespace's directory, with no
    /// blocking predicate in front of it.
    pub(super) fn plain_store(&self) -> SharedStore {
        Arc::new(LocalFsStore::new(self.temp_dir.path()).expect("store"))
    }

    /// Returns the namespace's directory, for a test that puts a store of
    /// its own in front of it.
    pub(super) fn root(&self) -> &Path {
        self.temp_dir.path()
    }

    /// Starts an append to `/b`, which plans from a view whose layout of
    /// `/a`'s chain lists A, and parks its WAL put while the append keeps the
    /// engine. Then folds `/a`'s committed append, whose doubling rule
    /// combines A into a new object, and returns the append's task and the
    /// fold's manifest.
    async fn park_an_append_and_fold(&self) -> (JoinHandle<crate::Result<Commit>>, LoadedManifest) {
        self.store.block_next();
        let appended = tokio::spawn({
            let namespace = self.namespace.clone();
            async move { namespace.append_file("/b", b"!").await }
        });
        self.store.wait_until_blocked().await;
        self.namespace.fold_wal().await.expect("fold /a's append");
        let folded = current_manifest(self.store.inner(), &self.namespace_id).await;
        (appended, folded)
    }

    /// Starts the compaction that drops the layout row that lists A, as a
    /// host's metadata maintenance stopped by `cancellation`.
    fn spawn_compaction(
        &self,
        cancellation: &crate::MaintenanceCancellation,
    ) -> JoinHandle<crate::Result<crate::MetadataMaintenanceResponse>> {
        let namespace = self.namespace.clone();
        let cancellation = cancellation.clone();
        tokio::spawn(async move { namespace.maintain_metadata(&cancellation).await })
    }

    /// Waits until the test infers that the install of `compaction` keeps the
    /// session's publication lane, because the lane is kept while the
    /// namespace's compaction lock is locked, and checks that `compaction`
    /// doesn't finish then or in the next second, as an install that didn't
    /// wait for the engine would.
    ///
    /// No probe tells that the lane is kept without trying to take it, so
    /// this polls the lane's raw lock once, as the deletion tests'
    /// `wait_until_the_lane_is_kept` does, around the `KeptLane` guard. When
    /// the lane is free, the probe takes the lock and drops it in the same
    /// poll, without a turn, so it publishes nothing and has nothing for the
    /// guard's release to follow.
    async fn wait_until_the_install_waits<T>(&self, compaction: &mut JoinHandle<T>) {
        let publisher = &self.namespace.session().publisher;
        bounded(Duration::from_secs(30), async {
            loop {
                assert!(
                    !compaction.is_finished(),
                    "the compaction finished while the append keeps the engine"
                );
                let compacting = publisher.turns.compaction.try_lock().is_err();
                let lane_kept = {
                    let mut lock = std::pin::pin!(publisher.lane.lock());
                    futures::poll!(lock.as_mut()).is_pending()
                };
                if compacting && lane_kept {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the compaction's install keeps the lane");
        assert!(
            bounded(Duration::from_secs(1), compaction).await.is_err(),
            "the compaction finished while the append keeps the engine"
        );
    }

    /// Runs a pool collection that sees every content object as older than
    /// the grace window, and returns the content objects that it deleted.
    pub(super) async fn collect(&self) -> Vec<String> {
        let content_prefix = loonfs_objectstore::keys::content_prefix(&self.pool_id);
        let aged = MetadataMapStore::aged(
            self.plain_store(),
            KeyPredicate::prefix(content_prefix.clone()),
        );
        loonfs_core::test_support::pool_store(aged, &self.pool_id)
            .gc(
                None,
                &loonfs_core::test_support::writer_at(
                    "collector",
                    loonfs_core::time::current_time_ms() + loonfs_core::limits::GC_GRACE_WINDOW_MS,
                )
                .clock(),
            )
            .await
            .expect("pool collection");
        let objects_after = self
            .store
            .inner()
            .list_prefix(&content_prefix)
            .await
            .expect("list content");
        self.objects_before
            .iter()
            .filter(|key| !objects_after.contains(key))
            .cloned()
            .collect()
    }
}

/// Checks that a compaction's install waits for a commit unit that planned
/// before it:
/// an append to `/b`, which shares the folded whole object A of `/a`'s
/// chain, plans from a view whose layout of the chain lists A, and stops at
/// its WAL put with the engine kept. Meanwhile the session folds `/a`'s
/// committed append into a new object B, and the compaction that drops the
/// layout row that lists A waits for the engine, so its manifest isn't
/// published, and a pool collection meanwhile finds A in the current
/// manifest and keeps it. Once the append's put is written, the compaction
/// publishes, a second collection finds A through the WAL tail and keeps it,
/// and a fresh reader reads `/b`. The fold of the append to `/b` then writes
/// a layout row that lists A, so a third collection keeps A, and a fresh
/// reader still reads `/b`.
#[tokio::test]
async fn a_compactions_install_waits_for_a_commit_unit_that_planned_before_it_so_collection_keeps_its_extent(
) {
    let shared = SharedObject::new().await;
    let (appended, folded) = shared.park_an_append_and_fold().await;

    let mut compacted = shared.spawn_compaction(&crate::MaintenanceCancellation::new());
    shared.wait_until_the_install_waits(&mut compacted).await;
    assert_eq!(
        current_manifest(shared.store.inner(), &shared.namespace_id)
            .await
            .manifest(),
        folded.manifest(),
        "the install hasn't published while the append keeps the engine"
    );
    let deleted = shared.collect().await;
    assert!(
        deleted.is_empty(),
        "collection deleted {deleted:?} while the append's put is parked"
    );

    shared.store.release();
    appended
        .await
        .expect("join")
        .expect("the append to /b publishes");
    let maintained = bounded(Duration::from_secs(10), compacted)
        .await
        .expect("maintenance finishes")
        .expect("join")
        .expect("maintenance");
    assert!(maintained.compaction_units > 0, "{maintained:?}");
    let deleted = shared.collect().await;
    let reader = crate::test_support::fresh_reader(shared.plain_store()).await;
    let read = reader.namespace(&shared.namespace_id).read_file("/b").await;
    assert!(
        deleted.is_empty(),
        "collection deleted {deleted:?}, and the fresh read of /b returns {:?}",
        read.as_ref()
            .map(|file| file.bytes.len())
            .map_err(ToString::to_string)
    );
    let mut expected = shared.a_bytes.clone();
    expected.push(b'!');
    assert_eq!(read.expect("read /b").bytes.as_slice(), expected.as_slice());

    shared
        .namespace
        .fold_wal()
        .await
        .expect("fold the append to /b");
    let deleted = shared.collect().await;
    assert!(
        deleted.is_empty(),
        "collection deleted {deleted:?} after the fold of the append to /b"
    );
    let reader = crate::test_support::fresh_reader(shared.plain_store()).await;
    assert_eq!(
        reader
            .namespace(&shared.namespace_id)
            .read_file("/b")
            .await
            .expect("read /b after the fold of its append")
            .bytes
            .as_slice(),
        expected.as_slice()
    );
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a compaction's install that waits for a commit unit whose WAL put ends
/// with an unknown outcome publishes nothing: the put is written but its
/// response is lost, which ends the session, and the compaction then returns
/// the ended session's refusal, and the current manifest is still the
/// fold's.
#[tokio::test]
async fn a_compactions_install_that_waits_for_a_unit_whose_put_ends_the_session_publishes_nothing()
{
    let shared = SharedObject::new().await;
    shared.store.inner().fail_next(1);
    let (appended, folded) = shared.park_an_append_and_fold().await;

    let mut compacted = shared.spawn_compaction(&crate::MaintenanceCancellation::new());
    shared.wait_until_the_install_waits(&mut compacted).await;

    shared.store.release();
    let lost = appended
        .await
        .expect("join")
        .expect_err("the append whose put loses its response");
    assert_eq!(lost.code(), ErrorCode::OutcomeUnknown);
    let refused = bounded(Duration::from_secs(10), compacted)
        .await
        .expect("maintenance finishes")
        .expect("join")
        .expect_err("the compaction of the ended session");
    assert_eq!(refused.code(), ErrorCode::WriterSessionClosed);
    assert_eq!(
        current_manifest(shared.store.inner(), &shared.namespace_id)
            .await
            .manifest(),
        folded.manifest(),
        "the install publishes nothing"
    );
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a compaction's install that waits for the engine, while a commit unit's
/// WAL put is parked, returns `Cancelled` once its caller cancels it, before
/// the put returns, and never takes its turn.
#[tokio::test]
async fn a_compactions_install_cancelled_while_it_waits_for_the_engine_returns_without_its_turn() {
    let shared = SharedObject::new().await;
    let (appended, folded) = shared.park_an_append_and_fold().await;

    let cancellation = crate::MaintenanceCancellation::new();
    let mut compacted = shared.spawn_compaction(&cancellation);
    shared.wait_until_the_install_waits(&mut compacted).await;
    cancellation.cancel();
    let response = bounded(Duration::from_secs(10), compacted)
        .await
        .expect("the install returns while the append keeps the engine")
        .expect("join")
        .expect("cancellation is not a failure");
    assert_eq!(response.outcome, crate::MetadataMaintenanceOutcome::Due);
    assert_eq!(response.compaction_units, 0);
    assert_eq!(compactions(&shared.recorder, "cancelled"), 1);
    assert_eq!(
        current_manifest(shared.store.inner(), &shared.namespace_id)
            .await
            .manifest(),
        folded.manifest(),
        "the cancelled install published nothing"
    );

    shared.store.release();
    appended
        .await
        .expect("join")
        .expect("the append to /b publishes");
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a commit unit that plans after the fold lists only objects
/// that the compaction's install keeps: an append to `/b` plans from the
/// fold's manifest and is acknowledged while the install's manifest put is
/// parked. While the append is in the WAL tail, a pool collection deletes
/// nothing, because `/b`'s revision there refers to the chain by A's content
/// ID, which the collection keeps as a root. Once the append is folded, a
/// collection deletes A and nothing else, because no layout row lists A, and
/// fresh reads of `/a` and `/b` return their bytes.
#[tokio::test]
async fn a_commit_unit_that_plans_after_the_fold_lists_only_objects_that_a_compactions_install_keeps(
) {
    let shared = SharedObject::new().await;
    shared.namespace.fold_wal().await.expect("fold /a's append");
    shared.store.block_next();
    let compacted = shared.spawn_compaction(&crate::MaintenanceCancellation::new());
    bounded(Duration::from_secs(30), shared.store.wait_until_blocked())
        .await
        .expect("the install's manifest put is parked");
    bounded(
        Duration::from_secs(10),
        shared.namespace.append_file("/b", b"!"),
    )
    .await
    .expect("the append doesn't wait for the install's manifest put")
    .expect("the append to /b publishes");

    shared.store.release();
    let maintained = bounded(Duration::from_secs(10), compacted)
        .await
        .expect("maintenance finishes")
        .expect("join")
        .expect("maintenance");
    assert!(maintained.compaction_units > 0, "{maintained:?}");
    let deleted = shared.collect().await;
    assert!(
        deleted.is_empty(),
        "collection deleted {deleted:?} while the append is in the tail"
    );
    shared
        .namespace
        .fold_wal()
        .await
        .expect("fold the append to /b");
    let deleted = shared.collect().await;
    assert_eq!(
        deleted, shared.objects_before,
        "the collection deletes A, the only content object before the fold"
    );
    let reader = crate::test_support::fresh_reader(shared.plain_store()).await;
    let reader_namespace = reader.namespace(&shared.namespace_id);
    let mut b_bytes = shared.a_bytes.clone();
    b_bytes.push(b'!');
    let mut a_bytes = shared.a_bytes.clone();
    a_bytes.extend_from_slice(&[b'b'; BIG]);
    assert_eq!(
        reader_namespace
            .read_file("/b")
            .await
            .expect("read /b")
            .bytes
            .as_slice(),
        b_bytes.as_slice()
    );
    assert_eq!(
        reader_namespace
            .read_file("/a")
            .await
            .expect("read /a")
            .bytes
            .as_slice(),
        a_bytes.as_slice()
    );
    shared.writer.shutdown().await.expect("shutdown");
}
