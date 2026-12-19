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

/// Moves a test's wall clock forward together with the provider's clock:
/// an object stored after the wall clock moved forward by `n` milliseconds
/// carries a provider timestamp `n` milliseconds later, so the age of an
/// object follows the wall clock that the runtime and the collector read.
/// An object that stores in the same millisecond as a move can carry either
/// timestamp, so the objects whose age a test asserts are pinned to a
/// timestamp of their own (see [`Self::pin`]).
#[derive(Default)]
struct ProviderClock {
    /// The system time of each move and the total of the moves up to it.
    moves: std::sync::Mutex<Vec<(u64, u64)>>,
    /// The keys whose provider timestamp is pinned, and that timestamp.
    pinned: std::sync::Mutex<(Vec<String>, u64)>,
}

impl ProviderClock {
    fn advance(&self, clock: &ManualClock, elapsed_ms: u64) {
        let mut moves = self.moves.lock().expect("moves");
        let total = moves.last().map_or(0, |(_, total)| *total) + elapsed_ms;
        moves.push((ManualClock::at_system_time().now_ms(), total));
        clock.advance_ms(elapsed_ms);
    }

    fn stamp(&self, stored_at_ms: u64) -> u64 {
        let moves = self.moves.lock().expect("moves");
        stored_at_ms
            + moves
                .iter()
                .rev()
                .find(|(moved_at_ms, _)| *moved_at_ms <= stored_at_ms)
                .map_or(0, |(_, total)| *total)
    }

    /// Gives each of `keys` the provider timestamp `stored_at_ms`.
    fn pin(&self, keys: &[String], stored_at_ms: u64) {
        let mut pinned = self.pinned.lock().expect("pinned");
        pinned.0.extend_from_slice(keys);
        pinned.1 = stored_at_ms;
    }

    /// Wraps `inner` so that every timestamp it returns follows this clock.
    fn store<S>(self: &Arc<Self>, inner: S) -> MetadataMapStore<MetadataMapStore<S>> {
        let provider = Arc::clone(self);
        let moved = MetadataMapStore::new(inner, KeyPredicate::any(), move |mut metadata| {
            metadata.last_modified_at_ms = metadata
                .last_modified_at_ms
                .map(|stored_at_ms| provider.stamp(stored_at_ms));
            metadata
        });
        let (keys, stamp) = (Arc::clone(self), Arc::clone(self));
        MetadataMapStore::new(
            moved,
            KeyPredicate::new(move |key| {
                keys.pinned
                    .lock()
                    .expect("pinned")
                    .0
                    .iter()
                    .any(|pinned| pinned == key)
            }),
            move |mut metadata| {
                metadata.last_modified_at_ms = Some(stamp.pinned.lock().expect("pinned").1);
                metadata
            },
        )
    }
}

/// A target and its fork, in which object C, written for the fork's `/g`,
/// is older than the grace window, while T1, the commit of `/g`, is an hour
/// old and still in the fork's WAL tail. The control object, written beside
/// C, is as old and no commit lists it, so a pool collection that sweeps
/// deletes it. The fork's delta runs are at the count at which the
/// compaction after two more folds merges them, the run that lists C among
/// them. The writer's store can park the next WAL put of the target or of a
/// rebase's new fork (the namespace that [`Self::rebase`] creates from the
/// target's head, so that the fork's commits can be replayed into it).
struct ForkedChain {
    temp_dir: tempfile::TempDir,
    provider: Arc<ProviderClock>,
    clock: Arc<ManualClock>,
    store: Arc<BlockingStore<MetadataMapStore<MetadataMapStore<LocalFsStore>>>>,
    writer: crate::LoonFs<crate::Writable>,
    target_id: NamespaceId,
    target: crate::Namespace<crate::Writable>,
    fork_id: NamespaceId,
    fork: crate::Namespace<crate::Writable>,
    /// The ID of the new fork that [`Self::rebase`] creates.
    rebase_id: NamespaceId,
    pool_id: loonfs_types::PoolId,
    g_bytes: Vec<u8>,
    /// The key of C, the object at `/g`'s chain's own key.
    c_key: String,
    /// The key of the control object, which nothing lists.
    control_key: String,
    /// C's and the control object's provider timestamp.
    stored_at_ms: u64,
    objects_before: Vec<String>,
}

impl ForkedChain {
    async fn new() -> Self {
        const HOUR_MS: u64 = 60 * 60 * 1000;
        let temp_dir = tempdir().expect("tempdir");
        let target_id = NamespaceId::parse("merge-target").expect("namespace id");
        let fork_id = NamespaceId::parse("merge-fork").expect("namespace id");
        let rebase_id = NamespaceId::parse("merge-rebase").expect("namespace id");
        let provider = Arc::new(ProviderClock::default());
        let parked_wals = [wal_prefix(&target_id), wal_prefix(&rebase_id)];
        let store = Arc::new(BlockingStore::new(
            provider.store(LocalFsStore::new(temp_dir.path()).expect("store")),
            KeyPredicate::new(move |key| parked_wals.iter().any(|prefix| key.starts_with(prefix))),
            OperationSelector::Put,
        ));
        let clock = Arc::new(ManualClock::at_system_time());
        let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
            .wall_clock(clock.clone())
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&target_id)
            .await
            .expect("create the target");
        let target = writer
            .open_namespace(&target_id)
            .await
            .expect("open the target");
        target
            .put_file("/seed", b"seed")
            .await
            .expect("seed the target");
        writer
            .fork_namespace(&target_id, &fork_id)
            .await
            .expect("fork the target");
        let fork = writer
            .open_namespace(&fork_id)
            .await
            .expect("open the fork");
        // The first fold writes each group's base. The fork's two folds after
        // T1 then bring its delta runs to the count at which a compaction
        // merges them.
        fork.put_file("/filler-0", b"body").await.expect("filler");
        fork.fold_wal().await.expect("fold the base");
        writer.drain().await.expect("settle");
        let mut filler = 1;
        while delta_runs(&current_manifest(store.inner(), &fork_id).await)
            < DEFAULT_MIN_COMPACTION_RUNS.get() - 2
        {
            fork.put_file(&format!("/filler-{filler}"), b"body")
                .await
                .expect("filler");
            fork.fold_wal().await.expect("fold a filler");
            writer.drain().await.expect("settle");
            filler += 1;
        }
        // C and the control object are written now, and T1 commits C 23
        // hours later, inside the admission window. An hour after T1, both
        // are older than the grace window, and T1 is still in the fork's
        // tail.
        let pool_id = current_manifest(store.inner(), &fork_id)
            .await
            .payload()
            .pool_id
            .clone();
        let content = || async {
            store
                .inner()
                .list_prefix(&loonfs_objectstore::keys::content_prefix(&pool_id))
                .await
                .expect("list content")
        };
        let written = |before: &[String], after: Vec<String>| {
            let mut new: Vec<_> = after
                .into_iter()
                .filter(|key| !before.contains(key))
                .collect();
            assert_eq!(new.len(), 1, "{new:?}");
            new.remove(0)
        };
        let g_bytes = vec![b'c'; BIG];
        let before = content().await;
        let prepared = fork.prepare_content(&g_bytes).await.expect("write C");
        let c_key = written(&before, content().await);
        let before = content().await;
        fork.prepare_content(&vec![b'x'; BIG])
            .await
            .expect("write the control object");
        let control_key = written(&before, content().await);
        let stored_at_ms = clock.now_ms();
        provider.pin(&[c_key.clone(), control_key.clone()], stored_at_ms);
        provider.advance(&clock, 23 * HOUR_MS);
        fork.put_file_prepared("/g", prepared)
            .await
            .expect("T1 commits /g");
        provider.advance(&clock, HOUR_MS + 60_000);
        let mut chain = Self {
            temp_dir,
            provider,
            clock,
            store,
            writer,
            target_id,
            target,
            fork_id,
            fork,
            rebase_id,
            pool_id,
            g_bytes,
            c_key,
            control_key,
            stored_at_ms,
            objects_before: Vec::new(),
        };
        chain.objects_before = chain
            .content_objects()
            .await
            .into_iter()
            .filter(|key| *key != chain.control_key)
            .collect();
        chain
    }

    /// Checks that a pool collection at `collected_at_ms` may delete C and
    /// the control object by their age: both are older than the grace window.
    fn assert_old_enough_to_collect(&self, collected_at_ms: u64) {
        assert!(
            collected_at_ms - self.stored_at_ms > loonfs_core::limits::GC_GRACE_WINDOW_MS,
            "C was stored at {}, and the collection runs at {collected_at_ms}",
            self.stored_at_ms
        );
    }

    /// Checks that no layout row of `/g`'s chain in the fork's current
    /// manifest lists C.
    async fn assert_the_fork_no_longer_lists_c(&self) {
        let content_id = loonfs_objectstore::layout::content_id_of(&self.c_key).expect("C's chain");
        let layout = loonfs_core::test_support::content_layout(
            self.plain_store(),
            &self.fork_id,
            &content_id,
        )
        .await
        .expect("a layout of /g's chain");
        assert!(
            !layout
                .extents
                .iter()
                .any(|extent| extent.content_id == content_id
                    && extent.object == loonfs_types::ExtentObject::Whole {}),
            "{layout:?}"
        );
    }

    /// Returns a store on the same directory that parks nothing.
    fn plain_store(&self) -> SharedStore {
        Arc::new(
            self.provider
                .store(LocalFsStore::new(self.temp_dir.path()).expect("store")),
        )
    }

    async fn content_objects(&self) -> Vec<String> {
        self.store
            .inner()
            .list_prefix(&loonfs_objectstore::keys::content_prefix(&self.pool_id))
            .await
            .expect("list content")
    }

    /// Starts the target's merge of the fork.
    fn merge(&self) -> tokio::task::JoinHandle<crate::Result<crate::Commit>> {
        let target = self.target.clone();
        let fork_id = self.fork_id.clone();
        tokio::spawn(async move { target.merge_fork(&fork_id).await })
    }

    /// Creates a rebase's new fork of the target for the fork, and opens the
    /// new fork.
    async fn rebase(&self) -> crate::Namespace<crate::Writable> {
        self.writer
            .fork_namespace_for_rebase(&self.target_id, &self.fork_id, &self.rebase_id)
            .await
            .expect("the rebase's new fork");
        self.writer
            .open_namespace(&self.rebase_id)
            .await
            .expect("open the rebase's new fork")
    }

    /// Starts a replay commit of the fork's unmerged commits into `rebase`.
    fn replay(
        &self,
        rebase: &crate::Namespace<crate::Writable>,
    ) -> tokio::task::JoinHandle<crate::Result<crate::ReplayForkResponse>> {
        let rebase = rebase.clone();
        let fork_id = self.fork_id.clone();
        tokio::spawn(async move { rebase.replay_fork(&fork_id).await })
    }

    /// Folds the fork, appends to `/g` in place, folds again, so the
    /// doubling rule combines C into a new object, and compacts, which drops
    /// the shorter layout row that lists C.
    async fn rewrite_g(&self) {
        self.fork.fold_wal().await.expect("fold the fork");
        self.fork
            .append_file("/g", &vec![b'd'; BIG])
            .await
            .expect("append to /g in place");
        self.fork.fold_wal().await.expect("fold the append");
        let maintained = bounded(
            Duration::from_secs(10),
            self.fork
                .maintain_metadata(&crate::MaintenanceCancellation::default()),
        )
        .await
        .expect("maintenance finishes")
        .expect("maintenance");
        assert!(maintained.compaction_units > 0, "{maintained:?}");
    }

    /// Runs a pool collection through `store` on the runtime's clock.
    async fn collect(&self, store: SharedStore) {
        let collected_at_ms = self.clock.now_ms() + 60_000;
        self.assert_old_enough_to_collect(collected_at_ms);
        loonfs_core::test_support::pool_store(store, &self.pool_id)
            .gc(
                None,
                &loonfs_core::test_support::writer_at("collector", collected_at_ms).clock(),
            )
            .await
            .expect("pool collection");
    }

    /// Checks that the layout of `/g`'s chain in `namespace_id` lists C. The
    /// layout is the one that a merge or a replay commit took from the fork.
    /// Also checks that the collection swept (it deleted the control object),
    /// that it deleted no other content object that existed before the merge
    /// or the replay, and that a fresh reader of `namespace_id` reads `/g`.
    async fn assert_reads_g(&self, namespace_id: &NamespaceId) {
        let content_id = loonfs_objectstore::layout::content_id_of(&self.c_key).expect("C's chain");
        let merged = loonfs_core::test_support::content_layout(
            self.plain_store(),
            namespace_id,
            &content_id,
        )
        .await
        .expect("the merge's layout of /g's chain");
        assert!(
            merged
                .extents
                .iter()
                .any(|extent| extent.content_id == content_id
                    && extent.object == loonfs_types::ExtentObject::Whole {}),
            "the merge's layout lists C: {merged:?}"
        );
        let objects_after = self.content_objects().await;
        assert!(
            !objects_after.contains(&self.control_key),
            "the collection kept the control object, so it didn't sweep"
        );
        let deleted: Vec<_> = self
            .objects_before
            .iter()
            .filter(|key| !objects_after.contains(key))
            .cloned()
            .collect();
        let reader = crate::test_support::fresh_reader(self.plain_store()).await;
        let read = reader.namespace(namespace_id).read_file("/g").await;
        assert!(
            read.as_ref()
                .is_ok_and(|file| file.bytes.as_slice() == self.g_bytes.as_slice()),
            "collection deleted {deleted:?}, and the fresh read of /g returns {:?}",
            read.as_ref()
                .map(|file| file.bytes.len())
                .map_err(ToString::to_string)
        );
        assert_eq!(deleted, Vec::<String>::new());
    }
}

/// Checks that a merge of a fork whose WAL tail lists object C for `/g`
/// commits a layout whose objects stay. The merge folds the fork, takes its
/// snapshot of the folded manifest, which lists C, and stops at its WAL put.
/// Meanwhile the fork appends to `/g`, folds, and compacts, which drops the
/// layout row that lists C from the fork's current manifest, and a pool
/// collection runs. Once the merge is acknowledged, a fresh reader of the
/// target reads `/g`.
#[tokio::test]
async fn a_merge_keeps_an_object_that_the_forks_fold_and_compaction_replace() {
    let chain = ForkedChain::new().await;
    chain.store.block_next();
    let merged = chain.merge();
    chain.store.wait_until_blocked().await;
    chain.rewrite_g().await;
    chain.assert_the_fork_no_longer_lists_c().await;
    chain.collect(chain.plain_store()).await;
    chain.store.release();
    merged
        .await
        .expect("join")
        .expect("the merge is acknowledged");
    chain.assert_reads_g(&chain.target_id).await;
    chain.writer.shutdown().await.expect("shutdown");
}

/// Checks that a pool collection that reads the target before the merge's
/// WAL put, and the fork after the fork replaced the layout row that the
/// merge took and the merge's snapshot expired, keeps the row's object C,
/// because the expired snapshot's record still keeps the manifest that
/// lists it.
///
/// The collection's listing of the target's snapshots waits, so the
/// collection has read the target's manifest and WAL tail, and every read
/// of the fork waits. The merge is acknowledged, the merge's snapshot
/// expires, the fork appends to `/g`, folds, and compacts, and a collection
/// of the fork runs. The collection of the pool then reads the fork, whose
/// current manifest no longer lists C, and its snapshots, at a time within
/// its read budget.
#[tokio::test]
async fn a_collection_that_reads_the_fork_after_its_compaction_keeps_the_object_a_merge_took() {
    let chain = ForkedChain::new().await;
    let fork_reads = Arc::new(BlockingStore::new(
        chain.plain_store(),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&chain.fork_id)),
        OperationSelector::Any,
    ));
    let target_snapshots = Arc::new(BlockingStore::new(
        fork_reads.clone() as SharedStore,
        KeyPredicate::prefix(loonfs_objectstore::keys::snapshot_prefix(&chain.target_id)),
        OperationSelector::List,
    ));
    fork_reads.arm();
    target_snapshots.block_next();
    // The collection's clock is past the merge's snapshot's expiry, 5
    // minutes after the merge starts.
    let now_ms = chain.clock.now_ms() + 10 * 60_000;
    chain.assert_old_enough_to_collect(now_ms);
    let collection = tokio::spawn({
        let store = target_snapshots.clone() as SharedStore;
        let pool_id = chain.pool_id.clone();
        async move {
            loonfs_core::test_support::pool_store(store, &pool_id)
                .gc(
                    None,
                    &loonfs_core::test_support::writer_at("collector", now_ms).clock(),
                )
                .await
        }
    });
    target_snapshots.wait_until_blocked().await;
    chain
        .merge()
        .await
        .expect("join")
        .expect("the merge is acknowledged");
    chain.provider.advance(&chain.clock, 6 * 60_000);
    chain.rewrite_g().await;
    chain.assert_the_fork_no_longer_lists_c().await;
    chain
        .writer
        .maintenance()
        .gc(&chain.fork_id)
        .await
        .expect("a collection of the fork");
    fork_reads.release();
    target_snapshots.release();
    collection.await.expect("join").expect("pool collection");
    chain.assert_reads_g(&chain.target_id).await;
    chain.writer.shutdown().await.expect("shutdown");
}

/// Checks that a replay commit of a fork whose WAL tail lists object C for
/// `/g` commits a layout whose objects stay. Like a merge, the replay commit
/// folds the fork, takes a snapshot of the folded manifest (which lists C),
/// and stops at its WAL put in the new fork. Meanwhile the fork appends to
/// `/g`, folds, and compacts, which drops the layout row that lists C from
/// the fork's current manifest, and a pool collection runs. Once the replay
/// commit is acknowledged, a fresh reader of the new fork reads `/g`.
#[tokio::test]
async fn a_replay_keeps_an_object_that_the_forks_fold_and_compaction_replace() {
    let chain = ForkedChain::new().await;
    let rebase = chain.rebase().await;
    chain.store.block_next();
    let replayed = chain.replay(&rebase);
    chain.store.wait_until_blocked().await;
    chain.rewrite_g().await;
    chain.assert_the_fork_no_longer_lists_c().await;
    chain.collect(chain.plain_store()).await;
    chain.store.release();
    let replayed = replayed
        .await
        .expect("join")
        .expect("the replay commit is acknowledged");
    assert_eq!(replayed.conflicts, Vec::new());
    chain.assert_reads_g(&chain.rebase_id).await;
    chain.writer.shutdown().await.expect("shutdown");
}

/// Checks that a pool collection keeps object C when it reads a rebase's new
/// fork before the replay commit's WAL put, and reads the fork only after
/// the fork has replaced the layout row that the replay commit took and the
/// replay's snapshot has expired. The expired snapshot's record still keeps
/// the manifest that lists C.
///
/// The collection's listing of the new fork's snapshots waits, so the
/// collection has read the new fork's manifest and WAL tail, and every read
/// of the fork waits. The replay commit is acknowledged, its snapshot of the
/// fork expires, the fork appends to `/g`, folds, and compacts, and a
/// collection of the fork runs. The collection of the pool then reads the
/// fork, whose current manifest no longer lists C, and its snapshots, at a
/// time within its read budget.
#[tokio::test]
async fn a_collection_that_reads_the_fork_after_its_compaction_keeps_the_object_a_replay_took() {
    let chain = ForkedChain::new().await;
    let rebase = chain.rebase().await;
    let fork_reads = Arc::new(BlockingStore::new(
        chain.plain_store(),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&chain.fork_id)),
        OperationSelector::Any,
    ));
    let rebase_snapshots = Arc::new(BlockingStore::new(
        fork_reads.clone() as SharedStore,
        KeyPredicate::prefix(loonfs_objectstore::keys::snapshot_prefix(&chain.rebase_id)),
        OperationSelector::List,
    ));
    fork_reads.arm();
    rebase_snapshots.block_next();
    // The collection's clock is past the expiry of the replay's snapshot of
    // the fork, 5 minutes after the replay starts.
    let now_ms = chain.clock.now_ms() + 10 * 60_000;
    chain.assert_old_enough_to_collect(now_ms);
    let collection = tokio::spawn({
        let store = rebase_snapshots.clone() as SharedStore;
        let pool_id = chain.pool_id.clone();
        async move {
            loonfs_core::test_support::pool_store(store, &pool_id)
                .gc(
                    None,
                    &loonfs_core::test_support::writer_at("collector", now_ms).clock(),
                )
                .await
        }
    });
    rebase_snapshots.wait_until_blocked().await;
    let replayed = chain
        .replay(&rebase)
        .await
        .expect("join")
        .expect("the replay commit is acknowledged");
    assert_eq!(replayed.conflicts, Vec::new());
    chain.provider.advance(&chain.clock, 6 * 60_000);
    chain.rewrite_g().await;
    chain.assert_the_fork_no_longer_lists_c().await;
    chain
        .writer
        .maintenance()
        .gc(&chain.fork_id)
        .await
        .expect("a collection of the fork");
    fork_reads.release();
    rebase_snapshots.release();
    collection.await.expect("join").expect("pool collection");
    chain.assert_reads_g(&chain.rebase_id).await;
    chain.writer.shutdown().await.expect("shutdown");
}

/// A namespace in which object C was prepared, and 23 hours later T1 bound C
/// as the whole layout of `/g`'s chain, a copy gave `/h` a revision of that
/// chain whose layout lists C, and T2 appended `BIG` bytes to `/g` in place.
/// Every layout that lists C is in the WAL tail, and [`Self::age`] makes C
/// older than the grace window. The writer's store can park the next WAL
/// put.
struct TailObject {
    temp_dir: tempfile::TempDir,
    provider: Arc<ProviderClock>,
    clock: Arc<ManualClock>,
    store: Arc<BlockingStore<MetadataMapStore<MetadataMapStore<LocalFsStore>>>>,
    writer: crate::LoonFs<crate::Writable>,
    namespace_id: NamespaceId,
    namespace: crate::Namespace<crate::Writable>,
    pool_id: loonfs_types::PoolId,
    c_bytes: Vec<u8>,
    /// The key of C, the object at `/g`'s chain's own key.
    c_key: String,
    /// C's provider timestamp.
    stored_at_ms: u64,
}

impl TailObject {
    const HOUR_MS: u64 = 60 * 60 * 1000;

    async fn new() -> Self {
        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = NamespaceId::parse("tail-object").expect("namespace id");
        let provider = Arc::new(ProviderClock::default());
        let store = Arc::new(BlockingStore::new(
            provider.store(LocalFsStore::new(temp_dir.path()).expect("store")),
            KeyPredicate::prefix(wal_prefix(&namespace_id)),
            OperationSelector::Put,
        ));
        let clock = Arc::new(ManualClock::at_system_time());
        let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
            .wall_clock(clock.clone())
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
        let pool_id = current_manifest(store.inner(), &namespace_id)
            .await
            .payload()
            .pool_id
            .clone();
        let content_prefix = loonfs_objectstore::keys::content_prefix(&pool_id);
        let content = || async {
            store
                .inner()
                .list_prefix(&content_prefix)
                .await
                .expect("list content")
        };

        let c_bytes = vec![b'c'; BIG];
        let before = content().await;
        let prepared = namespace.prepare_content(&c_bytes).await.expect("write C");
        let mut written: Vec<_> = content()
            .await
            .into_iter()
            .filter(|key| !before.contains(key))
            .collect();
        assert_eq!(written.len(), 1, "{written:?}");
        let c_key = written.remove(0);
        let stored_at_ms = clock.now_ms();
        provider.pin(std::slice::from_ref(&c_key), stored_at_ms);
        provider.advance(&clock, 23 * Self::HOUR_MS);
        namespace
            .put_file_prepared("/g", prepared)
            .await
            .expect("T1 binds C as /g's chain");
        namespace
            .copy_path("/g", "/h")
            .await
            .expect("copy /g to /h, which keeps the chain");
        namespace
            .append_file("/g", &vec![b'd'; BIG])
            .await
            .expect("T2 appends to /g in place");
        Self {
            temp_dir,
            provider,
            clock,
            store,
            writer,
            namespace_id,
            namespace,
            pool_id,
            c_bytes,
            c_key,
            stored_at_ms,
        }
    }

    /// Moves the clocks an hour on, so C is older than the grace window.
    /// A test calls this after its last acknowledged commit, because the
    /// tail's oldest commit is then past the fold age, and the session starts
    /// a fold after the next commit that it publishes.
    fn age(&self) {
        self.provider.advance(&self.clock, Self::HOUR_MS + 60_000);
    }

    /// Returns a new store handle on the namespace's directory, with no
    /// blocking predicate in front of it.
    fn plain_store(&self) -> SharedStore {
        Arc::new(
            self.provider
                .store(LocalFsStore::new(self.temp_dir.path()).expect("store")),
        )
    }

    /// Folds the WAL tail while a commit unit's WAL put is parked, checks
    /// that the fold's layout of `/g`'s chain no longer lists C, and runs a
    /// pool collection a minute later. Returns whether the collection kept C.
    async fn fold_and_collect(&self) -> bool {
        self.namespace.fold_wal().await.expect("fold the tail");
        let content_id = loonfs_objectstore::layout::content_id_of(&self.c_key).expect("C's chain");
        let layout = loonfs_core::test_support::content_layout(
            self.plain_store(),
            &self.namespace_id,
            &content_id,
        )
        .await
        .expect("the fold's layout of /g's chain");
        assert!(
            !layout
                .extents
                .iter()
                .any(|extent| extent.content_id == content_id
                    && extent.object == loonfs_types::ExtentObject::Whole {}),
            "the fold's layout of /g's chain no longer lists C: {layout:?}"
        );

        let collected_at_ms = self.clock.now_ms() + 60_000;
        assert!(
            collected_at_ms - self.stored_at_ms > loonfs_core::limits::GC_GRACE_WINDOW_MS,
            "C was stored at {}, and the collection runs at {collected_at_ms}",
            self.stored_at_ms
        );
        loonfs_core::test_support::pool_store(self.plain_store(), &self.pool_id)
            .gc(
                None,
                &loonfs_core::test_support::writer_at("collector", collected_at_ms).clock(),
            )
            .await
            .expect("pool collection");
        self.store
            .inner()
            .list_prefix(&loonfs_objectstore::keys::content_prefix(&self.pool_id))
            .await
            .expect("list content")
            .contains(&self.c_key)
    }

    /// Asserts that a fresh reader reads each of `files`, a path and its
    /// expected bytes. `c_kept` says whether the collection kept C.
    async fn assert_reads(&self, files: &[(&str, &[u8])], c_kept: bool) {
        let reader = crate::test_support::fresh_reader(self.plain_store()).await;
        let mut reads = Vec::new();
        let mut all_read = true;
        for &(path, expected) in files {
            let read = reader.namespace(&self.namespace_id).read_file(path).await;
            all_read &= read
                .as_ref()
                .is_ok_and(|file| file.bytes.as_slice() == expected);
            reads.push((
                path,
                read.as_ref()
                    .map(|file| file.bytes.len())
                    .map_err(ToString::to_string),
            ));
        }
        assert!(
            all_read,
            "the collection kept C ({}): {c_kept}, and the fresh reads return {reads:?}",
            self.c_key
        );
    }
}

/// Checks that a pool collection keeps an object that a commit unit in
/// flight lists across a fold. A commit unit is a commit batch, which keeps
/// the engine from its plan through its WAL put.
///
/// In the namespace of [`TailObject`], an hour after T2, an append to `/h`,
/// whose base layout lists C, plans and stops at its WAL put with the engine
/// kept. The session's fold of T1, the copy and T2 then combines C with T2's
/// bytes into a new object by the doubling rule, and writes the chain's new
/// layout row, which lists the new object, next to the tail's rows, which
/// still list C. A pool collection runs, the append is acknowledged, and a
/// fresh reader reads `/h`.
#[tokio::test]
async fn a_collection_keeps_an_object_that_a_commit_unit_in_flight_lists_across_a_fold() {
    let tail = TailObject::new().await;
    tail.age();
    tail.store.block_next();
    let appended = tokio::spawn({
        let namespace = tail.namespace.clone();
        async move { namespace.append_file("/h", b"!").await }
    });
    tail.store.wait_until_blocked().await;
    let c_kept = tail.fold_and_collect().await;

    tail.store.release();
    appended
        .await
        .expect("join")
        .expect("the append to /h is acknowledged");
    let mut expected = tail.c_bytes.clone();
    expected.push(b'!');
    tail.assert_reads(&[("/h", &expected)], c_kept).await;
    tail.writer.shutdown().await.expect("shutdown");
}

/// Checks that a pool collection keeps an object that a copy in flight
/// lists across a fold, when the copy's validation writes the source's
/// unfolded bytes to a new object without C and the fold merges C.
///
/// In the namespace of [`TailObject`], T3 appends `BIG` bytes to `/h`.
/// `/h`'s base is shorter than `/g`'s chain, so T3 starts a new chain whose
/// layout row lists C as a shared base extent, and T3's bytes stay in the
/// WAL tail. An hour later, a copy of `/h` to `/k`, which keeps `/h`'s
/// chain, plans and stops at its WAL put with the engine kept. Its
/// validation writes T3's bytes to a new object V. A write on a request path
/// never copies a chain's shared base bytes, so the copy's layout of the
/// chain lists C and V. The session's fold of T1 to T3 then combines C with
/// T3's bytes into a new object by the doubling rule, and writes the chain's
/// new layout row next to T3's row, which still lists C. A pool collection
/// runs, and the copy is acknowledged. The copy's layout row is as long as
/// the fold's and newer, so it's the chain's greatest, and fresh readers
/// read `/h` and `/k` through C and V.
#[tokio::test]
async fn a_collection_keeps_an_object_that_a_copy_in_flight_lists_across_a_fold() {
    let tail = TailObject::new().await;
    let t3_bytes = vec![b'e'; BIG];
    tail.namespace
        .append_file("/h", &t3_bytes)
        .await
        .expect("T3 appends to /h as a new chain");
    tail.age();
    tail.store.block_next();
    let copied = tokio::spawn({
        let namespace = tail.namespace.clone();
        async move { namespace.copy_path("/h", "/k").await }
    });
    tail.store.wait_until_blocked().await;
    let c_kept = tail.fold_and_collect().await;

    tail.store.release();
    copied
        .await
        .expect("join")
        .expect("the copy of /h to /k is acknowledged");
    let mut expected = tail.c_bytes.clone();
    expected.extend_from_slice(&t3_bytes);
    tail.assert_reads(&[("/h", &expected), ("/k", &expected)], c_kept)
        .await;
    tail.writer.shutdown().await.expect("shutdown");
}
