//! A manifest that the session's runtime publishes while a publication unit
//! has the engine: the position that the next unit plans from follows it.

use super::*;
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;

/// Checks that a fold that the session's runtime publishes while a commit's
/// WAL put is in flight isn't undone when the commit puts its position back:
/// the commit, planned on the manifest that the fold replaced, ends in the
/// tail above the fold's manifest.
#[tokio::test]
async fn a_commit_planned_before_a_fold_is_in_the_tail_above_the_folds_manifest() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
    );
    let writer = context("writer-a");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &writer)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        writer.writer_id.clone(),
    );
    publish_one(&mut engine, &writer, "alpha").await;
    let planned = engine.writer_position().expect("the position after alpha");
    let lane = engine.publication_lane();

    store.block_next();
    let clock = writer.clock();
    let beta = engine.publish_batch_alone(vec![create_dir("beta", "beta")], &clock);
    // The fold publishes in the session's lane, as the session's runtime does
    // while a commit keeps the engine locked.
    let fold = async {
        store.wait_until_blocked().await;
        let folded = crate::test_support::namespace_store(&store, &namespace_id)
            .fold_wal_tail_in_lane(&planned, &lane, &writer.clock())
            .await
            .expect("fold");
        store.release();
        folded
    };
    let (mut beta, folded) = tokio::join!(beta, fold);
    assert_eq!(
        beta.wal_tail.map(|tail| tail.objects),
        Some(1),
        "the tail report describes the position that the engine keeps"
    );
    let beta = beta
        .results
        .pop()
        .expect("one result")
        .expect("beta commits")
        .into_commit();

    // The position that the next unit plans from.
    let position = engine
        .position
        .current
        .take()
        .expect("a position after beta");
    assert_eq!(
        position.read_basis().basis().manifest_no(),
        folded.current.manifest_no(),
        "the commit keeps the fold's move"
    );
    assert_eq!(position.read_basis().head.seq, beta.committed_seq);
    assert_eq!(
        position.read_basis().head.folded_wal_no,
        planned.read_basis().head.wal_no
    );
    assert_eq!(position.wal_tail_objects(), 1);
    assert!(position
        .tail
        .find_commit_receipt(&CommitId::parse("beta").expect("id"))
        .is_some());
}

/// Checks that two publications during one commit's WAL put, a fold and a
/// retention window change over the fold's manifest, move the position that
/// the next unit plans from straight onto the window change's manifest,
/// with the commit as its tail.
#[tokio::test]
async fn two_publications_during_a_put_move_the_position_onto_the_second() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
    );
    let writer = context("writer-a");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &writer)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        writer.writer_id.clone(),
    );
    publish_one(&mut engine, &writer, "alpha").await;
    let planned = engine.writer_position().expect("the position after alpha");
    let lane = engine.publication_lane();

    store.block_next();
    let clock = writer.clock();
    let beta = engine.publish_batch_alone(vec![create_dir("beta", "beta")], &clock);
    // The fold and the window change are publications of the session's lane,
    // which the session's runtime publishes while the commit has the engine.
    let publications = async {
        store.wait_until_blocked().await;
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let folded = namespace
            .fold_wal_tail_in_lane(&planned, &lane, &writer.clock())
            .await
            .expect("fold");
        let changed = namespace.change_retention_window_in_lane(&lane).await;
        store.release();
        (folded.current, changed)
    };
    let (beta, (folded, changed)) = tokio::join!(beta, publications);
    beta.results[0].as_ref().expect("beta commits");
    assert!(changed.manifest_no() > folded.manifest_no());

    let position = engine
        .position
        .current
        .take()
        .expect("a position after beta");
    assert_eq!(
        position.read_basis().basis().manifest_no(),
        changed.manifest_no(),
        "the position moves straight onto the second publication"
    );
    assert_eq!(
        position.read_basis().head.folded_wal_no,
        planned.read_basis().head.wal_no
    );
    assert_eq!(position.wal_tail_objects(), 1);
}

/// A store that answers the next HEAD request for one manifest and then
/// keeps the answer back until the test releases it, so a fold can publish
/// that manifest after a load's successor check found none and before the
/// load returns.
#[derive(Debug)]
struct HeldManifestHead {
    inner: LocalFsStore,
    /// The key whose next HEAD request the store keeps back, if any.
    held_key: std::sync::Mutex<Option<String>>,
    held: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl HeldManifestHead {
    fn new(directory: &tempfile::TempDir) -> Self {
        Self {
            inner: LocalFsStore::new(directory.path()).expect("store"),
            held_key: std::sync::Mutex::default(),
            held: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }

    /// Keeps back the answer to the next HEAD request for manifest
    /// `manifest_no`.
    fn hold_next(&self, namespace_id: &NamespaceId, manifest_no: loonfs_types::ManifestNo) {
        *self.held_key.lock().expect("lock") = Some(
            loonfs_objectstore::keys::metadata_manifest_object(namespace_id, &manifest_no),
        );
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldManifestHead {
    loonfs_test_support::delegate_object_store!(self => self.inner;
        checksum_algorithm,
        identity,
        create_multipart_upload,
        complete_multipart_upload,
        abort_multipart_upload,
        get_with_metadata,
        get,
        put,
        put_streamed,
        put_immutable_verified,
        assemble,
        delete,
        list_entries_from_stream,
        list_child_prefixes,
    );

    async fn head(
        &self,
        key: &str,
    ) -> std::result::Result<
        Option<loonfs_objectstore::ObjectMetadata>,
        loonfs_objectstore::ObjectStoreError,
    > {
        let answer = self.inner.head(key).await;
        let hold = {
            let mut held_key = self.held_key.lock().expect("lock");
            let hold = held_key.as_deref() == Some(key);
            if hold {
                *held_key = None;
            }
            hold
        };
        if hold {
            self.held.notify_one();
            self.release.notified().await;
        }
        answer
    }
}

/// Publishes `beta` through `engine` while `store` keeps back the answer to
/// the HEAD request that [`HeldManifestHead::hold_next`] selected, and
/// meanwhile folds the tail from `released`, the position that the engine
/// released, through `local` as a publication of the session's lane, as the
/// session's runtime does. Returns the fold's manifest.
async fn publish_while_a_fold_publishes(
    engine: &mut NamespaceCommitEngine<&HeldManifestHead>,
    store: &HeldManifestHead,
    local: &LocalFsStore,
    writer: &WriterAt,
    released: &crate::publish::WriterPosition,
) -> Held<LoadedManifest> {
    let namespace_id = engine.namespace.namespace_id.clone();
    let lane = engine.publication_lane();
    let clock = writer.clock();
    let beta = engine.publish_batch_alone(vec![create_dir("beta", "beta")], &clock);
    let fold = async {
        store.held.notified().await;
        // The runtime's fold, a publication of the session's lane that
        // doesn't wait for `engine`.
        let folded = crate::test_support::namespace_store(local, &namespace_id)
            .fold_wal_tail_in_lane(released, &lane, &writer.clock())
            .await
            .expect("fold");
        assert_eq!(folded.response.outcome, crate::FoldWalOutcome::Published);
        store.release.notify_one();
        folded.current
    };
    let (mut beta, folded) = tokio::join!(beta, fold);
    beta.results
        .pop()
        .expect("one result")
        .expect("beta commits");
    folded
}

/// Checks that a fold that publishes while a unit loads the namespace from
/// the store moves the position that the unit then installs, so the
/// session's position is never below a manifest that its runtime published.
///
/// The session has no position, so its next commit loads the namespace. The
/// load's check for a successor of the manifest it loaded finds none, and
/// the fold publishes that successor before the load returns.
#[tokio::test]
async fn a_fold_published_while_a_unit_loads_moves_the_loaded_position() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let store = HeldManifestHead::new(&directory);
    let writer = context("writer-a");
    crate::test_support::NamespaceFixture::new(&local, &namespace_id, &writer)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        writer.writer_id.clone(),
    );
    publish_one(&mut engine, &writer, "alpha").await;
    let released = engine.writer_position().expect("the position after alpha");
    let loaded = released.read_basis().basis().manifest_no();
    engine.invalidate_projection();
    store.hold_next(
        &namespace_id,
        loaded.successor().expect("a next manifest number"),
    );
    let folded =
        publish_while_a_fold_publishes(&mut engine, &store, &local, &writer, &released).await;

    // The position that the next unit plans from.
    let position = engine
        .position
        .current
        .take()
        .expect("a position after beta");
    assert_eq!(
        position.read_basis().basis().manifest_no(),
        folded.manifest_no(),
        "the loaded position moves onto the fold's manifest"
    );
    assert_eq!(position.wal_tail_objects(), 1);
}

/// Brings the engine's position up to the session's newest published
/// manifest, as the runtime's release of the engine does, and drops the
/// replaced position after the unlock.
fn follow_as_the_release_does<S: ObjectStore>(engine: &mut NamespaceCommitEngine<S>) {
    let status = engine.session_status();
    let locked = status.lock();
    let replaced = engine.follow_published(&locked);
    drop(locked);
    drop(replaced);
}

/// Returns a new session of `writer` whose first commit is published, and
/// whose engine keeps the position that the commit left.
async fn session_with_a_kept_position<'a>(
    store: &'a LocalFsStore,
    namespace_id: &NamespaceId,
    writer: &WriterAt,
) -> NamespaceCommitEngine<&'a LocalFsStore> {
    crate::test_support::NamespaceFixture::new(store, namespace_id, writer)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(store, namespace_id),
        writer.writer_id.clone(),
    );
    publish_one(&mut engine, writer, "alpha").await;
    follow_as_the_release_does(&mut engine);
    assert!(
        engine.publication_lane().lock().await.turn().is_some(),
        "the session has its writer epoch"
    );
    engine
}

/// Checks that a snapshot planned outside the lane writes its record on the
/// newer of the manifest it planned from and the session's newest published
/// manifest, whatever the engine keeps: a position that follows that
/// manifest, or no position, and on the planned manifest when another
/// session published above the newest published one.
#[tokio::test]
async fn a_snapshot_planned_outside_the_lane_writes_on_the_newest_published_manifest() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let writer = context("writer-a");
    let mut engine = session_with_a_kept_position(&store, &namespace_id, &writer).await;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let position = engine.writer_position().expect("the position after alpha");
    let planned = namespace
        .load_position_basis(&position)
        .await
        .expect("load the position's manifest")
        .expect("the position's manifest exists");
    // A fold of the session's lane from the position that the engine kept,
    // as the session's runtime folds from the position that the engine
    // released.
    let lane = engine.publication_lane();
    let folded = namespace
        .fold_wal_tail_in_lane(&position, &lane, &writer.clock())
        .await
        .expect("fold")
        .current;
    assert!(folded.manifest_no() > planned.manifest_no());

    let basis_over = |lane: &LaneGuard<'_>| lane.basis_over(planned.clone()).manifest_no();
    assert_eq!(
        engine
            .writer_position()
            .map(|position| position.basis.manifest_no()),
        Some(folded.manifest_no()),
        "the kept position follows the fold"
    );
    assert_eq!(
        basis_over(&lane.lock().await),
        folded.manifest_no(),
        "a position that follows the newest published manifest"
    );
    engine.invalidate_projection();
    assert_eq!(
        basis_over(&lane.lock().await),
        folded.manifest_no(),
        "no position"
    );

    // A second session claims the namespace and publishes, so a snapshot
    // planned from the store plans above what this session recorded, and
    // writes on the manifest it planned from.
    let other = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &writer);
    let other_manifest = other.change_retention_window().await;
    let planned_from_the_store = namespace
        .load_current_basis(crate::test_support::observed_now())
        .await
        .expect("the other session's manifest");
    assert_eq!(
        planned_from_the_store.manifest_no(),
        other_manifest.manifest_no()
    );
    assert!(other_manifest.manifest_no() > folded.manifest_no());
    assert_eq!(
        lane.lock()
            .await
            .basis_over(planned_from_the_store)
            .manifest_no(),
        other_manifest.manifest_no(),
        "a planned manifest above the newest published one"
    );
}

/// Checks that a fenced session takes no turn in its publication lane, and
/// that its engine keeps no position, so no publication of the lane builds
/// on a head that the new writer has moved past, and no read starts from
/// it.
#[tokio::test]
async fn a_fenced_session_leaves_no_position_in_its_lane() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let writer = context("writer-a");
    let mut engine = session_with_a_kept_position(&store, &namespace_id, &writer).await;
    engine
        .position
        .record_session_error(&CoreError::WriterFenced(WriterFence {
            fenced_epoch: WriterEpoch(1),
            active_epoch: WriterEpoch(2),
            active_writer: loonfs_types::format::control::WriterBlock {
                writer_id: loonfs_types::WriterId::parse("writer-b").expect("writer id"),
                acquired_at_ms: 2_000,
            },
        }));
    assert!(
        engine.stored_position().is_some(),
        "the engine stores its position until the follow"
    );
    assert!(
        engine.writer_position().is_none(),
        "a fenced session has no position"
    );
    follow_as_the_release_does(&mut engine);
    assert!(
        engine.publication_lane().lock().await.turn().is_none(),
        "a fenced session takes no turn in its lane"
    );
    assert!(
        engine.stored_position().is_none(),
        "the follow drops the engine's position"
    );
}

/// Checks that a load of the session's position beside a publication of its
/// lane installs a position on the publication's manifest. The load's check
/// for a successor of the manifest it loaded finds none, and the publication
/// records its manifest before the load returns.
#[tokio::test]
async fn a_load_beside_a_lane_publication_installs_a_position_on_its_manifest() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let store = HeldManifestHead::new(&directory);
    let writer = context("writer-a");
    crate::test_support::NamespaceFixture::new(&local, &namespace_id, &writer)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        writer.writer_id.clone(),
    );
    publish_one(&mut engine, &writer, "alpha").await;
    let released = engine.writer_position().expect("the position after alpha");
    let loaded = released.read_basis().basis().manifest_no();
    engine.invalidate_projection();
    store.hold_next(
        &namespace_id,
        loaded.successor().expect("a next manifest number"),
    );
    let lane = engine.publication_lane();
    let publication = async {
        store.held.notified().await;
        let folded = crate::test_support::namespace_store(&local, &namespace_id)
            .fold_wal_tail_in_lane(&released, &lane, &writer.clock())
            .await
            .expect("fold");
        assert_eq!(folded.response.outcome, crate::FoldWalOutcome::Published);
        store.release.notify_one();
        folded.current
    };
    let (load, folded) = tokio::join!(engine.load_position_alone(), publication);
    load.expect("load the position");
    assert_eq!(
        engine
            .position
            .current
            .stored()
            .map(|position| position.read_basis().basis().manifest_no()),
        Some(folded.manifest_no()),
        "the installed position is on the publication's manifest"
    );
}
