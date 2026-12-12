//! A retention advance's two folds: an ordinary fold while commits continue,
//! and a pause of the commit queue for the fold of what arrived and the
//! manifest that raises the floor.

use super::deletion::{
    commit_now, fold_the_tail, is_commit_put, newest_manifest, seeded_publisher,
    wait_until_the_lane_is_kept,
};
use super::write_stop_wait::wait_until;
use super::*;
use loonfs_types::format::manifest::NamespaceManifestPayload;
use loonfs_types::{DeleteDirectoryBehavior, FilesystemEvent, InodeId, ManifestNo};

/// A store that parks a retention advance's ordinary fold at the put of its
/// manifest, whose head is 1, and its fold of what arrived at the put of its
/// manifest, whose head is 2, each once the test arms it.
type TwoFoldStore = BlockingStore<BlockingStore<LocalFsStore>>;

fn two_fold_store(root: &Path) -> Arc<TwoFoldStore> {
    Arc::new(BlockingStore::matching(
        BlockingStore::matching(LocalFsStore::new(root).expect("store"), |operation| {
            is_fold_at(operation, CommitSeq(2))
        }),
        |operation| is_fold_at(operation, CommitSeq(1)),
    ))
}

/// Yields many times, so a task that could run would run.
async fn let_the_worker_run() {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
}

fn spawn_advance(
    publisher: &NamespacePublisher,
    target: CommitSeq,
) -> JoinHandle<crate::Result<CommitSeq>> {
    let publisher = publisher.clone();
    tokio::spawn(async move {
        let planned = publisher
            .context
            .runtime_core
            .namespace_store(&publisher.namespace_id)
            .load_current_manifest()
            .await?;
        publisher.advance_retention_floor(&planned, target).await
    })
}

/// Bounded: a stranded advance is a hang, and a hang must fail the test.
async fn settle_advance(
    handle: JoinHandle<crate::Result<CommitSeq>>,
    label: &str,
) -> crate::Result<CommitSeq> {
    bounded(Duration::from_secs(10), handle)
        .await
        .unwrap_or_else(|_| panic!("{label} must settle, not hang"))
        .unwrap_or_else(|err| panic!("{label} task failed: {err}"))
}

/// Whether `operation` is the put of a manifest whose floor is `floor`.
fn is_manifest_put_with_floor(operation: &OperationContext<'_>, floor: CommitSeq) -> bool {
    matches!(operation.kind(), OperationKind::Put { bytes, mode: PutMode::CreateIfAbsent }
        if loonfs_types::format::manifest::decode_namespace_manifest_json(bytes)
            .is_ok_and(|manifest| manifest.payload().retention_floor_seq == floor))
}

/// Returns the payload of manifest `manifest_no` of the namespace.
async fn manifest_at<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    manifest_no: ManifestNo,
) -> NamespaceManifestPayload {
    let bytes = store
        .get(
            &loonfs_objectstore::keys::metadata_manifest_object(namespace_id, &manifest_no),
            None,
        )
        .await
        .expect("read the manifest")
        .expect("the manifest exists");
    loonfs_types::format::manifest::decode_namespace_manifest_json(&bytes)
        .expect("decode the manifest")
        .payload()
        .clone()
}

/// Creates `/{name}` and deletes it, and returns the deleted directory with
/// the deletion's sequence.
async fn create_and_delete(publisher: &NamespacePublisher, name: &str) -> (InodeId, CommitSeq) {
    commit_now(publisher, name).await;
    let namespace_id = publisher.namespace_id.clone();
    let deleted = recv_commit(
        admit_commit(
            publisher,
            &namespace_id,
            CommitIntent::single(
                CommitId::parse(format!("delete-{name}")).expect("commit id"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::DeletePath {
                    path: AbsolutePath::parse(format!("/{name}")).expect("path"),
                    behavior: DeleteDirectoryBehavior::Recursive,
                    expected_inode_id: None,
                },
            ),
        ),
        "the deletion",
    )
    .await;
    let inode_id = deleted
        .events
        .iter()
        .find_map(|event| match event {
            FilesystemEvent::Deleted { inode_id, .. } => Some(*inode_id),
            _ => None,
        })
        .expect("the delete reports its deletion");
    (inode_id, deleted.committed_seq)
}

/// Admits a restore of the deletion of `inode_id` at `deletion_seq`.
fn admit_restore(
    publisher: &NamespacePublisher,
    commit_id: &str,
    inode_id: InodeId,
    deletion_seq: CommitSeq,
) -> oneshot::Receiver<crate::Result<Commit>> {
    let namespace_id = publisher.namespace_id.clone();
    admit_commit(
        publisher,
        &namespace_id,
        CommitIntent::single(
            CommitId::parse(commit_id).expect("commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::RestoreDeleted {
                inode_id,
                deletion_seq,
                destination: loonfs_types::options::RestoreDeletedDestination::Recorded,
            },
        ),
    )
}

/// Checks that an advance publishes its floor in its own manifest, with the
/// fold of what arrived, and pauses commits only for that fold: a commit is acknowledged
/// while the ordinary fold waits at its put, whose manifest keeps the old
/// floor, and a commit sent while the manifest with the floor waits at its
/// put is acknowledged only after it, above the manifest that folds the
/// first commit and records the floor.
#[tokio::test]
async fn an_advance_publishes_the_floor_with_the_fold_of_what_arrived() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = two_fold_store(directory.path());
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;

    store.block_next();
    store.inner().block_next();
    let advance = spawn_advance(&publisher, CommitSeq(1));
    store.wait_until_blocked().await;
    assert_eq!(
        commit_now(&publisher, "during-the-fold")
            .await
            .committed_seq,
        CommitSeq(2),
        "a commit is acknowledged during the ordinary fold"
    );
    store.release();

    store.inner().wait_until_blocked().await;
    let mut paused = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("during-the-pause", "during-the-pause"),
    );
    let_the_worker_run().await;
    assert_matches!(
        paused.try_recv(),
        Err(oneshot::error::TryRecvError::Empty),
        "no commit is acknowledged while the advance's fold of what arrived runs"
    );
    store.inner().release();

    assert_eq!(
        settle_advance(advance, "the advance")
            .await
            .expect("the advance"),
        CommitSeq(1)
    );
    assert_eq!(
        paused
            .await
            .expect("the paused commit's answer")
            .expect("a commit queued at the pause")
            .committed_seq,
        CommitSeq(3)
    );
    let floor = newest_manifest(store.as_ref(), &namespace_id).await;
    assert_eq!(floor.retention_floor_seq, CommitSeq(1));
    assert_eq!(floor.head_seq, CommitSeq(2));
    let fold = manifest_at(
        store.as_ref(),
        &namespace_id,
        ManifestNo(floor.manifest_no.0 - 1),
    )
    .await;
    assert_eq!(fold.head_seq, CommitSeq(1));
    assert_eq!(fold.retention_floor_seq, CommitSeq(0));
}

/// Checks that the advance's pause waits for the restore whose WAL put is in
/// flight, which was validated against the old floor, so the manifest that
/// records the floor folds the restore.
#[tokio::test]
async fn a_restore_in_flight_at_the_pause_is_folded_below_the_floor_manifest() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = Arc::new(BlockingStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        is_commit_put,
    ));
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    let (gone, deletion_seq) = create_and_delete(&publisher, "gone").await;
    fold_the_tail(&publisher).await;

    store.block_next();
    let in_flight = admit_restore(&publisher, "restore-in-flight", gone, deletion_seq);
    store.wait_until_blocked().await;
    let advance = spawn_advance(&publisher, deletion_seq);
    wait_until_the_lane_is_kept(&publisher).await;
    store.release();

    let restored = recv_commit(in_flight, "the restore in flight").await;
    assert_eq!(
        settle_advance(advance, "the advance")
            .await
            .expect("the advance"),
        deletion_seq
    );
    let floor = newest_manifest(store.as_ref(), &namespace_id).await;
    assert_eq!(floor.retention_floor_seq, deletion_seq);
    assert_eq!(
        floor.head_seq, restored.committed_seq,
        "the advance's manifest folds the restore"
    );
}

/// Checks that a restore sent while the manifest that raises the floor waits
/// at its put is validated at its turn against the new floor, so a restore
/// of a deletion that the floor expired returns `not_deleted`.
#[tokio::test]
async fn a_restore_queued_behind_the_pause_is_validated_against_the_new_floor() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = Arc::new(BlockingStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        |operation| is_manifest_put_with_floor(operation, CommitSeq(3)),
    ));
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    let (gone, deletion_seq) = create_and_delete(&publisher, "gone").await;
    assert_eq!(deletion_seq, CommitSeq(3));
    fold_the_tail(&publisher).await;

    store.block_next();
    let advance = spawn_advance(&publisher, deletion_seq);
    store.wait_until_blocked().await;
    let queued = admit_restore(&publisher, "restore-queued", gone, deletion_seq);
    let_the_worker_run().await;
    store.release();

    assert_eq!(
        settle_advance(advance, "the advance")
            .await
            .expect("the advance"),
        deletion_seq
    );
    let refused = queued
        .await
        .expect("the queued restore's answer")
        .expect_err("a restore of a deletion that the floor expired");
    assert_eq!(refused.code(), ErrorCode::NotDeleted, "{refused:?}");
}

/// Checks that an advance whose ordinary fold fails returns the fold's error
/// and leaves the floor where it was.
#[tokio::test]
async fn a_failed_first_fold_leaves_the_floor_where_it_was() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = Arc::new(FailStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        |operation| {
            operation.key().contains("/segments/")
                && matches!(operation.kind(), OperationKind::Put { .. })
        },
        InjectedError::PermissionDenied("segment puts refused".to_owned()),
    ));
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;

    store.fail_all();
    settle_advance(spawn_advance(&publisher, CommitSeq(1)), "the advance")
        .await
        .expect_err("the ordinary fold can't write its segments");
    store.clear();
    let newest = newest_manifest(store.as_ref(), &namespace_id).await;
    assert_eq!(newest.retention_floor_seq, CommitSeq(0));
    assert_eq!(newest.head_seq, CommitSeq(0), "nothing was folded");
    assert_eq!(
        commit_now(&publisher, "after").await.committed_seq,
        CommitSeq(2)
    );
}

/// Checks that an advance whose session loses its writer epoch before the
/// pause returns `writer_session_closed` and publishes nothing. The advance
/// waits for the fold lock while a commit's put is written but its answer
/// is lost, which ends the session. The same commit, sent again, opens a new
/// session, which claims and finds the commit's receipt. The advance then
/// returns `writer_session_closed`, the newest manifest is still the new
/// session's claim, and an advance of the new session publishes the floor
/// under the claim's epoch.
#[tokio::test]
async fn an_advance_whose_session_loses_its_epoch_before_the_pause_returns_writer_session_closed() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = Arc::new(
        FailStore::matching(
            LocalFsStore::new(directory.path()).expect("store"),
            is_commit_put,
            InjectedError::Transport("lost WAL put acknowledgement".to_owned()),
        )
        .apply_then_fail(),
    );
    let (runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    let epoch_before = newest_manifest(store.as_ref(), &namespace_id)
        .await
        .writer_epoch;

    let fold_lock = publisher.turns.fold.lock().await;
    let advance = spawn_advance(&publisher, CommitSeq(1));
    let_the_worker_run().await;
    store.fail_next(1);
    let (sent_again, reopened) =
        commit_again_after_an_unknown_outcome(&runtime._writer, &publisher, "lost-answer").await;
    assert_eq!(
        sent_again.committed_seq,
        CommitSeq(2),
        "the commit sent again finds its receipt"
    );
    let claim = newest_manifest(store.as_ref(), &namespace_id).await;
    assert!(claim.writer_epoch > epoch_before, "the new session claimed");
    drop(fold_lock);

    let refused = settle_advance(advance, "the advance")
        .await
        .expect_err("the advance of the ended session");
    assert_eq!(refused.code(), ErrorCode::WriterSessionClosed);
    assert_eq!(
        newest_manifest(store.as_ref(), &namespace_id).await,
        claim,
        "the advance publishes nothing"
    );
    assert_eq!(
        settle_advance(
            spawn_advance(&reopened.session().publisher, CommitSeq(1)),
            "the new session's advance"
        )
        .await
        .expect("the new session's advance"),
        CommitSeq(1)
    );
    let floor = newest_manifest(store.as_ref(), &namespace_id).await;
    assert_eq!(floor.retention_floor_seq, CommitSeq(1));
    assert_eq!(floor.head_seq, CommitSeq(2));
    assert_eq!(
        floor.writer_epoch, claim.writer_epoch,
        "the new session's advance publishes under its claim's epoch"
    );
}

/// Checks that an advance whose session loses its writer epoch at the pause
/// returns `writer_session_closed` and publishes nothing. The commit whose
/// put was in flight at the pause was written but its answer was lost,
/// which ends the session. A new session claims at its open, and its claim's
/// discovery finds the written commit, so its advance publishes the floor
/// in a manifest that folds that commit, and the commit sent again finds
/// its receipt.
#[tokio::test]
async fn an_advance_whose_session_loses_its_epoch_at_the_pause_returns_writer_session_closed() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = Arc::new(BlockingStore::matching(
        FailStore::matching(
            LocalFsStore::new(directory.path()).expect("store"),
            is_commit_put,
            InjectedError::Transport("lost WAL put acknowledgement".to_owned()),
        )
        .apply_then_fail(),
        is_commit_put,
    ));
    let (runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    fold_the_tail(&publisher).await;
    let before = newest_manifest(store.as_ref(), &namespace_id).await;

    store.block_next();
    store.inner().fail_next(1);
    let lost = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("lost-answer", "lost-answer"),
    );
    store.wait_until_blocked().await;
    let advance = spawn_advance(&publisher, CommitSeq(1));
    wait_until_the_lane_is_kept(&publisher).await;
    store.release();

    let refused = settle_advance(advance, "the advance")
        .await
        .expect_err("the advance of the ended session");
    assert_eq!(refused.code(), ErrorCode::WriterSessionClosed);
    assert_eq!(
        newest_manifest(store.as_ref(), &namespace_id).await,
        before,
        "the advance publishes nothing"
    );
    recv_unknown_outcome(lost, "lost-answer").await;

    let reopened = runtime
        ._writer
        .open_namespace(&namespace_id)
        .await
        .expect("open a new session");
    let publisher = &reopened.session().publisher;
    assert_eq!(
        settle_advance(
            spawn_advance(publisher, CommitSeq(1)),
            "the new session's advance"
        )
        .await
        .expect("the new session's advance"),
        CommitSeq(1)
    );
    let floor = newest_manifest(store.as_ref(), &namespace_id).await;
    assert!(
        floor.writer_epoch > before.writer_epoch,
        "the new session claimed a new writer epoch"
    );
    assert_eq!(floor.retention_floor_seq, CommitSeq(1));
    assert_eq!(
        floor.head_seq,
        CommitSeq(2),
        "the claim's discovery found the written commit"
    );
    assert_eq!(
        commit_now(publisher, "lost-answer").await.committed_seq,
        CommitSeq(2),
        "the commit sent again finds its receipt"
    );
}

/// Checks that an advance with nothing to fold still publishes its floor:
/// one manifest put, no WAL put, and a manifest with the head and the
/// folded WAL number of the one before it.
#[tokio::test]
async fn an_advance_with_nothing_to_fold_still_publishes_its_floor() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    fold_the_tail(&publisher).await;
    let before = newest_manifest(store.as_ref(), &namespace_id).await;

    store.reset();
    assert_eq!(
        settle_advance(spawn_advance(&publisher, CommitSeq(1)), "the advance")
            .await
            .expect("the advance"),
        CommitSeq(1)
    );
    let puts = store
        .take()
        .into_iter()
        .filter_map(|operation| match operation {
            loonfs_test_support::stores::RecordedOperation::Put { key, .. } => Some(key),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        puts,
        [loonfs_objectstore::keys::metadata_manifest_object(
            &namespace_id,
            &ManifestNo(before.manifest_no.0 + 1)
        )],
        "the advance puts one manifest and no WAL object"
    );
    let floor = newest_manifest(store.as_ref(), &namespace_id).await;
    assert_eq!(floor.retention_floor_seq, CommitSeq(1));
    assert_eq!(floor.head_seq, before.head_seq);
    assert_eq!(floor.folded_wal_no, before.folded_wal_no);
    assert_eq!(floor.runs, before.runs);
}

/// Checks that two advances at once take turns at the fold lock: the second
/// waits while the first folds, then folds from the manifest that the first
/// published, and publishes nothing.
#[tokio::test]
async fn two_advances_at_once_take_turns_and_the_second_publishes_nothing() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = Arc::new(BlockingStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        |operation| is_fold_at(operation, CommitSeq(1)),
    ));
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    let before = newest_manifest(store.as_ref(), &namespace_id).await;

    store.block_next();
    let first = spawn_advance(&publisher, CommitSeq(1));
    store.wait_until_blocked().await;
    let second = spawn_advance(&publisher, CommitSeq(1));
    let_the_worker_run().await;
    store.release();

    for (advance, label) in [(first, "the first advance"), (second, "the second advance")] {
        assert_eq!(
            settle_advance(advance, label).await.expect("an advance"),
            CommitSeq(1)
        );
    }
    let newest = newest_manifest(store.as_ref(), &namespace_id).await;
    assert_eq!(newest.retention_floor_seq, CommitSeq(1));
    assert_eq!(
        newest.manifest_no.0,
        before.manifest_no.0 + 2,
        "the first advance's fold and floor, and nothing from the second"
    );
}

/// Whether `operation` is a HEAD of a metadata segment, as an advance's
/// check of its planned manifest's segments sends.
fn is_segment_head(operation: &OperationContext<'_>) -> bool {
    operation.key().contains("/segments/") && matches!(operation.kind(), OperationKind::Head)
}

/// A store that records every request and parks the next segment HEAD once
/// the test arms it.
fn segment_check_store(root: &Path) -> Arc<RecordingStore<BlockingStore<LocalFsStore>>> {
    Arc::new(RecordingStore::new(
        BlockingStore::matching(LocalFsStore::new(root).expect("store"), is_segment_head),
        KeyPredicate::any(),
    ))
}

/// Returns the keys of the segment HEADs that `store` recorded.
fn segment_heads(store: &RecordingStore<BlockingStore<LocalFsStore>>) -> Vec<String> {
    store
        .snapshot()
        .into_iter()
        .filter_map(|operation| match operation {
            loonfs_test_support::stores::RecordedOperation::Head { key }
                if key.contains("/segments/") =>
            {
                Some(key)
            }
            _ => None,
        })
        .collect()
}

/// Checks that two advances of one namespace check its segments one at a
/// time: while the first advance waits at a segment HEAD, the second sends
/// no segment request, and once the first has published the floor, the
/// second finds the floor at its target and sends none at all. A later
/// advance toward the reached target sends only the session's check of its
/// position, and reads the floor without a load.
#[tokio::test]
async fn a_second_advance_checks_no_segment_after_the_first_reached_its_target() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = segment_check_store(directory.path());
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    fold_the_tail(&publisher).await;
    let segments = newest_manifest(store.as_ref(), &namespace_id)
        .await
        .runs
        .iter()
        .map(|run| run.segments.len())
        .sum::<usize>();

    store.reset();
    store.inner().block_next();
    let first = spawn_advance(&publisher, CommitSeq(1));
    store.inner().wait_until_blocked().await;
    // The first advance checks its segments concurrently, so its HEADs other
    // than the blocked one finish on their own time and are recorded once
    // they return.
    wait_until(
        || segment_heads(&store).len() == segments - 1,
        "the first advance's other segment checks return",
    )
    .await;
    let first_check = segment_heads(&store);
    let second = spawn_advance(&publisher, CommitSeq(1));
    let_the_worker_run().await;
    assert_eq!(
        segment_heads(&store),
        first_check,
        "the second advance sends no segment request while the first checks"
    );
    store.inner().release();

    for (advance, label) in [(first, "the first advance"), (second, "the second advance")] {
        assert_eq!(
            settle_advance(advance, label).await.expect("an advance"),
            CommitSeq(1)
        );
    }
    let heads = segment_heads(&store);
    let distinct = heads.iter().collect::<std::collections::BTreeSet<_>>();
    assert!(!heads.is_empty());
    assert_eq!(
        heads.len(),
        distinct.len(),
        "each segment is checked once, by the first advance: {heads:?}"
    );

    // Another advance toward the reached target reads the floor from the
    // session's newest published manifest, which is in memory, so its only
    // requests are the session's check of its position before it returns
    // the floor: one HEAD of the next manifest and one read of the boundary.
    let planned = publisher
        .context
        .runtime_core
        .namespace_store(&publisher.namespace_id)
        .load_current_manifest()
        .await
        .expect("the planned manifest");
    store.reset();
    assert_eq!(
        publisher
            .advance_retention_floor(&planned, CommitSeq(1))
            .await
            .expect("an advance whose target the floor reached"),
        CommitSeq(1)
    );
    let requests = store.take();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(
        matches!(
            &requests[0],
            loonfs_test_support::stores::RecordedOperation::Head { key }
                if key.contains("/manifests/")
        ),
        "{requests:?}"
    );
    assert!(
        matches!(
            &requests[1],
            loonfs_test_support::stores::RecordedOperation::GetWithMetadata { key, .. }
                if key.ends_with("/boundary.json")
        ),
        "{requests:?}"
    );
}

/// Checks that a commit is acknowledged while an advance's segment check
/// waits, because the check takes neither the lane nor the commit queue.
#[tokio::test]
async fn an_advances_segment_check_doesnt_delay_a_commit() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = segment_check_store(directory.path());
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    fold_the_tail(&publisher).await;

    store.inner().block_next();
    let advance = spawn_advance(&publisher, CommitSeq(1));
    store.inner().wait_until_blocked().await;
    assert_eq!(
        commit_now(&publisher, "during-the-check")
            .await
            .committed_seq,
        CommitSeq(2)
    );
    store.inner().release();
    assert_eq!(
        settle_advance(advance, "the advance")
            .await
            .expect("the advance"),
        CommitSeq(1)
    );
}

/// Checks that a fold of the namespace waits for an advance's segment
/// check, which runs under the fold lock.
#[tokio::test]
async fn a_fold_waits_for_an_advances_segment_check() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = segment_check_store(directory.path());
    let (_runtime, publisher) = seeded_publisher(store.clone() as SharedStore, &namespace_id).await;
    fold_the_tail(&publisher).await;

    store.inner().block_next();
    let advance = spawn_advance(&publisher, CommitSeq(1));
    store.inner().wait_until_blocked().await;
    let mut fold = tokio::spawn({
        let publisher = publisher.clone();
        async move {
            publisher
                .fold(FoldWhen::Always, WhenStopped::Continue)
                .await
                .map(drop)
        }
    });
    assert_matches!(
        bounded(Duration::from_millis(200), &mut fold).await,
        Err(_),
        "the fold waits for the check"
    );
    store.inner().release();
    assert_eq!(
        settle_advance(advance, "the advance")
            .await
            .expect("the advance"),
        CommitSeq(1)
    );
    bounded(Duration::from_secs(10), fold)
        .await
        .expect("the fold settles")
        .expect("join the fold")
        .expect("the fold");
}
