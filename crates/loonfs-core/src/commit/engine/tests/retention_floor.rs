//! Validation of restores of deleted items against the retention floor of a
//! writer session's position, around a retention advance that the session
//! makes itself.

use super::*;
use loonfs_types::FilesystemEvent;
use loonfs_types::{AbsolutePath, DeleteDirectoryBehavior, InodeId};

fn operation(commit_id: &str, operation: FilesystemOperation) -> CommitCandidate {
    CommitCandidate::new(CommitIntent::single(
        CommitId::parse(commit_id).expect("commit id"),
        loonfs_test_support::test_actor(),
        None,
        operation,
    ))
}

fn path(absolute_path: &str) -> AbsolutePath {
    AbsolutePath::parse(absolute_path).expect("path")
}

fn restore_deleted(commit_id: &str, inode_id: InodeId, deletion_seq: CommitSeq) -> CommitCandidate {
    operation(
        commit_id,
        FilesystemOperation::RestoreDeleted {
            inode_id,
            deletion_seq,
            destination: loonfs_types::options::RestoreDeletedDestination::Recorded,
        },
    )
}

async fn publish<S: ObjectStore>(
    engine: &mut NamespaceCommitEngine<S>,
    candidate: CommitCandidate,
) -> Result<Commit> {
    engine
        .publish_batch_alone([candidate], &context("writer").clock())
        .await
        .results
        .pop()
        .expect("one result")
}

/// Creates and deletes `/name`, and returns the deleted root and the
/// deletion's sequence.
async fn delete<S: ObjectStore>(
    engine: &mut NamespaceCommitEngine<S>,
    name: &str,
) -> (InodeId, CommitSeq) {
    publish(
        engine,
        operation(
            &format!("create-{name}"),
            FilesystemOperation::CreateDirectory {
                path: path(&format!("/{name}")),
                parents: false,
            },
        ),
    )
    .await
    .expect("create directory");
    let deleted = publish(
        engine,
        operation(
            &format!("delete-{name}"),
            FilesystemOperation::DeletePath {
                path: path(&format!("/{name}")),
                behavior: DeleteDirectoryBehavior::Recursive,
                expected_inode_id: None,
            },
        ),
    )
    .await
    .expect("delete directory");
    let inode_id = deleted
        .events
        .iter()
        .find_map(|event| match event {
            FilesystemEvent::Deleted { inode_id, .. } => Some(*inode_id),
            _ => None,
        })
        .expect("a delete reports its deletion");
    (inode_id, deleted.committed_seq)
}

/// Checks that a session's own advance orders the session's restores around
/// the new floor. The advance raises the session's floor and folds, which
/// publishes a manifest with the new floor that the position follows, so a restore of a
/// deletion at the new floor returns `not_deleted`, and one above it
/// succeeds. The manifest with the floor contains the restore made before
/// the advance, the advance writes no WAL object, and the session acquires no
/// epoch for it.
#[tokio::test]
async fn a_sessions_advance_orders_its_restores_around_the_floor() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("restore-floor").expect("valid namespace id");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context("writer"))
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context("writer").writer_id,
    );
    let (restored, restored_seq) = delete(&mut engine, "restored").await;
    let (expired, expired_seq) = delete(&mut engine, "expired").await;
    let restored_commit = publish(
        &mut engine,
        restore_deleted("restore-before", restored, restored_seq),
    )
    .await
    .expect("a restore before the advance");
    let before = engine.writer_position().expect("a position");
    let planned = engine
        .namespace
        .load_current_manifest()
        .await
        .expect("the planned manifest");

    let report = engine
        .advance_retention_floor_alone(&planned, expired_seq)
        .await
        .expect("advance the floor");
    let after = engine.writer_position().expect("the position moves");
    assert_eq!(report.value, expired_seq);
    assert_eq!(report.basis, UnitBasis::Store, "the advance publishes");
    let floor = engine
        .session_status()
        .recorded()
        .expect("the manifest with the floor");
    assert_eq!(floor.manifest().payload().retention_floor_seq, expired_seq);
    assert!(floor.manifest().manifest().head_seq >= restored_commit.committed_seq);
    assert_eq!(
        after.read_basis().head.wal_no,
        before.read_basis().head.wal_no,
        "the advance writes no WAL object"
    );
    assert_eq!(after.read_basis().head.seq, before.read_basis().head.seq);
    assert_eq!(
        after.read_basis().basis().manifest_no(),
        floor.manifest().manifest().manifest_no,
        "the position's floor is the floor of the manifest that it moved onto"
    );
    assert_eq!(
        after.read_basis().head.writer_epoch,
        before.read_basis().head.writer_epoch,
        "the advance acquires no epoch"
    );

    let error = publish(
        &mut engine,
        restore_deleted("restore-expired", expired, expired_seq),
    )
    .await
    .expect_err("a restore at the new floor");
    assert_eq!(error.code(), ErrorCode::NotDeleted, "{error:?}");
    let (above, above_seq) = delete(&mut engine, "above").await;
    publish(
        &mut engine,
        restore_deleted("restore-above", above, above_seq),
    )
    .await
    .expect("a restore above the new floor");
}

/// Checks that an advance publishes its floor in the manifest of its fold,
/// which folds the tail, and puts no WAL object: one manifest after the
/// planned one, with the tail's head and the new floor.
#[tokio::test]
async fn an_advance_publishes_its_floor_with_its_fold_and_puts_no_wal_object() {
    let temp_dir = tempdir().expect("tempdir");
    let store = RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    );
    let namespace_id = NamespaceId::parse("session-floor").expect("valid namespace id");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context("writer"))
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context("writer").writer_id,
    );
    let (_, deletion_seq) = delete(&mut engine, "expired").await;
    let planned = engine
        .namespace
        .load_current_manifest()
        .await
        .expect("the planned manifest");
    store.reset();
    let report = engine
        .advance_retention_floor_alone(&planned, deletion_seq)
        .await
        .expect("advance the floor");
    let operations = store.take();
    assert!(
        !operations
            .iter()
            .any(|operation| is_wal_put(operation, &namespace_id)),
        "{operations:?}"
    );
    assert_eq!(report.basis, UnitBasis::Store, "the advance publishes");
    let floor = engine
        .session_status()
        .recorded()
        .expect("the manifest with the floor");
    let floor = floor.manifest().payload();
    assert_eq!(floor.manifest_no.0, planned.payload().manifest_no.0 + 1);
    assert_eq!(floor.retention_floor_seq, deletion_seq);
    assert_eq!(floor.head_seq, deletion_seq, "the fold folds the tail");
}

/// Checks the floor that a session validates against before its fold
/// publishes it: a restore of a deletion at the raised floor returns
/// `not_deleted`, a new reader still reads the old floor, and a new session
/// of the writer starts from the published floor, so the same restore
/// succeeds there.
#[tokio::test]
async fn a_raised_floor_refuses_restores_before_a_fold_publishes_it() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("raised-floor").expect("valid namespace id");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context("writer"))
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context("writer").writer_id,
    );
    let (expired, expired_seq) = delete(&mut engine, "expired").await;
    engine
        .raise_retention_floor(expired_seq)
        .await
        .expect("raise the session's floor");

    let error = publish(
        &mut engine,
        restore_deleted("restore-expired", expired, expired_seq),
    )
    .await
    .expect_err("a restore at the raised floor");
    assert_eq!(error.code(), ErrorCode::NotDeleted, "{error:?}");
    let reader = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("a new reader opens the namespace");
    assert_eq!(
        reader.current_manifest().retention_floor_seq(),
        CommitSeq(0),
        "a reader doesn't see the session's floor"
    );

    let mut next = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context("writer").writer_id,
    );
    publish(
        &mut next,
        restore_deleted("restore-expired", expired, expired_seq),
    )
    .await
    .expect("a new session validates against the published floor");
}

/// Checks that an advance of a session without its writer epoch acquires it
/// first and publishes the floor in a manifest of the new epoch, and that a
/// session that the claim displaced publishes nothing: its fold's put
/// collides with the claim's manifests, and the advance returns
/// `writer_fenced`.
#[tokio::test]
async fn an_advance_acquires_first_or_returns_writer_fenced() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("fenced-floor").expect("valid namespace id");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context("writer"))
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context("writer").writer_id,
    );
    let (_, first_seq) = delete(&mut engine, "first").await;
    let (_, second_seq) = delete(&mut engine, "second").await;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let planned = namespace.load_current_manifest().await.expect("planned");

    // A new session of the same writer has no epoch, so it acquires first.
    let mut acquiring = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context("writer").writer_id,
    );
    let epoch_before = namespace
        .load_read_state()
        .await
        .expect("head")
        .writer_epoch;
    let report = acquiring
        .advance_retention_floor_alone(&planned, first_seq)
        .await
        .expect("the acquiring session's advance");
    assert_eq!(report.value, first_seq);
    let current = namespace.load_current_manifest().await.expect("current");
    assert_eq!(
        current.payload().writer_epoch.0,
        epoch_before.0 + 1,
        "the session acquires"
    );
    assert_eq!(
        current.payload().retention_floor_seq,
        first_seq,
        "the newest manifest records the floor"
    );
    assert_eq!(
        namespace
            .load_read_anchor(crate::test_support::observed_now())
            .await
            .expect("head")
            .current_manifest()
            .retention_floor_seq(),
        first_seq,
        "the head's floor is the target"
    );

    // The first session was displaced by that claim. Its fold's put collides
    // with a manifest of the claim's epoch.
    let fenced = engine
        .advance_retention_floor_alone(&planned, second_seq)
        .await
        .expect_err("a displaced session's advance");
    assert_matches!(fenced, CoreError::WriterFenced(_));
    assert_eq!(
        namespace
            .load_current_manifest()
            .await
            .expect("current")
            .payload()
            .manifest_no,
        current.payload().manifest_no,
        "the displaced session publishes nothing"
    );
}

/// Checks that an advance whose target is above the head returns
/// `invalid_request` and writes nothing, so a new reader opens the namespace
/// and reads the old floor, and that a target equal to the head is accepted
/// and the namespace stays readable.
#[tokio::test]
async fn an_advance_above_the_head_is_refused_and_one_at_the_head_is_accepted() {
    let temp_dir = tempdir().expect("tempdir");
    let store = RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    );
    let namespace_id = NamespaceId::parse("above-head").expect("valid namespace id");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context("writer"))
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context("writer").writer_id,
    );
    let (_, head_seq) = delete(&mut engine, "gone").await;
    engine.fold().await.expect("fold the tail");
    let planned = engine
        .namespace
        .load_current_manifest()
        .await
        .expect("the planned manifest");

    store.reset();
    let above = CommitSeq(head_seq.0 + 100);
    let error = engine
        .advance_retention_floor_alone(&planned, above)
        .await
        .expect_err("a target above the head");
    assert_matches!(
        error,
        CoreError::InvalidRetentionTarget { target, head_seq: head }
            if target == above && head == head_seq
    );
    assert_eq!(error.code(), ErrorCode::InvalidRequest);
    assert!(
        !store
            .take()
            .iter()
            .any(|operation| matches!(operation, RecordedOperation::Put { .. })),
        "the refused advance puts nothing"
    );
    let reader = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("a new reader opens the namespace");
    assert_eq!(
        reader.current_manifest().retention_floor_seq(),
        CommitSeq(0)
    );

    let report = engine
        .advance_retention_floor_alone(&planned, head_seq)
        .await
        .expect("a target at the head");
    assert_eq!(report.value, head_seq);
    let reader = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("a new reader opens the namespace");
    assert_eq!(reader.current_manifest().retention_floor_seq(), head_seq);
}

/// Checks that the advance's manifest has the higher of the old floor and
/// the target: an advance toward a target below the floor, with a commit
/// that arrived after the first advance, publishes the fold of that commit
/// with the old floor.
#[tokio::test]
async fn the_floor_is_the_higher_of_the_old_floor_and_the_target() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("higher-floor").expect("valid namespace id");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context("writer"))
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context("writer").writer_id,
    );
    let (_, old_floor) = delete(&mut engine, "first").await;
    let planned = engine
        .namespace
        .load_current_manifest()
        .await
        .expect("the planned manifest");
    engine
        .advance_retention_floor_alone(&planned, old_floor)
        .await
        .expect("the first advance");
    let (_, arrived) = delete(&mut engine, "arrived").await;
    let planned = engine
        .namespace
        .load_current_manifest()
        .await
        .expect("the planned manifest");

    let raised = engine
        .advance_retention_floor_alone(&planned, CommitSeq(old_floor.0 - 1))
        .await
        .expect("an advance toward a lower target")
        .value;
    assert_eq!(raised, old_floor);
    let current = engine
        .namespace
        .load_current_manifest()
        .await
        .expect("the advance's manifest");
    assert_eq!(
        current.payload().head_seq,
        arrived,
        "the fold of what arrived"
    );
    assert_eq!(current.payload().retention_floor_seq, old_floor);
}
