//! A writer session after a put whose outcome is unknown: a commit's WAL
//! put or a manifest put of its publication lane.

use super::*;
use crate::authorize::{Authorizer, ReadAccess};
use crate::manifest::FoldWalOutcome;
use crate::wal::WalPublishError;
use bytes::Bytes;
use loonfs_objectstore::keys::metadata_segment_prefix;
use loonfs_objectstore::PutMode;
use loonfs_test_support::stores::{FailStore, InjectedError, OperationKind};
use loonfs_types::format::wal::decode_wal_object_envelope_zstd;
use loonfs_types::options::AttributeInclusion;
use loonfs_types::WalNo;
use std::sync::Mutex;

/// The store that the session writes through. It can hold a WAL put before
/// the store sees it, and it can fail the next WAL put with a lost
/// acknowledgment.
type HoldingStore = FailStore<BlockingStore<LocalFsStore>>;

/// The key and bytes of the newest WAL put the store was sent.
type LastWalPut = Arc<Mutex<Option<(String, Bytes)>>>;

fn holding_store(
    directory: &tempfile::TempDir,
    namespace_id: &NamespaceId,
) -> (HoldingStore, LastWalPut) {
    let last: LastWalPut = Arc::default();
    let recorded = Arc::clone(&last);
    let wal_keys = wal_prefix(namespace_id);
    let store = FailStore::matching(
        BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::prefix(wal_prefix(namespace_id)),
            OperationSelector::PutCreateIfAbsent,
        ),
        move |operation| match operation.kind() {
            OperationKind::Put {
                bytes,
                mode: PutMode::CreateIfAbsent,
            } if operation.key().starts_with(&wal_keys) => {
                *recorded.lock().expect("lock") =
                    Some((operation.key().to_owned(), Bytes::clone(bytes)));
                true
            }
            _ => false,
        },
        InjectedError::Transport("lost WAL acknowledgment".into()),
    );
    (store, last)
}

/// Checks that a writer session whose WAL put has an unknown outcome ends,
/// so its next publication returns `writer_session_closed`, and that a new
/// session of the same writer claims a new epoch and writes a fence at its
/// first publication, so the old session's put can't leave an emptied number
/// at the new session's next WAL number (format spec, "Publication and group
/// commit").
///
/// The put of `beta` at WAL 3 loses its acknowledgment and stays in flight
/// at the provider. The new session's first publication, of `gamma`, claims
/// and then stalls before its first WAL put, the fence. Meanwhile the put of
/// `beta` is written at 3, a fold covers 3, and a collection that runs after
/// the grace window deletes the commit object at 3. A session that planned
/// `gamma` from a fresh discovery would plan it at 3, and its put there
/// would succeed and acknowledge a commit that no reader replays. The new
/// session puts the fence first, and the check after that put finds the
/// fold's manifest of the claim's epoch, published after the claim, so
/// `gamma` returns `namespace_corrupt` and no commit is acknowledged at that
/// number.
///
/// With one writer per namespace a store can't get into this state, because
/// only the claim's own session publishes under its epoch and it publishes
/// nothing between its claim and its fence. The test plants the fold's
/// manifest and the collection's deletion, and checks that the new session
/// returns `namespace_corrupt` for a store in that state.
#[tokio::test]
async fn a_stalled_put_after_an_unknown_outcome_is_never_written_at_an_emptied_number() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, last_wal_put) = holding_store(&directory, &namespace_id);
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

    store.fail_next(1);
    let lost = engine
        .publish_batch_alone(vec![create_dir("beta", "beta")], &writer.clock())
        .await;
    assert_matches!(
        lost.results.as_slice(),
        [Err(CoreError::WalPublish(WalPublishError::OutcomeUnknown(
            _
        )))]
    );
    let (in_flight_key, in_flight_bytes) = last_wal_put
        .lock()
        .expect("lock")
        .take()
        .expect("the put of beta");
    let mut next = assert_the_session_ends(&mut engine, &writer).await;

    let gamma = publish_while_the_put_is_written_and_collected(
        &mut next,
        &store,
        &directory,
        &local,
        &writer,
        (in_flight_key, in_flight_bytes),
        "gamma",
    )
    .await;
    assert_matches!(
        gamma,
        Err(CoreError::NamespaceCorrupt(message)) if message.contains("after the claim manifest")
    );
    assert_readable(&local, &namespace_id, &["alpha", "beta"]).await;
}

/// Checks that `engine`'s session has ended its epoch after a put whose
/// outcome is unknown, and that its next commit returns
/// `writer_session_closed`. Returns the engine of a new session of the same
/// writer over the same store, which acquires at its first unit.
async fn assert_the_session_ends<S: ObjectStore + Clone>(
    engine: &mut NamespaceCommitEngine<S>,
    writer: &WriterAt,
) -> NamespaceCommitEngine<S> {
    assert_matches!(
        *engine.position.lock_session(),
        WriterSessionStatus::EpochEnded,
        "the session has no epoch"
    );
    let closed = engine
        .publish_batch_alone(vec![create_dir("closed", "closed")], &writer.clock())
        .await;
    assert_matches!(
        closed.results.as_slice(),
        [Err(CoreError::WriterSessionClosed { .. })],
        "the session starts no unit"
    );
    NamespaceCommitEngine::new(engine.namespace.clone(), engine.writer_id.clone())
}

/// Publishes `name` while the session's first WAL put is held. Meanwhile
/// `in_flight`, an earlier put of the session's, is written, and the store
/// gets the state that a fold of it under the claim's epoch and a collection
/// after the grace window would leave, which is a manifest of the claim's
/// epoch that folds it, with its run's segments, and no object at its number. Then the
/// held put goes on. Returns the result of `name`.
async fn publish_while_the_put_is_written_and_collected(
    engine: &mut NamespaceCommitEngine<&HoldingStore>,
    store: &HoldingStore,
    directory: &tempfile::TempDir,
    local: &LocalFsStore,
    writer: &WriterAt,
    in_flight: (String, Bytes),
    name: &str,
) -> Result<Commit> {
    let namespace_id = engine.namespace.namespace_id.clone();
    let (in_flight_key, in_flight_bytes) = in_flight;
    store.inner().block_next();
    let clock = writer.clock();
    let stalled = engine.publish_batch_alone(vec![create_dir(name, name)], &clock);
    let meanwhile = async {
        store.inner().wait_until_blocked().await;
        local
            .put_if_absent(&in_flight_key, in_flight_bytes)
            .await
            .expect("the put in flight is written");
        let folded_wal_no = decode_wal_object_envelope_zstd(
            &local
                .get(&in_flight_key, None)
                .await
                .expect("get")
                .expect("the put in flight is written"),
        )
        .expect("decode the put in flight")
        .payload()
        .wal_no;
        crate::test_support::plant_a_fold_of_the_newest_epoch(
            directory.path(),
            local,
            &namespace_id,
            folded_wal_no,
        )
        .await;
        local
            .delete(&in_flight_key)
            .await
            .expect("delete the folded commit object, as a collection would");
        assert_matches!(
            local.head(&in_flight_key).await,
            Ok(None),
            "the collection emptied the number of the put in flight"
        );
        store.inner().release();
    };
    let (mut stalled, ()) = tokio::join!(stalled, meanwhile);
    stalled
        .results
        .pop()
        .expect("one result")
        .map(|recorded| recorded.into_commit())
}

/// Checks that a fresh reader finds a directory for each of `names`.
async fn assert_readable(local: &LocalFsStore, namespace_id: &NamespaceId, names: &[&str]) {
    let namespace = crate::test_support::namespace_store(local, namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("a fresh view");
    for name in names {
        view.resolve_path(
            &format!("/{name}"),
            AttributeInclusion::Omit,
            &ReadAccess::live(Authorizer::Service),
        )
        .await
        .unwrap_or_else(|error| panic!("a reader finds {name}: {error}"));
    }
}

/// Checks that a caller that drops the session's publish future while its
/// WAL put is in flight leaves the session without its epoch, so the
/// session's next commit returns `writer_session_closed`, and the put can't
/// be written at a number that a new session's commit uses after a
/// collection empties it.
///
/// The put of `beta` is held before the store sees it, and the caller drops
/// the future. A new session's first publication, of `gamma`, claims and
/// then stalls before its fence put while the put of `beta` is written at 3,
/// folded and collected. A session that kept its epoch would plan `gamma`
/// at 3 and acknowledge a commit that no reader replays. The check after
/// the claim's fence finds the fold's manifest of the claim's epoch instead,
/// and `gamma` returns `namespace_corrupt`.
///
/// As in
/// [`a_stalled_put_after_an_unknown_outcome_is_never_written_at_an_emptied_number`],
/// the fold and the collection are planted, because with one writer per
/// namespace, no session publishes under the claim's epoch before its fence.
#[tokio::test]
async fn a_dropped_publish_future_leaves_the_session_without_its_epoch() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, last_wal_put) = holding_store(&directory, &namespace_id);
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

    store.inner().block_next();
    {
        let clock = writer.clock();
        let dropped = engine.publish_batch_alone(vec![create_dir("beta", "beta")], &clock);
        tokio::select! {
            _ = dropped => panic!("the put of beta is held"),
            () = store.inner().wait_until_blocked() => {}
        }
    }
    store.inner().release();
    let in_flight = last_wal_put
        .lock()
        .expect("lock")
        .take()
        .expect("the put of beta");
    let mut next = assert_the_session_ends(&mut engine, &writer).await;

    let gamma = publish_while_the_put_is_written_and_collected(
        &mut next, &store, &directory, &local, &writer, in_flight, "gamma",
    )
    .await;
    assert_matches!(
        gamma,
        Err(CoreError::NamespaceCorrupt(message)) if message.contains("after the claim manifest")
    );
    assert_readable(&local, &namespace_id, &["alpha", "beta"]).await;
}

/// Checks that a caller that drops the session's publish future while the
/// batch is still planning, before the session sends a WAL put, leaves the
/// session with its epoch (format spec, "Failed and unknown outcomes").
///
/// A fold moves `alpha` into a metadata segment, so planning `beta`, which
/// goes under `alpha`, reads that segment from the store. The read is held,
/// and the caller drops the future. The session's next commit, `gamma`, is
/// written at the number after the tip, and the store has no other WAL
/// object after the tip.
#[tokio::test]
async fn a_publish_future_dropped_while_planning_leaves_the_session_acquired() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(metadata_segment_prefix(&namespace_id)),
        OperationSelector::Read,
    );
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
    let tip = engine
        .writer_position()
        .expect("the position after alpha")
        .read_basis()
        .head
        .wal_no;
    assert_eq!(
        engine.fold().await.expect("fold").response.outcome,
        FoldWalOutcome::Published
    );
    engine.invalidate_projection();

    store.block_next();
    {
        let clock = writer.clock();
        let dropped = engine.publish_batch_alone(vec![create_dir("beta", "alpha/beta")], &clock);
        tokio::select! {
            _ = dropped => panic!("planning beta is held"),
            () = store.wait_until_blocked() => {}
        }
    }
    store.release();

    publish_one(&mut engine, &writer, "gamma").await;
    assert_eq!(
        commit_ids_after(&local, &namespace_id, tip).await,
        [(
            tip.successor().expect("a next number"),
            vec!["gamma".to_owned()]
        )],
        "the session writes gamma at the number after the tip, and no fence"
    );
}

/// Returns the number and commit IDs of each WAL object after `tip`, in
/// order. A fence has no commit IDs.
async fn commit_ids_after(
    local: &LocalFsStore,
    namespace_id: &NamespaceId,
    tip: WalNo,
) -> Vec<(WalNo, Vec<String>)> {
    let mut objects = Vec::new();
    for key in local
        .list_prefix(&wal_prefix(namespace_id))
        .await
        .expect("list WAL")
    {
        let bytes = local.get(&key, None).await.expect("get").expect("WAL");
        let object = decode_wal_object_envelope_zstd(&bytes).expect("decode");
        let payload = object.payload();
        if payload.wal_no > tip {
            let commit_ids = payload
                .records()
                .iter()
                .map(|record| record.commit_id.to_string())
                .collect();
            objects.push((payload.wal_no, commit_ids));
        }
    }
    objects.sort();
    objects
}

/// Checks that a lone writer isn't fenced by its own fence put whose
/// acknowledgment is lost. After a WAL put with an unknown outcome ends the
/// first session, a second session claims, and the acknowledgment of its
/// fence put is lost too, so the second session never acquires. A third
/// session claims, puts a fence and commits, and its commit is readable.
#[tokio::test]
async fn a_lost_fence_acknowledgment_never_fences_a_lone_writer() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, _last_wal_put) = holding_store(&directory, &namespace_id);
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

    store.fail_next(1);
    let lost = engine
        .publish_batch_alone(vec![create_dir("beta", "beta")], &writer.clock())
        .await;
    assert_matches!(
        lost.results.as_slice(),
        [Err(CoreError::WalPublish(WalPublishError::OutcomeUnknown(
            _
        )))]
    );
    let mut second = assert_the_session_ends(&mut engine, &writer).await;
    // The second session's first WAL put is its fence, and its
    // acknowledgment is lost too.
    store.fail_next(1);
    let fence_lost = second
        .publish_batch_alone(vec![create_dir("gamma", "gamma")], &writer.clock())
        .await;
    assert_eq!(
        fence_lost.results[0]
            .as_ref()
            .expect_err("the fence's outcome is unknown")
            .code(),
        ErrorCode::OutcomeUnknown
    );
    // The fence put was the second session's acquisition, so the second
    // session never acquired, as an open whose claim fails leaves no
    // session. A third session of the same writer claims again.
    assert_matches!(
        *second.position.lock_session(),
        WriterSessionStatus::Unacquired,
        "the second session never acquired"
    );
    drop(second);
    let mut third = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        writer.writer_id.clone(),
    );
    let gamma = third
        .publish_batch_alone(vec![create_dir("gamma", "gamma")], &writer.clock())
        .await;
    gamma.results[0]
        .as_ref()
        .expect("the lone writer commits gamma");
    assert_readable(&local, &namespace_id, &["alpha", "gamma"]).await;
}

/// Checks that after a session's WAL put had an unknown outcome, which ends
/// the session, a new session of the same writer takes the namespace back
/// from a writer that took it over in the meantime. The new session's first
/// publication claims the epoch after the takeover's, writes a fence and
/// commits, and the other writer is fenced (format spec, "Writer
/// ownership").
#[tokio::test]
async fn a_new_session_after_an_unknown_put_acquires_past_a_takeover() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, _last_wal_put) = holding_store(&directory, &namespace_id);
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

    store.fail_next(1);
    let lost = engine
        .publish_batch_alone(vec![create_dir("beta", "beta")], &writer.clock())
        .await;
    assert_matches!(
        lost.results.as_slice(),
        [Err(CoreError::WalPublish(WalPublishError::OutcomeUnknown(
            _
        )))]
    );
    let writer_b = context("writer-b");
    // Writer b's session acquires its writer epoch.
    let mut engine_b = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&local, &namespace_id),
        writer_b.writer_id.clone(),
    );
    engine_b
        .load_position_alone()
        .await
        .expect("writer b takes over");
    let takeover_epoch = match &*engine_b.position.lock_session() {
        WriterSessionStatus::Acquired { writer, .. } => writer.writer_epoch,
        other => panic!("writer b has its epoch: {other:?}"),
    };

    let mut next = assert_the_session_ends(&mut engine, &writer).await;
    publish_one(&mut next, &writer, "gamma").await;
    let reacquired = match &*next.position.lock_session() {
        WriterSessionStatus::Acquired { writer, .. } => writer.writer_epoch,
        other => panic!("the new session acquires the writer epoch back: {other:?}"),
    };
    assert!(reacquired > takeover_epoch, "{reacquired:?}");
    assert_readable(&local, &namespace_id, &["alpha", "gamma"]).await;

    // Writer b's session keeps the position of its acquisition, so its next put
    // collides with writer a's fence, and the session returns
    // `writer_fenced`.
    let fenced = engine_b
        .publish_batch_alone(vec![create_dir("delta", "delta")], &writer_b.clock())
        .await;
    assert_eq!(
        fenced.results[0]
            .as_ref()
            .expect_err("writer a has the namespace again")
            .code(),
        ErrorCode::WriterFenced
    );
}

/// Checks that a session whose acquisition finds another writer's claim
/// after its own is recorded as fenced. The session's fence put is held
/// while writer b claims and writes its fence, so the session's acquisition
/// returns `writer_fenced`, and its next publication returns
/// `writer_fenced` without acquiring again (format spec, "Writer ownership").
#[tokio::test]
async fn an_acquisition_that_finds_a_later_claim_fences_the_session() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
    );
    let writer = context("writer-a");
    crate::test_support::NamespaceFixture::new(&local, &namespace_id, &writer)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        writer.writer_id.clone(),
    );
    let namespace = crate::test_support::namespace_store(&local, &namespace_id);

    store.block_next();
    let clock = writer.clock();
    let first = engine.publish_batch_alone(vec![create_dir("alpha", "alpha")], &clock);
    let takeover = async {
        store.wait_until_blocked().await;
        namespace
            .acquire_writer_epoch(&context("writer-b").writer_id)
            .await
            .expect("writer b takes over");
        store.release();
    };
    let (first, ()) = tokio::join!(first, takeover);
    assert_eq!(
        first.results[0]
            .as_ref()
            .expect_err("writer b claimed after the session")
            .code(),
        ErrorCode::WriterFenced
    );
    assert_matches!(
        *engine.position.lock_session(),
        WriterSessionStatus::Fenced(_)
    );
    let manifest_no = namespace
        .load_current_manifest()
        .await
        .expect("writer b's manifest")
        .payload()
        .manifest_no;

    let second = engine
        .publish_batch_alone(vec![create_dir("beta", "beta")], &writer.clock())
        .await;
    assert_eq!(
        second.results[0]
            .as_ref()
            .expect_err("the session stays fenced")
            .code(),
        ErrorCode::WriterFenced
    );
    assert_eq!(
        namespace
            .load_current_manifest()
            .await
            .expect("the current manifest")
            .payload()
            .manifest_no,
        manifest_no,
        "the fenced session claims nothing"
    );
}

/// Returns the writer epoch of the namespace's newest manifest.
async fn newest_epoch(local: &LocalFsStore, namespace_id: &NamespaceId) -> WriterEpoch {
    crate::test_support::namespace_store(local, namespace_id)
        .load_current_manifest()
        .await
        .expect("the newest manifest")
        .payload()
        .writer_epoch
}

/// Returns a session whose first commit, `alpha`, has acquired the writer epoch
/// through `store`, a store over `local`.
async fn session_after_alpha<'s, S: ObjectStore>(
    store: &'s S,
    local: &LocalFsStore,
    namespace_id: &NamespaceId,
    writer: &WriterAt,
) -> NamespaceCommitEngine<&'s S> {
    crate::test_support::NamespaceFixture::new(local, namespace_id, writer)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(store, namespace_id),
        writer.writer_id.clone(),
    );
    publish_one(&mut engine, writer, "alpha").await;
    engine
}

/// Checks that a lane item's put whose outcome is unknown ends the session:
/// the session has no epoch and no position, and its next commit returns
/// `writer_session_closed`. Then checks that a new session of the same
/// writer acquires a new epoch at its first commit, and that `beta` is
/// readable with `alpha`.
async fn assert_the_session_ends_and_a_new_session_acquires<S: ObjectStore + Clone>(
    engine: &mut NamespaceCommitEngine<S>,
    local: &LocalFsStore,
    namespace_id: &NamespaceId,
    writer: &WriterAt,
) {
    assert!(
        engine.writer_position().is_none(),
        "the session has no position"
    );
    let mut next = assert_the_session_ends(engine, writer).await;
    let before = newest_epoch(local, namespace_id).await;
    publish_one(&mut next, writer, "beta").await;
    assert!(
        newest_epoch(local, namespace_id).await > before,
        "the new session's first commit acquires"
    );
    assert_readable(local, namespace_id, &["alpha", "beta"]).await;
}

/// Checks that a fold whose manifest put has an unknown outcome ends the
/// session and drops its position, and that a new
/// session's first publication acquires (`writer_lane`
/// `MC_TwoQueuesNoReleaseAroundManifestPut`, `lane_two_folds`
/// `MC_KeepPositionOnUnknown`). A position kept at the fold's starting
/// manifest could be one manifest behind the late put, so a deletion from it
/// would fold WAL objects again.
#[tokio::test]
async fn an_unknown_manifest_outcome_ends_the_session_and_drops_its_position_and_a_new_session_acquires(
) {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let store = FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::Transport("lost manifest acknowledgment".into()),
    );
    let writer = context("writer-a");
    let mut engine = session_after_alpha(&store, &local, &namespace_id, &writer).await;

    store.fail_next(1);
    assert_matches!(
        engine.fold().await.map(|folded| folded.response),
        Err(CoreError::OutcomeUnknown { .. })
    );
    assert_the_session_ends_and_a_new_session_acquires(&mut engine, &local, &namespace_id, &writer)
        .await;
}

/// Checks that a fold whose manifest put succeeds but whose boundary read
/// after the put fails has an unknown outcome, which ends the session's
/// epoch and the session, because the session can't tell whether the
/// manifest counts (`writer_lane` `MC_LoadCompareBoundaryReadKnown`), and
/// that a new session acquires.
#[tokio::test]
async fn a_failed_boundary_read_after_a_written_put_is_an_unknown_outcome() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let store = FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(loonfs_objectstore::keys::boundary(&namespace_id)),
        OperationSelector::Read,
        InjectedError::Transport("boundary read failed".into()),
    );
    let writer = context("writer-a");
    let mut engine = session_after_alpha(&store, &local, &namespace_id, &writer).await;
    let folded_no = newest_manifest_no(&local, &namespace_id)
        .await
        .successor()
        .expect("a next manifest number");

    store.fail_next(1);
    assert_matches!(
        engine.fold().await.map(|folded| folded.response),
        Err(CoreError::OutcomeUnknown { .. })
    );
    assert_eq!(
        newest_manifest_no(&local, &namespace_id).await,
        folded_no,
        "the fold's manifest put was written"
    );
    assert_the_session_ends_and_a_new_session_acquires(&mut engine, &local, &namespace_id, &writer)
        .await;
}

/// Returns the number of the namespace's newest manifest.
async fn newest_manifest_no(
    local: &LocalFsStore,
    namespace_id: &NamespaceId,
) -> loonfs_types::ManifestNo {
    crate::test_support::namespace_store(local, namespace_id)
        .load_current_manifest()
        .await
        .expect("the newest manifest")
        .payload()
        .manifest_no
}

/// Checks that a caller that drops a fold's future while the fold's
/// manifest put is in flight leaves the session without its epoch and
/// without a position, because the put can still be written at its number,
/// so the session's next commit returns `writer_session_closed`, and that a
/// new session's first publication acquires (`commit_outcome`
/// `MC_ReleaseOnOutcome`).
#[tokio::test]
async fn a_dropped_manifest_put_future_leaves_the_session_without_its_epoch() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
    );
    let writer = context("writer-a");
    let mut engine = session_after_alpha(&store, &local, &namespace_id, &writer).await;

    store.block_next();
    {
        let dropped = engine.fold();
        tokio::select! {
            _ = dropped => panic!("the fold's manifest put is held"),
            () = store.wait_until_blocked() => {}
        }
    }
    store.release();
    assert_the_session_ends_and_a_new_session_acquires(&mut engine, &local, &namespace_id, &writer)
        .await;
}

/// Checks that a fold whose session's epoch ends between the fold's writes
/// and its turn gets no turn: the turn returns `writer_session_closed`, and
/// the fold publishes nothing.
#[tokio::test]
async fn a_fold_whose_session_ends_before_its_turn_publishes_nothing() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, _) = holding_store(&directory, &namespace_id);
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
    let position = engine.writer_position().expect("the position after alpha");
    let clock = writer.clock();
    let crate::manifest::FoldWriteOutcome::Written(_writes) = engine
        .namespace
        .write_fold_segments(&position, &clock)
        .await
        .expect("the fold's writes")
    else {
        panic!("the tail has a commit to fold");
    };
    store.fail_next(1);
    let lost = engine
        .publish_batch_alone(vec![create_dir("beta", "beta")], &writer.clock())
        .await;
    assert_matches!(
        lost.results.as_slice(),
        [Err(CoreError::WalPublish(WalPublishError::OutcomeUnknown(
            _
        )))]
    );
    let manifest_no = newest_manifest_no(&local, &namespace_id).await;
    let lane = engine.publication_lane();
    let mut guard = lane.lock().await;
    assert_matches!(
        engine.lane_turn(&mut guard).await,
        Err(CoreError::WriterSessionClosed { .. }),
        "the fold gets no turn"
    );
    drop(guard);
    assert_eq!(
        newest_manifest_no(&local, &namespace_id).await,
        manifest_no,
        "the fold publishes nothing"
    );
}
