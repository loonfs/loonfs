//! Publications keep wall timestamps paired with the publication clock's
//! origin: a request sent again replays a commit whose content proof has
//! expired since, a first publish after a slow claim commits, and a batch
//! in which a proof expires while it plans sends its other commits to the
//! next batch, which has its own commit time.

use super::merges::{admit_all, merge, recv_error};
use super::preparation_panic::{assert_preparation_panicked, panicking, setup_candidates};
use super::*;
use loonfs_test_support::stores::PanicStore;

/// Checks that a commit that was written while its content proof was valid
/// replays from its receipt when the same request is sent again after the
/// proof expired. The first request's WAL put is written and loses its
/// answer, which ends the session, and the clock passes the proof's expiry
/// during that put. The request sent again goes through a new session.
#[tokio::test]
async fn a_request_sent_again_replays_a_published_commit_after_its_content_proof_expires() {
    let remaining_ms = 5;
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("retry-clock").expect("namespace");
    let clock = Arc::new(ManualClock::new(0));
    let delayed = Arc::clone(&clock);
    let retry_time = Arc::new(AtomicU64::new(0));
    let delay_until = Arc::clone(&retry_time);
    let wal_prefix = wal_prefix(&namespace_id);
    let store = FailStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        move |operation| {
            if operation.key().starts_with(&wal_prefix)
                && matches!(operation.kind(), OperationKind::Put { bytes, mode: PutMode::CreateIfAbsent } if is_publication(bytes))
            {
                // Both wall and monotonic time advance together. Only the
                // first matching put fails.
                delayed.set_ms(delay_until.load(AtomicOrdering::SeqCst));
                true
            } else {
                false
            }
        },
        InjectedError::Transport("publication response unavailable".to_owned()),
    );
    let store = Arc::new(store.apply_then_fail());
    let writer = TestCore {
        timer: clock.clone(),
        wall_clock: clock.clone(),
        ..TestCore::unpaced()
    }
    .writer(store.clone())
    .await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let publisher = namespace.session().publisher.clone();
    let live_context = loonfs_core::test_support::manifest_context(&store, &namespace_id).await;
    let engine = writer
        .core
        .writer_engine(&publisher.context.writer_id, &namespace_id);
    let actor = loonfs_test_support::test_actor();
    let upload = engine
        .begin_upload(&live_context, &actor)
        .await
        .expect("begin upload");
    engine
        .upload_content(&live_context, &upload.upload_id, b"content", &actor)
        .await
        .expect("upload bytes");
    let completed = engine
        .complete_upload(
            &live_context,
            &upload.upload_id,
            loonfs_types::CompleteUploadBody::ServiceProxied {},
            &actor,
        )
        .await
        .expect("complete upload");
    let issued = clock.now_ms();
    let token = loonfs_core::content::mint_content_token(
        "secret",
        completed.evidence.as_ref().expect("evidence"),
        issued,
    )
    .expect("token");
    let expires = issued + loonfs_core::limits::CONTENT_RECEIPT_TTL_MS;
    let started = expires - remaining_ms;
    let prepared = loonfs_core::content::verify_content_token(
        "secret",
        &live_context.read_basis().head().namespace_id,
        &token,
        started,
    )
    .expect("proof valid at admission");
    clock.set_ms(started);
    retry_time.store(started + 10, AtomicOrdering::SeqCst);
    let candidate = CommitCandidate::prepared(
        CommitIntent::single(
            CommitId::parse("put-content").expect("commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/file").expect("path"),
                content: loonfs_types::FileContent::Ref(prepared.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        ),
        vec![prepared],
    );
    store.fail_next(1);
    let error = publisher
        .submit(candidate.clone())
        .await
        .expect_err("the put's answer is lost");
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown);
    assert!(clock.now_ms() > expires, "the proof has expired");
    let reopened = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open a new session");
    let replayed = reopened
        .session()
        .publisher
        .submit(candidate)
        .await
        .expect("expiry after the put starts must not undo the published commit");
    assert_eq!(replayed.committed_seq, CommitSeq(1));
}

/// Checks that the first publish of a session whose claim was slow
/// commits: the open's claim holds its first WAL read for ten minutes, and
/// the session's first commit after the open commits.
#[tokio::test]
async fn a_first_publish_after_a_slow_claim_commits() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("slow-claim").expect("namespace");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::Read,
    ));
    let clock = Arc::new(ManualClock::new(0));
    let writer = TestCore {
        timer: clock.clone(),
        ..TestCore::unpaced()
    }
    .writer(store.clone())
    .await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    // The claim's first WAL read, which follows its manifest put, is held
    // for ten minutes. The fence put has no time limit, and the commit's
    // batch starts its clock after the claim, so the publish commits.
    store.block_next();
    let (opened, ()) = futures::join!(writer.open_namespace(&namespace_id), async {
        store.wait_until_blocked().await;
        clock.set_ms(10 * 60 * 1000);
        store.release();
    });
    let namespace = opened.expect("the open claims");
    let published = namespace
        .session()
        .publisher
        .submit(CommitCandidate::new(create_directory_request(
            "first", "first",
        )))
        .await;
    assert_eq!(
        published
            .expect("the publish commits after the slow claim")
            .committed_seq,
        CommitSeq(1)
    );
}

/// How far the store moves the clock at each assembly of a content object.
const ASSEMBLY_MS: u64 = 10;

/// Returns a put of `/{name}` through `publisher`'s namespace, whose
/// content proof is a token that expires at `expires_at_ms` on `writer`'s
/// wall clock. The upload goes through `store`.
pub(super) async fn expiring_put<S: ObjectStore + ?Sized>(
    store: &S,
    writer: &crate::LoonFs<crate::Writable>,
    publisher: &NamespacePublisher,
    name: &str,
    expires_at_ms: u64,
) -> CommitCandidate {
    let namespace_id = &publisher.namespace_id;
    let live_context = loonfs_core::test_support::manifest_context(store, namespace_id).await;
    let engine = writer
        .core
        .writer_engine(&publisher.context.writer_id, namespace_id);
    let actor = loonfs_test_support::test_actor();
    let upload = engine
        .begin_upload(&live_context, &actor)
        .await
        .expect("begin upload");
    engine
        .upload_content(&live_context, &upload.upload_id, name.as_bytes(), &actor)
        .await
        .expect("upload bytes");
    let completed = engine
        .complete_upload(
            &live_context,
            &upload.upload_id,
            loonfs_types::CompleteUploadBody::ServiceProxied {},
            &actor,
        )
        .await
        .expect("complete upload");
    let token = loonfs_core::content::mint_content_token(
        "secret",
        completed.evidence.as_ref().expect("evidence"),
        expires_at_ms - loonfs_core::limits::CONTENT_RECEIPT_TTL_MS,
    )
    .expect("token");
    let prepared = loonfs_core::content::verify_content_token(
        "secret",
        namespace_id,
        &token,
        writer.core.now_ms(),
    )
    .expect("the proof is valid now");
    CommitCandidate::prepared(
        CommitIntent::single(
            CommitId::parse(name).expect("commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse(format!("/{name}")).expect("path"),
                content: loonfs_types::FileContent::Ref(prepared.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        ),
        vec![prepared],
    )
}

/// A writer whose clocks are `clock`, over a store that moves `clock`
/// forward [`ASSEMBLY_MS`] at each assembly of a content object, with an
/// open namespace in which an append to `/a` assembles one (see
/// [`setup_candidates`]). So a batch that plans such an append reads a
/// later time at its check before the put than at admission.
struct AssemblyClock {
    _directory: tempfile::TempDir,
    clock: Arc<ManualClock>,
    store: Arc<PanicStore<LocalFsStore>>,
    recorder: Arc<DefaultMetricsRecorder>,
    writer: crate::LoonFs<crate::Writable>,
    namespace: crate::Namespace<crate::Writable>,
    publisher: NamespacePublisher,
}

impl AssemblyClock {
    async fn new() -> Self {
        Self::paced(0).await
    }

    /// Returns the fixture in a runtime whose publications start at least
    /// `min_publish_interval_ms` apart.
    async fn paced(min_publish_interval_ms: u64) -> Self {
        let directory = tempdir().expect("directory");
        let namespace_id = NamespaceId::parse("late-proof").expect("namespace");
        let clock = Arc::new(ManualClock::new(
            loonfs_core::limits::CONTENT_RECEIPT_TTL_MS,
        ));
        let store = Arc::new(PanicStore::panicking_on(
            LocalFsStore::new(directory.path()).expect("store"),
            {
                let clock = Arc::clone(&clock);
                move |operation| {
                    let assembly = matches!(operation.kind(), OperationKind::Assemble { .. });
                    if assembly {
                        clock.advance_ms(ASSEMBLY_MS);
                    }
                    assembly
                }
            },
        ));
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let mut core = TestCore {
            timer: clock.clone(),
            wall_clock: clock.clone(),
            metrics_recorder: Some(recorder.clone()),
            ..TestCore::default()
        };
        core.config.min_publish_interval_ms = min_publish_interval_ms;
        let writer = core.writer(store.clone()).await;
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        for candidate in setup_candidates() {
            namespace
                .commit_candidate(candidate)
                .await
                .expect("setup commit");
        }
        let publisher = namespace.session().publisher.clone();
        Self {
            _directory: directory,
            clock,
            store,
            recorder,
            writer,
            namespace,
            publisher,
        }
    }

    /// Returns a put of `/{name}` whose content proof expires `remaining_ms`
    /// after the clock's current time.
    async fn expiring_put(&self, name: &str, remaining_ms: u64) -> CommitCandidate {
        expiring_put(
            &self.store,
            &self.writer,
            &self.publisher,
            name,
            self.clock.now_ms() + remaining_ms,
        )
        .await
    }

    /// Admits `candidates` in order as one batch, and returns their result
    /// receivers.
    fn admit_batch<const N: usize>(
        &self,
        candidates: [CommitCandidate; N],
    ) -> [oneshot::Receiver<crate::Result<RecordedCommit>>; N] {
        let receivers = admit_all(&self.publisher, candidates);
        join_queued_batches(&self.publisher);
        receivers
    }
}

/// An append to `/a` under `commit_id`, whose preparation assembles a
/// content object (see [`AssemblyClock`]).
fn append_to_a(commit_id: &str) -> CommitCandidate {
    CommitCandidate::new(CommitIntent::single(
        CommitId::parse(commit_id).expect("commit id"),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::AppendFile {
            path: AbsolutePath::parse("/a").expect("path"),
            inline_content: b"?".to_vec(),
            expected_inode_id: None,
            expected_revision_no: None,
        },
    ))
}

/// Receives the commit and commit time of a request that commits.
async fn recv_committed(
    receiver: oneshot::Receiver<crate::Result<RecordedCommit>>,
    label: &str,
) -> (CommitSeq, u64) {
    let commit = recv_commit(receiver, label).await;
    (commit.committed_seq, commit.committed_at_ms)
}

/// Checks that when a commit's content proof expires while its batch plans,
/// the batch sends no put, that commit fails with its own error, and the
/// batch's other commits go back to the front of the queue. The next batch
/// commits them in arrival order, with its own commit time, ahead of a
/// commit that arrived after them in a batch of its own. `same-path`
/// creates a directory at the path that the expired commit puts, so the
/// first batch's plan refused it, and the next batch creates the
/// directory. The merge goes back too, and commits with its merge record.
#[tokio::test]
async fn a_commit_whose_proof_expires_while_its_batch_plans_sends_the_others_back() {
    let fixture = AssemblyClock::new().await;
    let expiring = fixture.expiring_put("expires", ASSEMBLY_MS / 2).await;
    let first_batch_at_ms = fixture.clock.now_ms();
    let [append, expired, same_path, merged] = fixture.admit_batch([
        append_to_a("append"),
        expiring,
        CommitCandidate::new(create_directory_request("same-path", "expires")),
        merge("merge", "merged"),
    ]);
    // A bound of a whole WAL object puts the later commit in a batch of
    // its own.
    let mut later = PreparedCandidate::new(CommitCandidate::new(create_directory_request(
        "later", "later",
    )));
    later.wal_record_bytes_upper_bound = MAX_WAL_OBJECT_BYTES - WAL_OBJECT_OVERHEAD_BYTES;
    let later =
        try_admit_prepared_candidate(&fixture.publisher, &fixture.publisher.namespace_id, later)
            .expect("admit");
    assert_eq!(queued_batch_sizes(&fixture.publisher), [4, 1]);

    assert_eq!(
        recv_error(expired).await.code(),
        ErrorCode::ContentNotPrepared
    );
    let next_batch_at_ms = first_batch_at_ms + ASSEMBLY_MS;
    assert_eq!(
        recv_committed(append, "append").await,
        (CommitSeq(4), next_batch_at_ms)
    );
    assert_eq!(
        recv_committed(same_path, "same-path").await,
        (CommitSeq(5), next_batch_at_ms)
    );
    let merged = recv_commit(merged, "merge").await;
    assert_eq!(
        (merged.committed_seq, merged.committed_at_ms),
        (CommitSeq(6), next_batch_at_ms)
    );
    assert!(merged.merge.is_some());
    assert_eq!(recv_committed(later, "later").await.0, CommitSeq(7));
    fixture.publisher.wait_for_worker().await;
}

/// Checks that a commit that a batch sends back at an expired content proof
/// waits out the pacing interval from that batch's start, because the batch
/// took the publish slot although it sent no put. The session's clock moves
/// only at each assembly, so the append publishes once the test moves the
/// clock to the end of the interval.
#[tokio::test]
async fn a_commit_sent_back_at_an_expired_proof_waits_out_the_pacing_interval() {
    let fixture = AssemblyClock::paced(400).await;
    let expiring = fixture.expiring_put("expires", ASSEMBLY_MS / 2).await;
    let slot_at_ms = fixture.clock.now_ms();
    let [mut append, expired] = fixture.admit_batch([append_to_a("append"), expiring]);
    assert_eq!(
        recv_error(expired).await.code(),
        ErrorCode::ContentNotPrepared
    );

    bounded(Duration::from_millis(200), &mut append)
        .await
        .expect_err("a commit sent back to the queue waits out the pacing interval");
    fixture.clock.set_ms(slot_at_ms + 400);
    let (_, committed_at_ms) = recv_committed(append, "append").await;
    assert!(committed_at_ms >= slot_at_ms + 400, "{committed_at_ms}");
    fixture.publisher.wait_for_worker().await;
}

/// Checks that a commit that goes back to the queue, and whose own content
/// proof expires before the next batch's check, gets its own error from
/// that batch. Each batch that plans the append reads a time `ASSEMBLY_MS`
/// later at its check before the put, so the first batch finds the first
/// proof expired and the second batch the second proof. The append commits
/// in the third batch.
#[tokio::test]
async fn a_commit_sent_back_whose_proof_expires_in_the_next_batch_gets_its_own_error() {
    let fixture = AssemblyClock::new().await;
    let first = fixture.expiring_put("first", ASSEMBLY_MS / 2).await;
    let second = fixture.expiring_put("second", ASSEMBLY_MS * 3 / 2).await;
    let first_batch_at_ms = fixture.clock.now_ms();
    let [append, first, second] = fixture.admit_batch([append_to_a("append"), first, second]);
    assert_eq!(
        recv_error(first).await.code(),
        ErrorCode::ContentNotPrepared
    );
    assert_eq!(
        recv_error(second).await.code(),
        ErrorCode::ContentNotPrepared
    );
    assert_eq!(
        recv_committed(append, "append").await,
        (CommitSeq(4), first_batch_at_ms + 2 * ASSEMBLY_MS)
    );
    fixture.publisher.wait_for_worker().await;
}

/// Checks that a commit admitted after a batch goes back to the queue, and
/// before the worker takes that batch again, forms a batch of its own
/// behind it.
#[tokio::test]
async fn a_commit_admitted_after_a_batch_goes_back_queues_behind_it() {
    let fixture = AssemblyClock::new().await;
    let namespace_id = &fixture.publisher.namespace_id;
    let [first] = admit_all(
        &fixture.publisher,
        [CommitCandidate::new(create_directory_request(
            "first", "first",
        ))],
    );
    let returned = fixture.publisher.take_next_batch();
    fixture.publisher.queue_at_front(returned.candidates);
    let later = admit_commit(
        &fixture.publisher,
        namespace_id,
        create_directory_request("later", "later"),
    );
    assert_eq!(queued_batch_sizes(&fixture.publisher), [1, 1]);
    assert_eq!(recv_committed(first, "first").await.0, CommitSeq(4));
    assert_eq!(recv_committed(later, "later").await.0, CommitSeq(5));
    fixture.publisher.wait_for_worker().await;
}

/// Checks that a session close waits for the commits that a batch whose
/// content proof expired sent back to the queue: their results are ready
/// when the close returns, and they come from the next batch, with its
/// commit time.
#[tokio::test]
async fn a_close_waits_for_the_commits_that_an_expired_proof_sent_back() {
    let fixture = AssemblyClock::new().await;
    let expiring = fixture.expiring_put("expires", ASSEMBLY_MS / 2).await;
    let first_batch_at_ms = fixture.clock.now_ms();
    let [mut append, mut expired, mut after] = fixture.admit_batch([
        append_to_a("append"),
        expiring,
        CommitCandidate::new(create_directory_request("after", "after")),
    ]);
    let report = fixture.namespace.clone().close().await;
    assert_eq!(report.closed.map(|closed| closed.drained_commits), Some(3));
    let ready = |receiver: &mut oneshot::Receiver<_>| {
        receiver
            .try_recv()
            .expect("the result is ready when the close returns")
    };
    assert_eq!(
        ready(&mut expired).expect_err("the proof expired").code(),
        ErrorCode::ContentNotPrepared
    );
    let committed = |result: crate::Result<RecordedCommit>| {
        let commit = result.expect("committed").into_commit();
        (commit.committed_seq, commit.committed_at_ms)
    };
    let next_batch_at_ms = first_batch_at_ms + ASSEMBLY_MS;
    assert_eq!(
        committed(ready(&mut append)),
        (CommitSeq(4), next_batch_at_ms)
    );
    assert_eq!(
        committed(ready(&mut after)),
        (CommitSeq(5), next_batch_at_ms)
    );
}

/// Checks that a commit whose preparation panics in a batch whose content
/// proof then expires gets `server_error` after one preparation, and that
/// `loonfs.publisher.panics` records the panic once. The commit accepted
/// beside them goes back to the queue and commits in the next batch, with
/// that batch's commit time, and that batch doesn't prepare the panicking
/// commit again.
#[tokio::test]
async fn a_batch_whose_proof_expires_keeps_a_preparation_panic() {
    let fixture = AssemblyClock::new().await;
    let expiring = fixture.expiring_put("expires", ASSEMBLY_MS / 2).await;
    let first_batch_at_ms = fixture.clock.now_ms();
    fixture.store.arm();
    let [panicked, expired, after] = fixture.admit_batch([
        panicking(),
        expiring,
        CommitCandidate::new(create_directory_request("after", "after")),
    ]);
    assert_preparation_panicked(&recv_error(panicked).await);
    assert_eq!(
        recv_error(expired).await.code(),
        ErrorCode::ContentNotPrepared
    );
    assert_eq!(
        recv_committed(after, "after").await,
        (CommitSeq(4), first_batch_at_ms + ASSEMBLY_MS)
    );
    assert_eq!(
        fixture.store.attempts(),
        1,
        "the panicking commit is prepared once"
    );
    assert_eq!(counter(&fixture.recorder, "loonfs.publisher.panics"), 1);
    fixture.publisher.wait_for_worker().await;
}
