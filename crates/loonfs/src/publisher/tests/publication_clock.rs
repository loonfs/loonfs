//! Publications keep wall timestamps paired with the publication clock's
//! origin: a request sent again replays a commit whose content proof has
//! expired since, a first publish after a slow claim commits, and a batch
//! in which a proof expires while it plans sends its other commits to the
//! next batch, which has its own commit time.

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
        let writer = TestCore {
            timer: clock.clone(),
            wall_clock: clock.clone(),
            metrics_recorder: Some(recorder.clone()),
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
        let namespace_id = &self.publisher.namespace_id;
        let live_context =
            loonfs_core::test_support::manifest_context(&self.store, namespace_id).await;
        let engine = self
            .writer
            .core
            .writer_engine(&self.publisher.context.writer_id, namespace_id);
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
        let now = self.clock.now_ms();
        let token = loonfs_core::content::mint_content_token(
            "secret",
            completed.evidence.as_ref().expect("evidence"),
            now + remaining_ms - loonfs_core::limits::CONTENT_RECEIPT_TTL_MS,
        )
        .expect("token");
        let prepared =
            loonfs_core::content::verify_content_token("secret", namespace_id, &token, now)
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

    /// Admits `candidates` as one batch, a merge as a merge route does, and
    /// returns their result receivers.
    fn admit_batch(
        &self,
        candidates: Vec<CommitCandidate>,
    ) -> Vec<oneshot::Receiver<crate::Result<RecordedCommit>>> {
        let receivers = candidates
            .into_iter()
            .map(|candidate| {
                if candidate.is_merge() {
                    try_admit_merge(&self.publisher, candidate)
                } else {
                    try_admit_candidate(&self.publisher, &self.publisher.namespace_id, candidate)
                }
                .expect("admit")
            })
            .collect();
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

/// Receives the error code of a request that failed.
async fn recv_error_code(receiver: oneshot::Receiver<crate::Result<RecordedCommit>>) -> ErrorCode {
    receiver
        .await
        .expect("result")
        .expect_err("the request fails")
        .code()
}

/// Checks that when a commit's content proof expires while its batch plans,
/// the batch sends no put, that commit fails with its own error, and the
/// batch's other commits go back to the front of the queue. The next batch
/// commits them in arrival order, with its own commit time, ahead of a
/// commit that arrived after them. `same-path` creates a directory at the
/// path that the expired commit puts, so the first batch's plan refused it,
/// and the next batch creates the directory. The merge goes back too, and
/// commits with its merge record.
#[tokio::test]
async fn a_commit_whose_proof_expires_while_its_batch_plans_sends_the_others_back() {
    let fixture = AssemblyClock::new().await;
    let expiring = fixture.expiring_put("expires", ASSEMBLY_MS / 2).await;
    let merge = loonfs_core::test_support::merge_candidate(
        CommitCandidate::new(create_directory_request("merge", "merged")),
        loonfs_types::format::wal::MergeRecord {
            source_namespace_id: NamespaceId::parse("fork").expect("namespace"),
            source_after_seq: CommitSeq(3),
            source_through_seq: CommitSeq(7),
            covered_ranges: Vec::new(),
            conflict_report: loonfs_types::format::wal::MergeRecord::encode_conflict_report(&[]),
        },
        CommitSeq(3),
        std::collections::BTreeMap::from([(
            0,
            loonfs_types::InodeId::generate(CommitSeq(4), std::num::NonZeroU32::MIN),
        )]),
    );
    let first_batch_at_ms = fixture.clock.now_ms();
    let mut receivers = fixture.admit_batch(vec![
        append_to_a("append"),
        expiring,
        CommitCandidate::new(create_directory_request("same-path", "expires")),
        merge,
    ]);
    receivers.push(admit_commit(
        &fixture.publisher,
        &fixture.publisher.namespace_id,
        create_directory_request("later", "later"),
    ));
    // The queue puts the later commit in the open batch, so move it to a
    // batch of its own, as if it arrived after the worker took the batch.
    {
        let mut state = publisher_state(&fixture.publisher);
        let later = state
            .queue
            .back_mut()
            .and_then(|batch| batch.candidates.pop())
            .expect("the later commit is queued");
        state.queue.push_back(super::super::queue::OpenBatch {
            candidates: vec![later],
            wal_record_bytes_upper_bound: 0,
            inline_content_bytes: 0,
        });
    }
    assert_eq!(queued_batch_sizes(&fixture.publisher), [4, 1]);
    let [append, expired, same_path, merged, later] =
        <[_; 5]>::try_from(receivers).expect("five receivers");

    assert_eq!(
        recv_error_code(expired).await,
        ErrorCode::ContentNotPrepared
    );
    let mut commits = Vec::new();
    for (receiver, label) in [
        (append, "append"),
        (same_path, "same-path"),
        (merged, "merge"),
        (later, "later"),
    ] {
        let commit = recv_commit(receiver, label).await;
        commits.push((
            commit.commit_id.as_str().to_owned(),
            commit.committed_seq.0,
            commit.merge.is_some(),
            commit.committed_at_ms,
        ));
    }
    let next_batch_at_ms = first_batch_at_ms + ASSEMBLY_MS;
    assert_eq!(
        commits[..3],
        [
            ("append".to_owned(), 4, false, next_batch_at_ms),
            ("same-path".to_owned(), 5, false, next_batch_at_ms),
            ("merge".to_owned(), 6, true, next_batch_at_ms),
        ]
    );
    assert_eq!(commits[3].1, 7, "the later commit is planned after them");
    fixture.publisher.wait_for_worker().await;
}

/// Checks that a commit that goes back to the queue, and whose own content
/// proof expires while it waits, gets its own error from the next batch.
/// Each batch that plans the append reads a time `ASSEMBLY_MS` later at its
/// check before the put, so the first batch finds the first proof expired
/// and the second batch the second proof. The append commits in the third
/// batch.
#[tokio::test]
async fn a_commit_sent_back_whose_proof_expires_while_it_waits_gets_its_own_error() {
    let fixture = AssemblyClock::new().await;
    let first = fixture.expiring_put("first", ASSEMBLY_MS / 2).await;
    let waits = fixture.expiring_put("waits", ASSEMBLY_MS * 3 / 2).await;
    let first_batch_at_ms = fixture.clock.now_ms();
    let [append, first, waits] =
        <[_; 3]>::try_from(fixture.admit_batch(vec![append_to_a("append"), first, waits]))
            .expect("three receivers");
    assert_eq!(recv_error_code(first).await, ErrorCode::ContentNotPrepared);
    assert_eq!(recv_error_code(waits).await, ErrorCode::ContentNotPrepared);
    let append = recv_commit(append, "append").await;
    assert_eq!(append.committed_seq, CommitSeq(4));
    assert_eq!(append.committed_at_ms, first_batch_at_ms + 2 * ASSEMBLY_MS);
    fixture.publisher.wait_for_worker().await;
}

/// Checks that a session close waits for the commits that a batch whose
/// content proof expired sent back to the queue, and that they commit
/// before the close returns, as commits that a full WAL object left out
/// do.
#[tokio::test]
async fn a_close_waits_for_the_commits_that_an_expired_proof_sent_back() {
    let fixture = AssemblyClock::new().await;
    let expiring = fixture.expiring_put("expires", ASSEMBLY_MS / 2).await;
    let [append, expired, after] = <[_; 3]>::try_from(fixture.admit_batch(vec![
        append_to_a("append"),
        expiring,
        CommitCandidate::new(create_directory_request("after", "after")),
    ]))
    .expect("three receivers");
    let report = fixture.namespace.clone().close().await;
    assert_eq!(report.closed.map(|closed| closed.drained_commits), Some(3));
    assert_eq!(
        recv_error_code(expired).await,
        ErrorCode::ContentNotPrepared
    );
    assert_eq!(
        recv_commit(append, "append").await.committed_seq,
        CommitSeq(4)
    );
    assert_eq!(
        recv_commit(after, "after").await.committed_seq,
        CommitSeq(5)
    );
}

/// Checks that a commit whose preparation panics in a batch whose content
/// proof then expires gets `server_error` after one preparation, and that
/// `loonfs.publisher.panics` records the panic once. The commit accepted
/// beside them goes back to the queue and commits in the next batch, which
/// doesn't prepare the panicking commit again.
#[tokio::test]
async fn a_batch_whose_proof_expires_keeps_a_preparation_panic() {
    let fixture = AssemblyClock::new().await;
    let expiring = fixture.expiring_put("expires", ASSEMBLY_MS / 2).await;
    fixture.store.arm();
    let [panicked, expired, after] = <[_; 3]>::try_from(fixture.admit_batch(vec![
        panicking(),
        expiring,
        CommitCandidate::new(create_directory_request("after", "after")),
    ]))
    .expect("three receivers");
    let error = panicked
        .await
        .expect("result")
        .expect_err("the preparation panicked");
    assert_preparation_panicked(&error);
    assert_eq!(
        recv_error_code(expired).await,
        ErrorCode::ContentNotPrepared
    );
    assert_eq!(
        recv_commit(after, "after").await.committed_seq,
        CommitSeq(4)
    );
    assert_eq!(
        fixture.store.attempts(),
        1,
        "the panicking commit is prepared once"
    );
    assert_eq!(counter(&fixture.recorder, "loonfs.publisher.panics"), 1);
    fixture.publisher.wait_for_worker().await;
}
