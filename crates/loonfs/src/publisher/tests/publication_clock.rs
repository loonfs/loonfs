//! Publications keep wall timestamps paired with the publication clock's
//! origin: a request sent again replays a commit whose content proof has
//! expired since, and a first publish after a slow claim commits.

use super::*;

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
    writer.wait_for_ended_session(&namespace_id).await;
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
    // for ten minutes. The fence put and the commit's put have no time
    // limit, so the publish commits.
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
