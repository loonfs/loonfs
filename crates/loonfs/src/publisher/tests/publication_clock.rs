//! Runtime retries keep wall timestamps paired with the retry clock's origin
//! and re-plan an attempt whose publish budget expired.

use super::*;

async fn publish_after_retry_delay(
    remaining_ms: u64,
    apply_then_fail: bool,
) -> crate::Result<Commit> {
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
                // Both wall and monotonic time advance together. Only the first
                // matching put fails; the retry itself consumes no further time.
                delayed.set_ms(delay_until.load(AtomicOrdering::SeqCst));
                true
            } else {
                false
            }
        },
        InjectedError::Transport("publication response unavailable".to_owned()),
    );
    let store = Arc::new(if apply_then_fail {
        store.apply_then_fail()
    } else {
        store
    });
    let writer = TestCore {
        timer: clock.clone(),
        wall_clock: clock.clone(),
        ..TestCore::unpaced()
    }
    .writer(store.clone())
    .await;
    writer
        .create_namespace(&namespace_id, &loonfs_test_support::test_actor())
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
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
    publisher.submit(candidate).await
}

#[tokio::test]
async fn runtime_retry_does_not_expire_a_still_valid_content_proof() {
    publish_after_retry_delay(15, false)
        .await
        .expect("ten milliseconds of retry time must not consume fifteen milliseconds of validity");
}

#[tokio::test]
async fn runtime_retry_preserves_uncertainty_when_the_content_proof_expires() {
    let error = publish_after_retry_delay(5, false)
        .await
        .expect_err("an expired proof cannot resolve the earlier publication outcome");
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown);
}

#[tokio::test]
async fn runtime_retry_replays_a_published_commit_after_its_content_proof_expires() {
    publish_after_retry_delay(5, true)
        .await
        .expect("expiry after the put starts must not undo the published commit");
}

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
    let (_session, publisher) = session_publisher(
        store.clone(),
        &namespace_id,
        TestCore {
            timer: clock.clone(),
            ..TestCore::unpaced()
        },
    )
    .await;
    // The claim's first WAL read, which follows its manifest put, is held
    // for ten minutes. The fence put and the commit's put have no time
    // limit, so the publish commits.
    store.block_next();
    let (published, ()) = futures::join!(
        publisher.submit(CommitCandidate::new(create_directory_request(
            "first", "first"
        ))),
        async {
            store.wait_until_blocked().await;
            clock.set_ms(10 * 60 * 1000);
            store.release();
        }
    );
    assert_eq!(
        published
            .expect("the publish commits after the slow claim")
            .committed_seq,
        CommitSeq(1)
    );
}
