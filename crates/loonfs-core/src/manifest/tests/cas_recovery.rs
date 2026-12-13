//! Numbered publication and retention contracts.

use super::*;
use std::assert_matches;

/// Checks that a manifest put that returns after its publication budget,
/// at a number above the manifest boundary, is published: the boundary read
/// after the put is the check of the put, and no budget check follows it.
#[tokio::test]
async fn a_manifest_put_returning_after_its_budget_is_published() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("manifest-return-budget").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &test_context())
        .create()
        .await
        .expect("create");
    let current = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("current");
    let mut payload = current.payload().clone();
    payload.manifest_no = payload.manifest_no.successor().expect("next manifest");
    let object_key = metadata_manifest_object(&namespace_id, &payload.manifest_no);
    let timer = Arc::new(loonfs_test_support::clock::ManualClock::new(0));
    let deadline = OperationClock::start(0, timer.clone());
    store.reset();
    let store = loonfs_test_support::stores::MetadataMapStore::new(
        store,
        KeyPredicate::exact(&object_key),
        move |metadata| {
            timer.advance_ms(crate::limits::METADATA_PUBLICATION_BUDGET_MS + 1);
            metadata
        },
    );
    let outcome = publish_once_within(&store, payload, &deadline)
        .await
        .expect("a late put above the boundary");
    assert_matches!(outcome, ManifestPublicationOutcome::Published(_));
    let operations = store.inner().snapshot();
    assert_eq!(
        operations
            .iter()
            .rev()
            .map(|operation| operation.key().to_owned())
            .take(2)
            .collect::<Vec<_>>(),
        [boundary(&namespace_id), object_key]
    );
}

#[tokio::test]
async fn a_manifest_put_that_writes_nothing_and_loses_its_answer_has_an_unknown_outcome() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = LocalFsStore::new(directory.path()).expect("store");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &test_context())
        .create()
        .await
        .expect("create");
    let current = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("current");
    let mut payload = current.payload().clone();
    payload.manifest_no = payload.manifest_no.successor().expect("next manifest");
    let object_key = metadata_manifest_object(&namespace_id, &payload.manifest_no);
    let store = FailStore::new(
        store,
        KeyPredicate::exact(&object_key),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::Transport("lost request".to_owned()),
    );
    store.fail_next(1);
    let error = publish_once(&store, payload)
        .await
        .expect_err("a put nobody can confirm has no answer");
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown);
    assert_matches!(
        error,
        CoreError::OutcomeUnknown { object_key: actual_key, .. } if actual_key == object_key
    );
    assert!(store
        .inner()
        .head(&object_key)
        .await
        .expect("head")
        .is_none());
}

/// Checks that a manifest put that succeeds, followed by a read of the
/// manifest boundary that fails, returns `outcome_unknown` for the
/// manifest's key.
#[tokio::test]
async fn a_failed_boundary_read_after_a_put_has_an_unknown_outcome() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(boundary(&namespace_id)),
        OperationSelector::Read,
        InjectedError::Transport("boundary read failed".to_owned()),
    );
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &test_context())
        .create()
        .await
        .expect("bootstrap");
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let basis = namespace
        .load_current_basis(crate::test_support::observed_now())
        .await
        .expect("current");
    let mut payload = basis.manifest().payload().clone();
    payload.manifest_no = ManifestNo(3);
    store.fail_next(1);
    let outcome = namespace
        .publish_manifest_from(
            payload,
            crate::manifest::publish::AddedSegments::WrittenUnderClock,
            &OperationClock::start(0, crate::test_support::std_timer()),
            Some(&basis),
        )
        .await;
    let object_key = metadata_manifest_object(&namespace_id, &ManifestNo(3));
    assert_matches!(
        outcome,
        Err(CoreError::OutcomeUnknown { object_key: actual, .. }) if actual == object_key
    );
    assert_eq!(store.remaining(), 0);
    assert!(store
        .inner()
        .head(&object_key)
        .await
        .expect("the put")
        .is_some());
}

#[tokio::test]
async fn namespace_status_and_change_feed_report_the_floor_at_the_head_after_an_advance() {
    // Retention publishes the floor independently of the head. A reader must
    // not report a floor newer than its head.
    let temp_dir = tempdir().expect("tempdir");
    let inner = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let context = test_context();
    crate::test_support::NamespaceFixture::new(&inner, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap");
    crate::test_support::NamespaceFixture::new(&inner, &namespace_id, &context)
        .write_file_bytes("/docs/hello.txt", b"hello\n", None)
        .await
        .expect("write hello");
    create_snapshot(&crate::test_support::NamespaceFixture::new(
        &inner,
        &namespace_id,
        &context,
    ))
    .await
    .expect("create snapshot");
    crate::test_support::NamespaceFixture::new(
        &inner,
        &namespace_id,
        &crate::test_support::writer_at(
            "test-writer",
            crate::test_support::grace_elapsed_after(context.now_ms),
        ),
    )
    .advance_retention_floor(RetentionTarget::Head {})
    .await
    .expect("advance retention");

    let namespace = crate::test_support::namespace_store(&inner, &namespace_id)
        .load_metadata()
        .await
        .expect("status");
    assert_eq!(namespace.head_seq, CommitSeq(1));
    assert_eq!(namespace.retention_floor_seq, CommitSeq(1));

    let namespace = crate::test_support::namespace_store(&inner, &namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("load feed view");
    let changes = list_changes_after(
        &view,
        loonfs_types::ChangeFeedPosition::after(CommitSeq(1)),
        EffectiveLimit::new(NonZeroU32::new(10).expect("nonzero")),
        loonfs_types::options::CommitSplitting::Whole,
    )
    .await
    .expect("change feed");
    assert_eq!(changes.head_seq, CommitSeq(1));
    assert!(changes.changes.is_empty());
}

/// Checks that two puts of one payload at one number store different bytes,
/// which differ only in the publication ID.
#[tokio::test]
async fn two_puts_of_one_payload_store_different_bytes() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = LocalFsStore::new(directory.path()).expect("store");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &test_context())
        .create()
        .await
        .expect("create");
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let basis = namespace
        .load_current_basis(crate::test_support::observed_now())
        .await
        .expect("current");
    let mut payload = basis.manifest().payload().clone();
    payload.manifest_no = payload.manifest_no.successor().expect("next manifest");
    let mut published = Vec::new();
    for _ in 0..2 {
        let outcome = namespace
            .publish_manifest_from(
                payload.clone(),
                crate::manifest::publish::AddedSegments::WrittenUnderClock,
                &OperationClock::start(0, crate::test_support::std_timer()),
                Some(&basis),
            )
            .await
            .expect("publish");
        let ManifestPublicationOutcome::Published(outcome) = outcome else {
            panic!("the put is published, got {outcome:?}");
        };
        published.push(outcome.into_manifest());
        // The number is free again for the second put.
        store
            .delete(&metadata_manifest_object(
                &namespace_id,
                &payload.manifest_no,
            ))
            .await
            .expect("delete");
    }
    let [first, second] = &published[..] else {
        panic!("two publications");
    };
    assert_ne!(first.manifest(), second.manifest());
    assert_ne!(
        first.payload().publication_id,
        second.payload().publication_id
    );
    let mut second_payload = second.payload().clone();
    second_payload.publication_id = first.payload().publication_id.clone();
    assert_eq!(first.payload(), &second_payload);
}

/// Checks that a successor built as a copy of its predecessor's payload is
/// published with a publication ID of its own.
#[tokio::test]
async fn a_successor_that_copies_its_predecessor_gets_its_own_publication_id() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let store = LocalFsStore::new(directory.path()).expect("store");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &test_context())
        .create()
        .await
        .expect("create");
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let basis = namespace
        .load_current_basis(crate::test_support::observed_now())
        .await
        .expect("current");
    let predecessor = basis.manifest().clone();
    let outcome = namespace
        .publish_manifest_from(
            predecessor.payload().clone(),
            crate::manifest::publish::AddedSegments::WrittenUnderClock,
            &OperationClock::start(0, crate::test_support::std_timer()),
            Some(&basis),
        )
        .await
        .expect("publish a copy");
    let ManifestPublicationOutcome::Published(published) = outcome else {
        panic!("the copy is published, got {outcome:?}");
    };
    let successor = namespace.load_current_manifest().await.expect("current");
    assert_eq!(successor.manifest(), published.manifest().manifest());
    assert_eq!(
        successor.payload().manifest_no,
        predecessor.payload().manifest_no.successor().expect("next")
    );
    assert_ne!(
        successor.payload().publication_id,
        predecessor.payload().publication_id
    );
}

/// Checks that a manifest put whose first send is applied and whose answer
/// is lost is sent again, that the refused resend is settled by the stored
/// bytes, and that the publication then counts as published: the session
/// reads the boundary after it and publishes its next manifest with no
/// other request.
#[tokio::test]
async fn a_manifest_put_whose_answer_is_lost_is_sent_again_and_published() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("resend").expect("namespace");
    let store = Arc::new(loonfs_test_support::stores::ResendingStore::new(
        FailStore::new(
            RecordingStore::new(
                LocalFsStore::new(directory.path()).expect("store"),
                KeyPredicate::any(),
            ),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
            InjectedError::RetryableTransport("lost answer".to_owned()),
        )
        .apply_then_fail(),
    ));
    let context = test_context();
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("create");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(Arc::clone(&store), &namespace_id),
        context.writer_id.clone(),
    );
    let window = |extra| {
        loonfs_types::RetentionWindow::new(2 * crate::limits::GC_GRACE_WINDOW_MS + extra).ok()
    };
    engine
        .set_retention_window(window(1))
        .await
        .expect("claim and publish");
    let claimed = engine.session_status().recorded().expect("recorded");
    let resent = claimed.manifest_no().successor().expect("next manifest");
    let key = metadata_manifest_object(&namespace_id, &resent);
    let recording = store.inner().inner();
    recording.reset();
    store.inner().fail_next(1);
    engine
        .set_retention_window(window(2))
        .await
        .expect("a resend settled by its bytes");
    assert_eq!(
        control_requests(&namespace_id, &recording.take()),
        [
            ("put", key.clone()),
            ("put", key.clone()),
            ("get", key),
            ("get", boundary(&namespace_id))
        ]
    );
    let recorded = engine.session_status().recorded().expect("recorded");
    let stored = crate::test_support::namespace_store(&*store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("stored");
    assert_eq!(recorded.manifest_no(), resent);
    assert_eq!(stored.payload(), recorded.manifest().payload());
    recording.reset();
    engine
        .set_retention_window(window(3))
        .await
        .expect("the next publication");
    let next = resent.successor().expect("next manifest");
    assert_eq!(
        control_requests(&namespace_id, &recording.take()),
        [
            ("put", metadata_manifest_object(&namespace_id, &next)),
            ("get", boundary(&namespace_id))
        ]
    );
}
