//! Receipt recovery after a lost WAL acknowledgment, folding, and collection.

use super::*;
use crate::authorize::{Authorizer, ReadAccess};
use crate::test_support::WriterAt;
use loonfs_test_support::stores::{FailStore, InjectedError, MetadataMapStore, OperationSelector};
use loonfs_types::ErrorCode;
use std::assert_matches;

/// Checks that an inline commit whose WAL put lost its acknowledgment ends
/// the session, and that the request sent again in a new session, after the
/// commit is folded and its WAL object collected, replays the original commit
/// from its receipt, as it does after a restart, and that a changed request
/// with the same commit ID returns `commit_id_reuse_conflict`.
#[tokio::test]
async fn inline_retry_after_lost_ack_and_wal_collection_replays_the_original_commit() {
    let (_directory, store, engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let put_commit = candidate(
        "lost-ack",
        vec![inline(Bytes::from_static(b"durable bytes"))],
    );
    let original = put_commit.inline_content()[0].clone();
    let failed = FailStore::new(
        store.clone(),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::Transport("lost WAL acknowledgment".into()),
    )
    .apply_then_fail();
    failed.fail_next(1);
    // The writer session publishes through the store that loses the
    // acknowledgment, which passes later requests through to `store`.
    let mut engine = NamespaceCommitEngine {
        namespace: crate::test_support::namespace_store(&failed, &namespace_id),
        writer_id: engine.writer_id,
        lane: engine.lane.clone(),
        position: engine.position,
    };
    let error = engine
        .publish_batch_alone([put_commit], &context.clock())
        .await
        .results
        .pop()
        .expect("result")
        .expect_err("the successful write has an unknown outcome");
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown);
    assert_eq!(failed.attempts(), 1);
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("committed view");
    assert_eq!(view.head().seq, CommitSeq(1));
    drop(view);

    // Remove the physical evidence from WAL before the client retries. The
    // folded receipt and commit record must supply the original result.
    assert_eq!(
        namespace
            .fold_as_test_writer()
            .await
            .expect("fold the commit")
            .response
            .outcome,
        FoldWalOutcome::Published
    );
    let aged = MetadataMapStore::aged(
        store.clone(),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    );
    let report = crate::test_support::namespace_store(&aged, &namespace_id)
        .gc(&WriterAt {
            now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
            ..context.clone()
        }
        .clock())
        .await
        .expect("collect folded WAL");
    // The fences of the session's claim and of the fold's claim stay, and
    // the commit object goes.
    assert_eq!(report.deleted.wal_objects, 1);
    assert_eq!(report.retained.fences, 2);
    assert!(crate::test_support::commit_wal_keys(&store, &namespace_id)
        .await
        .is_empty());

    // Inline retry identity is based on bytes, not the newly allocated ID.
    let retried_value = inline(original.bytes().clone());
    assert_ne!(original.content_ref(), retried_value.content_ref());
    let retry = candidate("lost-ack", vec![retried_value]);
    store.reset();
    // The lost acknowledgment ended the session's epoch and the session, so
    // the session starts no unit, and the retry is sent in a new session.
    assert_matches!(
        publish(&mut engine, &context, retry.clone()).await,
        Err(CoreError::WriterSessionClosed { .. })
    );
    assert_no_writes(&store);
    drop(engine);
    let mut next = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context.writer_id.clone(),
    );
    let committed = publish(&mut next, &context, retry.clone())
        .await
        .expect("recover the original receipt");
    assert_eq!(committed.committed_seq, CommitSeq(1));
    let original = committed_values(&committed, vec![original]).remove(0);
    assert_eq!(committed.committed_at_ms, context.now_ms);
    // The new session claims a new epoch and puts a fence before the retry
    // finds the receipt, and the retry writes no commit.
    assert!(crate::test_support::commit_wal_keys(&store, &namespace_id)
        .await
        .is_empty());

    drop(next);
    let mut restarted = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context.writer_id.clone(),
    );
    restarted
        .load_position_alone()
        .await
        .expect("new writer fence");
    store.reset();
    assert_eq!(
        publish(&mut restarted, &context, retry)
            .await
            .expect("replay after restart"),
        committed
    );
    let changed = candidate(
        "lost-ack",
        vec![inline(Bytes::from_static(b"changed bytes"))],
    );
    assert_matches!(
        publish(&mut restarted, &context, changed).await,
        Err(CoreError::CommitIdReuseConflict { .. })
    );
    assert_no_writes(&store);

    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("fresh view");
    assert_eq!(view.head().seq, CommitSeq(1));
    let file = view
        .read_file_bytes("/lost-ack-0", None, &ReadAccess::live(Authorizer::Service))
        .await
        .expect("original bytes survive collection");
    assert_eq!(file.bytes.as_slice(), original.bytes().as_ref());
    let entry = view
        .resolve_path(
            "/lost-ack-0",
            AttributeInclusion::Omit,
            &ReadAccess::live(Authorizer::Service),
        )
        .await
        .expect("original reference");
    assert_matches!(
        entry.kind,
        PathEntryKind::File { content_ref: Some(content_ref), .. }
            if content_ref == *original.content_ref()
    );
}
