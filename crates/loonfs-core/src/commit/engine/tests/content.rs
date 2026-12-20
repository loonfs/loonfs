//! Publication deadlines for completed content.

use super::*;
use crate::limits::{COMPLETED_CONTENT_GRACE_MS, COMPLETED_UPLOAD_ADMISSION_WINDOW_MS};
use crate::test_support::WriterAt;
use crate::upload::complete::CompletedUpload;
use loonfs_objectstore::keys::{boundary, content_blob, wal_prefix};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::stores::{
    BlockingStore, KeyPredicate, MetadataMapStore, OperationSelector,
};
use loonfs_types::CompleteUploadBody;
use loonfs_types::{AbsolutePath, DestinationBehavior};
use std::assert_matches;
use std::sync::atomic::{AtomicU64, Ordering};
use tempfile::tempdir;

#[derive(Debug, Default)]
struct PublicationTimer(AtomicU64);

impl MonotonicTimer for PublicationTimer {
    fn monotonic_now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn context(now_ms: u64) -> WriterAt {
    crate::test_support::writer_at("writer", now_ms)
}

async fn completed_upload<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    context: &WriterAt,
) -> CompletedUpload {
    let live_context = crate::test_support::manifest_context(store, namespace_id).await;
    let upload = crate::test_support::NamespaceFixture::new(store, namespace_id, context)
        .engine()
        .begin_upload(&live_context, &loonfs_test_support::test_actor())
        .await
        .expect("begin upload");
    crate::test_support::NamespaceFixture::new(
        store,
        namespace_id,
        &crate::test_support::writer_at("test-writer", context.now_ms),
    )
    .engine()
    .upload_content(
        &live_context,
        &upload.upload_id,
        b"completed content",
        &loonfs_test_support::test_actor(),
    )
    .await
    .expect("stage upload");
    let completed = crate::test_support::NamespaceFixture::new(store, namespace_id, context)
        .engine()
        .complete_upload(
            &live_context,
            &upload.upload_id,
            CompleteUploadBody::ServiceProxied {},
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("complete upload");
    completed
}

fn put_candidate(completed: &CompletedUpload) -> CommitCandidate {
    named_put_candidate(completed, "publish-content", "content")
}

/// Returns a put of `completed`'s content at `/{name}` under `commit_id`.
fn named_put_candidate(
    completed: &CompletedUpload,
    commit_id: &str,
    name: &str,
) -> CommitCandidate {
    CommitCandidate::prepared(
        CommitIntent::single(
            CommitId::parse(commit_id).expect("commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse(format!("/{name}")).expect("path"),
                content: loonfs_types::FileContent::Ref(completed.prepared.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        ),
        vec![completed.prepared.clone()],
    )
}

#[tokio::test]
async fn a_completed_upload_token_cannot_publish_after_namespace_deletion() {
    use crate::content::{mint_content_token, verify_content_token};
    use loonfs_test_support::clock::ManualClock;
    use loonfs_test_support::stores::RecordingStore;

    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("deleted-token").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let clock = Arc::new(ManualClock::new(1_000));
    let setup = context(clock.now_ms());
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");
    let completed = completed_upload(&store, &namespace_id, &setup).await;
    let live_context = crate::test_support::manifest_context(&store, &namespace_id).await;
    let token = mint_content_token(
        "secret",
        completed.evidence.as_ref().expect("completed evidence"),
        clock.now_ms(),
    )
    .expect("mint token");
    clock.advance_ms(1);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(clock.now_ms()))
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &namespace_id),
            Default::default(),
        )
        .await
        .expect("delete");
    let prepared = verify_content_token(
        "secret",
        &live_context.read_basis().head().namespace_id,
        &token,
        clock.now_ms(),
    )
    .expect("token remains valid");
    let candidate =
        CommitCandidate::prepared(put_candidate(&completed).intent().clone(), vec![prepared]);
    let mut engine = NamespaceCommitEngine::new(
        crate::NamespaceStore {
            timer: clock.clone(),
            ..crate::test_support::namespace_store(&store, &namespace_id)
        },
        context(clock.now_ms()).writer_id.clone(),
    );
    store.reset();
    let result = engine
        .publish_batch_alone(
            vec![candidate],
            &OperationClock::start(clock.now_ms(), clock.clone()),
        )
        .await;
    assert_matches!(
        &result.results[..],
        [Err(CoreError::NamespaceDeleted { .. })]
    );
    assert_eq!(store.counts().puts, 0);
}

#[tokio::test]
async fn content_reclaimed_during_view_load_cannot_be_published() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(boundary(&namespace_id)),
        OperationSelector::Read,
    );
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");
    let completed = completed_upload(&store, &namespace_id, &setup).await;
    let pool_id = crate::test_support::load_pool_id(&store, &namespace_id).await;
    let content_key = content_blob(&pool_id, &completed.prepared.content_ref().content_id);
    let publication = context(setup.now_ms + COMPLETED_UPLOAD_ADMISSION_WINDOW_MS - 1);
    let reclaimed = context(setup.now_ms + COMPLETED_CONTENT_GRACE_MS + 1);
    let timer = Arc::new(PublicationTimer::default());
    let mut engine = NamespaceCommitEngine::new(
        crate::NamespaceStore {
            timer: timer.clone(),
            ..crate::test_support::namespace_store(&store, &namespace_id)
        },
        publication.writer_id.clone(),
    );
    engine.claim_alone().await.expect("acquire writer");
    engine.invalidate_projection();
    let head_before = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("head");
    store.block_next();
    let batch = OperationClock::start(publication.now_ms, timer.clone());
    let publish = engine.publish_batch_alone(vec![put_candidate(&completed)], &batch);
    let collect = async {
        store.wait_until_blocked().await;
        timer
            .0
            .store(reclaimed.now_ms - publication.now_ms, Ordering::SeqCst);
        let aged = MetadataMapStore::aged(&store, KeyPredicate::content_blob());
        crate::test_support::pool_store(&aged, &pool_id)
            .gc(None, &reclaimed.clock())
            .await
            .expect("gc removes the session record");
        let report = crate::test_support::pool_store(&aged, &pool_id)
            .gc(None, &reclaimed.clock())
            .await
            .expect("gc reclaims the content");
        assert_eq!(report.deleted.content_objects, 1);
        assert!(store
            .head(&content_key)
            .await
            .expect("content head")
            .is_none());
        store.release();
    };
    let (result, ()) = futures::join!(publish, collect);
    // The view load ends more than the publication budget after the batch's
    // commit time, so the batch stops at its budget check, before it checks
    // the content's evidence.
    assert_matches!(
        result.results[0],
        Err(CoreError::MetadataPublicationBudgetExceeded { .. }),
        "reclaimed content must not publish"
    );
    let head_after = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("head");
    assert_eq!(head_after.seq, head_before.seq);
    assert_eq!(head_after.wal_no, head_before.wal_no);
    assert_eq!(
        store
            .list_prefix(&wal_prefix(&namespace_id))
            .await
            .expect("WAL objects")
            .len(),
        1
    );
}

#[tokio::test]
async fn content_evidence_that_expires_during_the_view_load_ends_the_batch() {
    assert_expired_content_ends_the_batch(2).await;
}

/// Checks that the check before the put refuses content whose evidence
/// expires exactly when the view load ends, the publication budget after the
/// batch's commit time, the latest time at which the batch still publishes.
#[tokio::test]
async fn content_evidence_that_expires_at_the_budget_ends_the_batch() {
    assert_expired_content_ends_the_batch(crate::limits::METADATA_PUBLICATION_BUDGET_MS).await;
}

/// Checks that a batch in which two candidates' evidence expires when its
/// view load ends, `elapsed_ms` after its commit time, sends no put, refuses
/// both of those candidates with their own errors, keeps the replay of a
/// receipt, and leaves the other candidate out, and that the next batch
/// publishes that candidate with its own commit time.
async fn assert_expired_content_ends_the_batch(elapsed_ms: u64) {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("retry-expiry").expect("namespace id");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(boundary(&namespace_id)),
        OperationSelector::Read,
    );
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");
    let completed = completed_upload(&store, &namespace_id, &setup).await;
    let also_completed = completed_upload(&store, &namespace_id, &setup).await;
    let timer = Arc::new(PublicationTimer::default());
    let mut engine = NamespaceCommitEngine::new(
        crate::NamespaceStore {
            timer: timer.clone(),
            ..crate::test_support::namespace_store(&store, &namespace_id)
        },
        setup.writer_id.clone(),
    );
    let replay = CommitCandidate::new(create_directory_request("original", "original"));
    let original = engine
        .publish_batch_alone(
            vec![replay.clone()],
            &OperationClock::start(setup.now_ms, timer.clone()),
        )
        .await
        .results
        .remove(0)
        .expect("original commit");
    let head_before = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("head");
    engine.invalidate_projection();
    // Both proofs are valid until `elapsed_ms` after the batch's commit time.
    let publication = context(setup.now_ms + COMPLETED_UPLOAD_ADMISSION_WINDOW_MS - elapsed_ms);
    let expired = put_candidate(&completed);
    let also_expired = named_put_candidate(&also_completed, "also-expired", "also-expired");
    let later = CommitCandidate::new(create_directory_request("later", "later"));
    store.block_next();
    let candidates = vec![expired, later, also_expired, replay];
    let batch = OperationClock::start(publication.now_ms, timer.clone());
    // Admission checks the proofs at the batch's start, and the check before
    // the put finds them expired after the view load.
    let publish = engine.publish_batch_alone(&candidates, &batch);
    let advance = async {
        store.wait_until_blocked().await;
        // Reach the proofs' deadline during the view load only.
        timer.0.store(elapsed_ms, Ordering::SeqCst);
        store.release();
    };
    let (result, ()) = futures::join!(publish, advance);
    // Each expired candidate's error names its own content.
    let content_id =
        |completed: &CompletedUpload| completed.prepared.content_ref().content_id.clone();
    assert_ne!(content_id(&completed), content_id(&also_completed));
    for (result, completed) in [
        (&result.results[0], &completed),
        (&result.results[2], &also_completed),
    ] {
        assert_matches!(
            result,
            Err(CoreError::ContentPreparation(
                crate::publish::ContentPreparationError::ContentNotPrepared { content_id: refused }
            )) if *refused == content_id(completed)
        );
    }
    assert_matches!(result.results[1], Err(CoreError::LeftForNextBatch));
    assert_eq!(result.results[3].as_ref().expect("replay"), &original);
    let head_unchanged = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("head");
    assert_eq!(
        (head_unchanged.seq, head_unchanged.wal_no),
        (head_before.seq, head_before.wal_no),
        "the batch sent no put"
    );
    let next_at_ms = publication.now_ms + elapsed_ms;
    let result = engine
        .publish_batch_alone(
            &candidates[1..2],
            &OperationClock::start(next_at_ms, timer.clone()),
        )
        .await;
    let later = result.results[0]
        .as_ref()
        .expect("the next batch publishes it");
    assert_eq!(later.commit().committed_seq, CommitSeq(2));
    assert_eq!(later.commit().committed_at_ms, next_at_ms);
    let head_after = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("head");
    assert_eq!(head_after.seq, CommitSeq(2));
    assert_eq!(
        head_after.wal_no,
        head_before.wal_no.successor().expect("next")
    );
    assert_eq!(
        store
            .list_prefix(&wal_prefix(&namespace_id))
            .await
            .expect("WAL")
            .len(),
        3
    );
    drop(engine);
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let reopened = namespace
        .load_current_metadata_view()
        .await
        .expect("reopen");
    let access = crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service);
    assert_eq!(
        reopened
            .resolve_path(
                "/content",
                loonfs_types::options::AttributeInclusion::Omit,
                &access
            )
            .await
            .expect_err("expired content was not published")
            .code(),
        loonfs_types::ErrorCode::PathNotFound
    );
    reopened
        .resolve_path(
            "/later",
            loonfs_types::options::AttributeInclusion::Omit,
            &access,
        )
        .await
        .expect("valid peer published");
}

#[tokio::test]
async fn content_expiring_after_the_put_starts_does_not_undo_the_commit() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::Put,
    );
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");
    let completed = completed_upload(&store, &namespace_id, &setup).await;
    let timer = Arc::new(PublicationTimer::default());
    let mut engine = NamespaceCommitEngine::new(
        crate::NamespaceStore {
            timer: timer.clone(),
            ..crate::test_support::namespace_store(&store, &namespace_id)
        },
        setup.writer_id.clone(),
    );
    let replay = CommitCandidate::new(create_directory_request("original", "original"));
    let original = engine
        .publish_batch_alone(
            vec![replay.clone()],
            &OperationClock::start(setup.now_ms, timer.clone()),
        )
        .await
        .results
        .remove(0)
        .expect("original commit");
    let head_before = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("head");
    let publication = context(setup.now_ms + COMPLETED_UPLOAD_ADMISSION_WINDOW_MS - 1);
    let put = put_candidate(&completed);
    let later = CommitCandidate::new(create_directory_request("later", "later"));
    store.block_next();
    let batch = OperationClock::start(publication.now_ms, timer.clone());
    let publish = engine.publish_batch_alone(vec![put, later, replay], &batch);
    let advance = async {
        store.wait_until_blocked().await;
        timer.0.store(2, Ordering::SeqCst);
        store.release();
    };
    let (result, ()) = futures::join!(publish, advance);
    assert_eq!(
        result.results[0]
            .as_ref()
            .expect("put")
            .commit()
            .committed_seq,
        CommitSeq(2)
    );
    assert_eq!(
        result.results[1]
            .as_ref()
            .expect("later")
            .commit()
            .committed_seq,
        CommitSeq(3)
    );
    assert_eq!(
        result.results[2].as_ref().expect("independent replay"),
        &original
    );
    let head_after = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("head");
    assert_eq!(head_after.seq, CommitSeq(3));
    assert_eq!(
        head_after.wal_no,
        head_before.wal_no.successor().expect("next")
    );
    assert_eq!(
        store
            .list_prefix(&wal_prefix(&namespace_id))
            .await
            .expect("WAL objects")
            .len(),
        3
    );
    drop(engine);
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let reopened = namespace
        .load_current_metadata_view()
        .await
        .expect("reopen namespace");
    for path in ["/content", "/later"] {
        reopened
            .resolve_path(
                path,
                loonfs_types::options::AttributeInclusion::Omit,
                &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
            )
            .await
            .expect("committed path");
    }
    reopened
        .resolve_path(
            "/original",
            loonfs_types::options::AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("original remains");
}

#[tokio::test]
async fn swap_accepts_any_valid_matching_proof_and_expired_receipt_replays_without_content_io() {
    use crate::compaction::CompactionUnitOutcome;
    use crate::content::{mint_content_token, verify_content_token};
    use crate::segment::MetadataRunPolicy;
    use loonfs_test_support::stores::{RecordedOperation, RecordingStore};
    use std::num::NonZeroUsize;

    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");
    let completed = completed_upload(&store, &namespace_id, &setup).await;
    let unused = completed_upload(&store, &namespace_id, &setup).await;
    let live_context = crate::test_support::manifest_context(&store, &namespace_id).await;
    let mut proofs = vec![completed.prepared.clone()];
    for upload in [&completed, &unused] {
        let token = mint_content_token(
            "secret",
            upload.evidence.as_ref().expect("evidence"),
            setup.now_ms,
        )
        .expect("mint");
        proofs.push(
            verify_content_token(
                "secret",
                &live_context.read_basis().head().namespace_id,
                &token,
                setup.now_ms,
            )
            .expect("prepare token"),
        );
    }
    let candidate =
        CommitCandidate::prepared(put_candidate(&completed).intent().clone(), proofs.clone());
    let metadata = CommitCandidate::prepared(
        create_directory_request("metadata", "metadata"),
        proofs[1..].to_vec(),
    );
    let publication = context(setup.now_ms + COMPLETED_UPLOAD_ADMISSION_WINDOW_MS - 1);
    let timer = Arc::new(PublicationTimer::default());
    let mut engine = NamespaceCommitEngine::new(
        crate::NamespaceStore {
            timer: timer.clone(),
            ..crate::test_support::namespace_store(&store, &namespace_id)
        },
        publication.writer_id.clone(),
    );
    store.reset();
    let result = engine
        .publish_batch_alone(
            vec![candidate.clone(), metadata],
            &OperationClock::start(publication.now_ms, timer.clone()),
        )
        .await;
    let original = result.results[0]
        .as_ref()
        .expect("proof is valid one millisecond before its deadline")
        .commit()
        .clone();
    result.results[1]
        .as_ref()
        .expect("unused proofs do not constrain metadata");
    assert_eq!(original.committed_at_ms, publication.now_ms);
    assert!(
        !original.events.is_empty(),
        "a new commit returns its events"
    );
    assert!(
        store.snapshot().iter().all(|operation| !matches!(
            loonfs_objectstore::layout::parse_object_key(operation.key()),
            Some(key)
                if key.family() == loonfs_objectstore::layout::DurableObjectFamily::ContentBlob
        )),
        "{:?}",
        store.snapshot()
    );
    engine.fold().await.expect("fold commits");
    let compaction = crate::NamespaceWriterEngine::writer(
        crate::NamespaceStore {
            run_policy: MetadataRunPolicy {
                max_delta_runs: NonZeroUsize::MIN,
                ..MetadataRunPolicy::default()
            },
            ..crate::test_support::namespace_store(&store, &namespace_id)
        },
        publication.writer_id.clone(),
    );
    loop {
        let outcome = compaction
            .compact_in_session(&mut engine)
            .await
            .expect("compact metadata");
        if matches!(outcome, CompactionUnitOutcome::Published { .. }) {
            continue;
        }
        assert_matches!(
            outcome,
            CompactionUnitOutcome::NotNeeded,
            "unexpected compaction outcome: {outcome:?}"
        );
        break;
    }
    let expired = context(setup.now_ms + COMPLETED_CONTENT_GRACE_MS + 1);
    let later = CommitCandidate::new(create_directory_request("later", "later"));
    store.reset();
    let replay = engine
        .publish_batch_alone(
            vec![candidate, later],
            &OperationClock::start(expired.now_ms, timer.clone()),
        )
        .await;
    assert_eq!(
        replay.results[0].as_ref().expect("durable replay").commit(),
        &original
    );
    replay.results[1].as_ref().expect("new metadata commit");
    assert!(
        store.snapshot().iter().all(|operation| {
            let family = loonfs_objectstore::layout::parse_object_key(operation.key())
                .map(|key| key.family());
            let reads_wal = matches!(
                operation,
                RecordedOperation::Get {
                    result_bytes: 1..,
                    ..
                } | RecordedOperation::GetWithMetadata {
                    result_bytes: 1..,
                    ..
                }
            ) && family
                == Some(loonfs_objectstore::layout::DurableObjectFamily::WalObject);
            family != Some(loonfs_objectstore::layout::DurableObjectFamily::ContentBlob)
                && !reads_wal
        }),
        "{:?}",
        store.snapshot()
    );
}

#[tokio::test]
async fn retained_evidence_minting_stops_at_the_upload_issuance_deadline() {
    use crate::content::mint_content_token;
    use crate::limits::{COMPLETED_UPLOAD_RECEIPT_WINDOW_MS, CONTENT_RECEIPT_TTL_MS};

    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");
    let completed = completed_upload(&store, &namespace_id, &setup).await;
    let evidence = completed.evidence.expect("eligible evidence");
    let deadline_ms = setup.now_ms + COMPLETED_UPLOAD_RECEIPT_WINDOW_MS;
    for now_ms in [setup.now_ms, deadline_ms - 1] {
        let token = mint_content_token("secret", &evidence, now_ms).expect("eligible mint");
        let payload =
            loonfs_types::decode_token_bytes(token.token.split_once('.').expect("signed token").0)
                .expect("payload");
        let payload: serde_json::Value = serde_json::from_slice(&payload).expect("token payload");
        let expires_at_ms = payload["token"]["expires_at_ms"].as_u64().expect("expiry");
        assert_eq!(expires_at_ms, now_ms + CONTENT_RECEIPT_TTL_MS);
        assert!(expires_at_ms <= setup.now_ms + COMPLETED_UPLOAD_ADMISSION_WINDOW_MS);
    }
    for now_ms in [deadline_ms, setup.now_ms + COMPLETED_CONTENT_GRACE_MS * 2] {
        assert_eq!(
            mint_content_token("secret", &evidence, now_ms),
            Err(ContentTokenError::Expired)
        );
    }
}

#[tokio::test]
async fn a_commit_after_an_embedded_writes_admission_window_is_refused_and_writes_nothing() {
    use crate::limits::OWNED_STAGING_ADMISSION_WINDOW_MS;
    use loonfs_test_support::stores::RecordingStore;

    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("expired-owned").expect("namespace id");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");
    let live_context = crate::test_support::manifest_context(&store, &namespace_id).await;
    let prepared = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .engine()
        .stage_owned_bytes(&live_context, b"embedded content")
        .await
        .expect("stage owned bytes");
    let candidate = CommitCandidate::prepared(
        CommitIntent::single(
            CommitId::parse("publish-owned").expect("commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/content").expect("path"),
                content: loonfs_types::FileContent::Ref(prepared.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        ),
        vec![prepared],
    );
    let timer = Arc::new(PublicationTimer::default());
    let mut engine = NamespaceCommitEngine::new(
        crate::NamespaceStore {
            timer: timer.clone(),
            ..crate::test_support::namespace_store(&store, &namespace_id)
        },
        setup.writer_id.clone(),
    );
    engine.claim_alone().await.expect("acquire writer");
    engine.invalidate_projection();
    store.reset();

    let result = engine
        .publish_batch_alone(
            vec![candidate],
            &OperationClock::start(setup.now_ms + OWNED_STAGING_ADMISSION_WINDOW_MS, timer),
        )
        .await;

    assert_eq!(
        result.results[0]
            .as_ref()
            .expect_err("the proof has expired")
            .code(),
        loonfs_types::ErrorCode::ContentNotPrepared
    );
    assert_eq!(store.counts().puts, 0);
}
