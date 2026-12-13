//! Numbered WAL verification and fence reclamation contracts.

#![allow(
    clippy::disallowed_methods,
    reason = "this module tests the physical WAL boundary directly"
)]

use crate::commit::engine::{CommitCandidate, NamespaceCommitEngine};
use crate::test_support::WriterAt;
use crate::time::OperationClock;
use loonfs_objectstore::keys::{metadata_manifest_object, wal_object, wal_prefix};
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_objectstore::{local_fs_store::LocalFsStore, ObjectStore};
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::stores::{
    replace_object, BlockingStore, ConcurrencyWatchStore, FailStore, InjectedError, KeyPredicate,
    MetadataMapStore, OperationSelector, RecordedOperation, RecordingStore,
};
use loonfs_types::format::wal::{
    decode_wal_object_envelope_zstd, encode_wal_object_envelope_zstd, WalObjectBody,
};
use loonfs_types::options::AttributeInclusion;
use loonfs_types::{
    CommitId, CommitSeq, ErrorCode, ManifestNo, NamespaceId, WalNo, WriterEpoch, WriterId,
};
use std::assert_matches;
use std::sync::Arc;
use tempfile::tempdir;

fn context(now_ms: u64) -> crate::test_support::WriterAt {
    crate::test_support::writer_at("writer", now_ms)
}

/// Appends the head of a CBOR item of major type `major` whose argument is
/// `value`, in its shortest form.
fn push_cbor_head(out: &mut Vec<u8>, major: u8, value: u64) {
    let major = major << 5;
    if value < 24 {
        out.push(major | u8::try_from(value).expect("an argument below 24 fits a byte"));
    } else if let Ok(value) = u8::try_from(value) {
        out.extend([major | 24, value]);
    } else if let Ok(value) = u16::try_from(value) {
        out.push(major | 25);
        out.extend(value.to_be_bytes());
    } else if let Ok(value) = u32::try_from(value) {
        out.push(major | 26);
        out.extend(value.to_be_bytes());
    } else {
        out.push(major | 27);
        out.extend(value.to_be_bytes());
    }
}

/// Appends a CBOR text string.
fn push_cbor_text(out: &mut Vec<u8>, text: &str) {
    push_cbor_head(out, 3, u64::try_from(text.len()).expect("a short text"));
    out.extend(text.as_bytes());
}

/// Returns the stored bytes of a WAL object with no records and a
/// `retention_floor_seq` field, the shape of a floor object, which the
/// format doesn't define. The test writes the CBOR itself, because the
/// encoder can't write that field.
fn floor_object_bytes(
    fence: &loonfs_types::format::wal::WalObjectPayload,
    wal_no: WalNo,
) -> Vec<u8> {
    let mut payload = Vec::new();
    push_cbor_head(&mut payload, 5, 6);
    push_cbor_text(&mut payload, "namespace_id");
    push_cbor_text(&mut payload, fence.namespace_id.as_str());
    for (field, value) in [
        ("wal_no", wal_no.0),
        ("writer_epoch", fence.writer_epoch.0),
        ("head_seq", fence.head_seq.0),
    ] {
        push_cbor_text(&mut payload, field);
        push_cbor_head(&mut payload, 0, value);
    }
    push_cbor_text(&mut payload, "records");
    push_cbor_head(&mut payload, 4, 0);
    push_cbor_text(&mut payload, "retention_floor_seq");
    push_cbor_head(&mut payload, 0, fence.head_seq.0);

    let mut document = Vec::new();
    push_cbor_head(&mut document, 5, 4);
    push_cbor_text(&mut document, "kind");
    push_cbor_text(&mut document, "wal_object");
    push_cbor_text(&mut document, "format_version");
    push_cbor_head(&mut document, 0, 1);
    push_cbor_text(&mut document, "payload_digest");
    push_cbor_text(
        &mut document,
        loonfs_types::sha256_digest(&payload).as_str(),
    );
    push_cbor_text(&mut document, "payload");
    push_cbor_head(
        &mut document,
        2,
        u64::try_from(payload.len()).expect("a short payload"),
    );
    document.extend(payload);
    zstd::stream::encode_all(document.as_slice(), 3).expect("compress")
}

/// Checks that a WAL object with a retention floor, a floor object, in a
/// namespace's tail makes a read of the namespace return
/// `namespace_corrupt`, as any WAL object that the format doesn't define
/// does, because the decoder rejects the unknown field.
#[tokio::test]
async fn a_floor_object_in_a_tail_is_namespace_corrupt() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("verification").expect("namespace");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    crate::test_support::namespace_store(&store, &namespace_id)
        .acquire_writer_epoch(&context(1_000).writer_id)
        .await
        .expect("fence");
    let tip = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("read the head")
        .wal_no;
    let fence = decode_wal_object_envelope_zstd(
        &store
            .get(&wal_object(&namespace_id, &tip), None)
            .await
            .expect("get")
            .expect("fence"),
    )
    .expect("decode the fence")
    .into_payload();
    let wal_no = tip.successor().expect("next WAL number");
    store
        .put_if_absent(
            &wal_object(&namespace_id, &wal_no),
            floor_object_bytes(&fence, wal_no).into(),
        )
        .await
        .expect("put the floor object");

    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_metadata_view()
        .await
        .err()
        .expect("a floor object in the tail is corrupt");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt, "{error:?}");
    assert!(
        format!("{error:?}").contains("retention_floor_seq"),
        "{error:?}"
    );
}

#[tokio::test]
async fn readers_reject_invalid_numbers_epochs_and_sequences() {
    let directory = tempfile::tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("verification").expect("namespace");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    for _ in 0..2 {
        crate::test_support::namespace_store(&store, &namespace_id)
            .acquire_writer_epoch(&context(1_000).writer_id)
            .await
            .expect("fence");
    }
    let key = wal_object(&namespace_id, &WalNo(2));
    let original =
        decode_wal_object_envelope_zstd(&store.get(&key, None).await.expect("get").expect("fence"))
            .expect("decode");

    for changed in 0..4 {
        let mut payload = original.payload().clone();
        match changed {
            0 => payload.wal_no = WalNo(1),
            1 => payload.writer_epoch = WriterEpoch(0),
            2 => payload.writer_epoch = WriterEpoch(3),
            _ => payload.head_seq = CommitSeq(1),
        }
        let bytes = encode_wal_object_envelope_zstd(payload)
            .expect("encode")
            .into_bytes();
        replace_object(&store, &key, bytes.into())
            .await
            .expect("corrupt fixture");
        let error = crate::test_support::namespace_store(&store, &namespace_id)
            .load_current_metadata_view()
            .await
            .err()
            .expect("corruption");
        assert_eq!(
            error.code(),
            ErrorCode::NamespaceCorrupt,
            "case {changed}: {error}"
        );
    }
}

#[tokio::test]
async fn a_cold_anchor_reads_each_wal_object_once() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("hinted-fences").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    );
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context(1_000).writer_id.clone(),
    );
    for number in 0..9 {
        publish(&mut engine, &format!("data-{number}"))
            .await
            .expect("data commit");
    }
    crate::test_support::namespace_store(&store, &namespace_id)
        .acquire_writer_epoch(&context(1_000).writer_id)
        .await
        .expect("first fence");
    crate::test_support::namespace_store(&store, &namespace_id)
        .acquire_writer_epoch(&context(1_000).writer_id)
        .await
        .expect("second fence");
    drop(engine);
    store.reset();

    let anchor = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("cold discovery");
    let tail =
        crate::namespace::read_anchor::project_anchor_tail(&anchor).expect("replay discovery");
    assert_eq!(anchor.read_state.seq, CommitSeq(9));
    assert_eq!(anchor.read_state.wal_no, WalNo(12));
    assert!(tail
        .find_commit_receipt(&CommitId::parse("data-8").expect("commit"))
        .is_some());
    let mut gets = store.take_get_keys();
    gets.sort();
    assert_eq!(
        gets,
        (1..=15)
            .map(|number| wal_object(&namespace_id, &WalNo(number)))
            .collect::<Vec<_>>()
    );
    let absent_reads = gets.len() - anchor.tail.objects().len();
    assert_eq!(absent_reads, 3);
    assert!(absent_reads <= 7);

    let missing = wal_object(&namespace_id, &WalNo(10));
    store
        .delete(&missing)
        .await
        .expect("remove middle WAL object");
    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect_err("gap in discovery window");
    assert_matches!(
        error,
        crate::error::CoreError::ControlObjectLoad(crate::control_object::ControlObjectLoadError::Codec {
            object_key,
            ..
        }) if object_key == missing
    );
}

#[tokio::test]
async fn fences_fold_and_stay_after_a_collection() {
    let directory = tempfile::tempdir().expect("directory");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let namespace_id = NamespaceId::parse("fences").expect("namespace");
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("create");
    // The writer's session claims the namespace, which writes the first
    // fence, and folds it.
    NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        setup.writer_id.clone(),
    )
    .fold()
    .await
    .expect("fold fence");
    crate::test_support::namespace_store(&store, &namespace_id)
        .acquire_writer_epoch(&setup.writer_id)
        .await
        .expect("second fence");
    let current = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("manifest");
    assert_eq!(current.payload().head_seq, CommitSeq(0));
    assert_eq!(current.payload().folded_wal_no, WalNo(1));
    let aged = context(crate::limits::GC_GRACE_WINDOW_MS + 1);
    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect("collect");
    assert_eq!(report.deleted.wal_objects, 0);
    assert_eq!(report.retained.fences, 1);
    assert!(store
        .head(&wal_object(&namespace_id, &WalNo(1)))
        .await
        .expect("first")
        .is_some());
    assert!(store
        .head(&wal_object(&namespace_id, &WalNo(2)))
        .await
        .expect("second")
        .is_some());
    crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_metadata_view()
        .await
        .expect("genesis remains readable");
}

/// Checks that an acquisition whose fence puts keep colliding stops when
/// the acquisition's publication budget runs out, and writes no fence.
#[tokio::test]
async fn fence_retries_end_with_the_acquisition_budget() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("slow-anchor").expect("namespace");
    let timer = Arc::new(ManualClock::new(0));
    let slow_listing = Arc::clone(&timer);
    // Each load of the namespace lists manifest 1.
    let store = FailStore::new(
        MetadataMapStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::exact(metadata_manifest_object(&namespace_id, &ManifestNo(1))),
            move |metadata| {
                slow_listing.advance_ms(crate::limits::METADATA_PUBLICATION_BUDGET_MS / 3 + 1);
                metadata
            },
        ),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::PreconditionFailed,
    );
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("create");
    store.fail_all();
    let error = crate::NamespaceStore {
        timer,
        ..crate::test_support::namespace_store(&store, &namespace_id)
    }
    .acquire_writer(&setup.writer_id)
    .await
    .expect_err("the acquisition runs out of budget");
    assert_matches!(
        error,
        crate::error::CoreError::MetadataPublicationBudgetExceeded { .. }
    );
    // Each load of the namespace takes a third of the budget. The claim's
    // load and the loads after the first two collisions use up the budget,
    // so the check before the third put fails.
    assert_eq!(store.attempts(), 2);
    assert!(store
        .list_prefix(&wal_prefix(&namespace_id))
        .await
        .expect("WAL")
        .is_empty());
}

fn directory(name: &str) -> CommitCandidate {
    CommitCandidate::new(crate::test_support::create_directory_request(name, name))
}

pub(crate) async fn publish<S: ObjectStore>(
    engine: &mut NamespaceCommitEngine<S>,
    name: &str,
) -> crate::error::Result<loonfs_types::Commit> {
    engine
        .publish_batch_alone(vec![directory(name)], &context(1_000).clock())
        .await
        .results
        .remove(0)
        .map(|recorded| recorded.into_commit())
}

#[tokio::test]
async fn a_stale_writer_collides_with_the_fence_and_writes_nothing_else() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("fencing").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    let mut stale = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context(1_000).writer_id,
    );
    publish(&mut stale, "old").await.expect("old writer");
    // A new session of the writer claims the namespace and writes its fence.
    let mut active = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context(1_000).writer_id,
    );
    active.load_position_alone().await.expect("takeover fence");
    store.reset();
    for _ in 0..2 {
        assert_eq!(
            publish(&mut stale, "stale")
                .await
                .expect_err("displaced writer")
                .code(),
            ErrorCode::WriterFenced
        );
    }
    assert_eq!(store.counts().puts, 1);
    assert_eq!(store.counts().compare_and_swaps, 0);
    assert!(store
        .head(&wal_object(&namespace_id, &WalNo(4)))
        .await
        .expect("next")
        .is_none());
    assert_eq!(
        publish(&mut active, "new")
            .await
            .expect("new writer")
            .committed_seq,
        CommitSeq(2)
    );
}

#[tokio::test]
async fn a_number_published_during_a_window_is_read_again_not_reported_missing() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("window-race").expect("namespace");
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_object(&namespace_id, &WalNo(6))),
        OperationSelector::Get,
    );
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context(1_000).writer_id,
    );
    for name in ["one", "two", "three"] {
        publish(&mut engine, name).await.expect(name);
    }
    // WAL 1 through 4 exist. The window 4..7 reads 5 as absent, then 5 and 6
    // are published while the read of 6 is parked, so 6 comes back present.
    store.block_next();
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let (anchor, ()) = futures::join!(
        namespace.load_read_anchor(crate::test_support::observed_now()),
        async {
            store.wait_until_blocked().await;
            for name in ["four", "five"] {
                publish(&mut engine, name).await.expect(name);
            }
            store.release();
        }
    );
    let anchor = anchor.expect("discovery across concurrent publishes");
    assert_eq!(anchor.read_state.wal_no, WalNo(6));
    assert_eq!(anchor.tail.objects().len(), 6);
}

#[tokio::test]
async fn a_bounded_tail_load_overlaps_reads_and_matches_sequential_replay() {
    use super::reader::{load_wal_object, load_wal_tail, WalWalk};
    use crate::in_flight::STORE_READS_IN_FLIGHT;

    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("bounded-replay").expect("namespace");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context(1_000).writer_id,
    );
    for number in 1..20 {
        publish(&mut engine, &format!("directory-{number}"))
            .await
            .expect("publish");
    }
    let mut walk = WalWalk::after(&namespace_id, WalNo(0), CommitSeq(0), WriterEpoch(1));
    let mut sequential = Vec::new();
    for number in 1..=20 {
        let loaded = load_wal_object(&store, &namespace_id, WalNo(number)).await;
        let envelope = loaded
            .envelope
            .expect("sequential load")
            .expect("sequential WAL object");
        sequential.push(
            walk.validate(loaded.object_key, envelope)
                .expect("sequential validation"),
        );
    }
    let watched =
        ConcurrencyWatchStore::new(store, KeyPredicate::prefix(wal_prefix(&namespace_id)));
    let tail = load_wal_tail(
        &watched,
        super::WalTailLoadRequest {
            namespace_id: &namespace_id,
            base_seq: CommitSeq(0),
            head_seq: CommitSeq(19),
            base_wal_no: WalNo(0),
            tip_wal_no: WalNo(20),
            writer_epoch: WriterEpoch(1),
        },
    )
    .await
    .expect("bounded load");

    assert_eq!(watched.reads().total, 20);
    assert!(watched.reads().peak_in_flight > 1);
    assert!(watched.reads().peak_in_flight <= STORE_READS_IN_FLIGHT);
    assert_eq!(tail, super::ValidatedWalTail::new(sequential));
}

#[tokio::test]
async fn a_bounded_tail_load_names_the_missing_wal_object() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("gap").expect("namespace");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context(1_000).writer_id,
    );
    for name in ["one", "two", "three"] {
        publish(&mut engine, name).await.expect(name);
    }
    let missing = wal_object(&namespace_id, &WalNo(3));
    store
        .delete(&missing)
        .await
        .expect("remove the middle WAL object");
    let lowest_missing = wal_object(&namespace_id, &WalNo(2));
    store
        .delete(&lowest_missing)
        .await
        .expect("remove an earlier WAL object");
    let error = super::reader::load_wal_tail(
        &store,
        super::WalTailLoadRequest {
            namespace_id: &namespace_id,
            base_seq: CommitSeq(0),
            head_seq: CommitSeq(3),
            base_wal_no: WalNo(0),
            tip_wal_no: WalNo(4),
            writer_epoch: WriterEpoch(1),
        },
    )
    .await
    .expect_err("a gap below the tip is corruption");
    assert_matches!(
        error,
        super::WalTailLoadError::MissingWalObject { object_key } if object_key == lowest_missing
    );
}

#[tokio::test]
async fn a_fold_and_collection_during_tip_discovery_cannot_reuse_a_wal_number() {
    use loonfs_test_support::stores::MetadataMapStore;
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("tip-gc").expect("namespace");
    let grace = crate::limits::GC_GRACE_WINDOW_MS;
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let store = MetadataMapStore::new(
        store,
        KeyPredicate::new(|key| {
            loonfs_objectstore::layout::manifest_no_of(key)
                .is_some_and(|number| number >= ManifestNo(3))
        }),
        move |mut metadata| {
            metadata.last_modified_at_ms = Some(grace + 1);
            metadata
        },
    );
    let store = BlockingStore::new(
        store,
        KeyPredicate::exact(wal_object(&namespace_id, &WalNo(1))),
        OperationSelector::Read,
    );
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context(1_000).writer_id,
    );
    publish(&mut engine, "seed").await.expect("seed");
    let position = engine
        .writer_position()
        .expect("the position after the seed");
    let lane = engine.publication_lane();
    engine.invalidate_projection();
    store.block_next();
    let (published, ()) = futures::join!(publish(&mut engine, "after-gc"), async {
        store.wait_until_blocked().await;
        // The fold and the window change are publications of the session's
        // lane, which its runtime publishes while the commit has the engine.
        let namespace = crate::test_support::namespace_store(store.inner(), &namespace_id);
        namespace
            .fold_wal_tail_in_lane(&position, &lane, &context(1_000).clock())
            .await
            .expect("fold old WAL");
        // A manifest after the fold, so the fold's manifest isn't current.
        namespace.change_retention_window_in_lane(&lane).await;
        let aged = WriterAt {
            now_ms: grace + 1,
            ..context(1_000)
        };
        crate::test_support::namespace_store(store.inner(), &namespace_id)
            .gc(&aged.clock())
            .await
            .expect("collect old WAL");
        // The collection keeps the fence and deletes the seed's commit object.
        assert!(store
            .inner()
            .head(&wal_object(&namespace_id, &WalNo(1)))
            .await
            .expect("old fence")
            .is_some());
        assert!(store
            .inner()
            .head(&wal_object(&namespace_id, &WalNo(2)))
            .await
            .expect("old commit")
            .is_none());
        store.release();
    });
    assert_eq!(
        published
            .expect("replanned from folded state")
            .committed_seq,
        CommitSeq(2)
    );
    assert!(store
        .head(&wal_object(&namespace_id, &WalNo(2)))
        .await
        .expect("old number")
        .is_none());
    assert!(store
        .head(&wal_object(&namespace_id, &WalNo(3)))
        .await
        .expect("new number")
        .is_some());
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    for path in ["/seed", "/after-gc"] {
        view.resolve_path(
            path,
            AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("file");
    }
}

#[tokio::test]
async fn a_warm_probe_reports_a_broken_chain_at_its_own_epoch_as_corruption() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("warm-probe").expect("namespace");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    crate::test_support::namespace_store(&store, &namespace_id)
        .acquire_writer_epoch(&context(1_000).writer_id)
        .await
        .expect("fence");
    let loaded = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("warm head");
    let fence = decode_wal_object_envelope_zstd(
        &store
            .get(&wal_object(&namespace_id, &loaded.read_state.wal_no), None)
            .await
            .expect("get")
            .expect("fence"),
    )
    .expect("decode");
    let mut broken = fence.payload().clone();
    broken.wal_no = loaded
        .read_state
        .wal_no
        .successor()
        .expect("next WAL number");
    broken.head_seq = CommitSeq(5);
    store
        .put_if_absent(
            &wal_object(&namespace_id, &broken.wal_no),
            encode_wal_object_envelope_zstd(broken)
                .expect("encode")
                .into_bytes()
                .into(),
        )
        .await
        .expect("same-epoch WAL object");
    let mut warm =
        crate::RuntimeReadContext::new(&loaded.held_basis(), None).expect("a live namespace");
    let error = super::probe_namespace_wal(
        &store,
        &crate::cache::HeadAndWalTailCache::unshared(usize::MAX),
        &mut warm.read_basis,
    )
    .await
    .expect_err("a same-epoch chain break is corruption, not a stale head");
    assert_matches!(
        error,
        crate::control_object::ControlObjectLoadError::Codec { .. }
    );
}

/// Returns a warm read context that's `behind` WAL objects behind the tip,
/// with the store's log cleared.
async fn warm_context_behind(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
    behind: u64,
) -> crate::RuntimeReadContext {
    crate::test_support::NamespaceFixture::new(store, namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(store, namespace_id),
        context(1_000).writer_id,
    );
    publish(&mut engine, "first").await.expect("first");
    let loaded = crate::test_support::namespace_store(store, namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("warm head");
    for number in 0..behind {
        publish(&mut engine, &format!("commit-{number}"))
            .await
            .expect("commit");
    }
    store.reset();
    crate::RuntimeReadContext::new(&loaded.held_basis(), None).expect("a live namespace")
}

/// Checks that a warm probe reads the WAL in discovery's widening windows, and
/// that a probe at the tip sends one GET.
#[tokio::test]
async fn a_warm_probe_reads_in_widening_windows_and_sends_one_get_at_the_tip() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("warm-windows").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    );
    let mut warm = warm_context_behind(&store, &namespace_id, 40).await;
    let cached = warm.read_basis.head.wal_no.0;
    assert!(super::probe_namespace_wal(
        &store,
        &crate::cache::HeadAndWalTailCache::unshared(usize::MAX),
        &mut warm.read_basis
    )
    .await
    .expect("probe 40 objects behind"));
    assert_eq!(warm.read_basis.head.wal_no, WalNo(cached + 40));
    // A window starts only after the one before it ends, so each window's
    // reads are the next ones in the log, in any order.
    let mut gets = store.take_get_keys().into_iter();
    let mut first = cached + 1;
    for width in [1, 2, 4, 8, 16, 16] {
        let mut window = gets
            .by_ref()
            .take(loonfs_types::usize_from_u64(width))
            .collect::<Vec<_>>();
        window.sort();
        let mut expected = (first..first + width)
            .map(|number| wal_object(&namespace_id, &WalNo(number)))
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(window, expected, "the window of {width} from WAL {first}");
        first += width;
    }
    assert_eq!(gets.next(), None);

    assert!(super::probe_namespace_wal(
        &store,
        &crate::cache::HeadAndWalTailCache::unshared(usize::MAX),
        &mut warm.read_basis
    )
    .await
    .expect("probe at the tip"));
    assert_eq!(
        store.take_get_keys(),
        [wal_object(&namespace_id, &WalNo(cached + 41))]
    );
}

/// Checks that a warm probe returns false for a missing WAL number below a
/// present one, and that discovery from the unchanged manifest reports the
/// same gap as corruption.
#[tokio::test]
async fn a_warm_probe_leaves_a_gap_in_the_wal_to_discovery_which_reports_corruption() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("warm-gap").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    );
    let mut warm = warm_context_behind(&store, &namespace_id, 8).await;
    assert_eq!(warm.read_basis.head.wal_no, WalNo(2));
    let cached = warm.read_basis.head.clone();
    // The probe reads WAL 6 to 9 in one window, and discovery reads WAL 4 to 7,
    // so both find WAL 6 missing below a present number.
    let missing = wal_object(&namespace_id, &WalNo(6));
    store
        .delete(&missing)
        .await
        .expect("remove a WAL object below the tip");
    assert!(!super::probe_namespace_wal(
        &store,
        &crate::cache::HeadAndWalTailCache::unshared(usize::MAX),
        &mut warm.read_basis
    )
    .await
    .expect("a gap sends the read to discovery"));
    assert_eq!(warm.read_basis.head, cached);
    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect_err("a gap above the folded boundary is corruption");
    assert_matches!(
        error,
        crate::error::CoreError::ControlObjectLoad(crate::control_object::ControlObjectLoadError::Codec {
            object_key,
            ..
        }) if object_key == missing
    );
}

#[tokio::test]
async fn a_writer_resuming_after_a_collection_collides_with_the_kept_fence() {
    let temp_dir = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("sleep-fence").expect("namespace");
    let store_clock = ManualClock::new(0);
    let store = MetadataMapStore::aged(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    );
    let timer_a = Arc::new(ManualClock::new(0));
    let timer_b = Arc::new(ManualClock::new(0));
    let context_a = context(store_clock.now_ms());
    let context_b = WriterAt {
        writer_id: WriterId::parse("writer-b").expect("writer"),
        ..context_a.clone()
    };
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context_a)
        .create()
        .await
        .expect("create");
    let blocked = BlockingStore::new(
        store,
        KeyPredicate::exact(wal_object(&namespace_id, &WalNo(3))),
        OperationSelector::PutCreateIfAbsent,
    );
    let mut writer_a = NamespaceCommitEngine::new(
        crate::NamespaceStore {
            timer: timer_a.clone(),
            ..crate::test_support::namespace_store(&blocked, &namespace_id)
        },
        context_a.writer_id.clone(),
    );
    writer_a
        .publish_batch_alone(
            [directory("before-sleep")],
            &OperationClock::start(context_a.now_ms, timer_a.clone()),
        )
        .await
        .results
        .remove(0)
        .expect("writer A observes its tip");
    blocked.block_next();
    let batch = OperationClock::start(context_a.now_ms, timer_a.clone());
    let (mut resumed, ()) = futures::join!(
        writer_a.publish_batch_alone([directory("after-sleep")], &batch),
        async {
            blocked.wait_until_blocked().await;
            let mut writer_b = NamespaceCommitEngine::new(
                crate::NamespaceStore {
                    timer: timer_b.clone(),
                    ..crate::test_support::namespace_store(blocked.inner(), &namespace_id)
                },
                context_b.writer_id.clone(),
            );
            writer_b
                .publish_batch_alone(
                    [directory("takeover")],
                    &OperationClock::start(context_b.now_ms, timer_b.clone()),
                )
                .await
                .results
                .remove(0)
                .expect("writer B takes the epoch and commits");
            let fence_key = wal_object(&namespace_id, &WalNo(3));
            let fence = decode_wal_object_envelope_zstd(
                &blocked
                    .inner()
                    .get(&fence_key, None)
                    .await
                    .expect("get")
                    .expect("fence"),
            )
            .expect("decode fence");
            assert_eq!(fence.payload().writer_epoch, WriterEpoch(2));
            assert_eq!(fence.payload().body, WalObjectBody::Fence);
            writer_b.fold().await.expect("fold takeover and commit");
            store_clock.advance_ms(crate::limits::GC_GRACE_WINDOW_MS + 1);
            let report = crate::test_support::namespace_store(blocked.inner(), &namespace_id)
                .gc(&WriterAt {
                    now_ms: store_clock.now_ms(),
                    ..context_b.clone()
                }
                .clock())
                .await
                .expect("collect the folded WAL");
            // The two commit objects go, and the two fences stay.
            assert_eq!(report.deleted.wal_objects, 2);
            assert_eq!(report.retained.fences, 2);
            assert!(blocked
                .inner()
                .head(&fence_key)
                .await
                .expect("fence kept")
                .is_some());
            assert_eq!(timer_a.now_ms(), 0);
            timer_a.advance_ms(store_clock.now_ms());
            blocked.release();
        }
    );
    assert_eq!(
        resumed
            .results
            .remove(0)
            .expect_err("the late put collides with the kept fence")
            .code(),
        ErrorCode::WriterFenced,
    );
    let fence = decode_wal_object_envelope_zstd(
        &blocked
            .inner()
            .get(&wal_object(&namespace_id, &WalNo(3)), None)
            .await
            .expect("get")
            .expect("fence"),
    )
    .expect("decode fence");
    assert_eq!(fence.payload().writer_epoch, WriterEpoch(2));
    let namespace = crate::test_support::namespace_store(&blocked, &namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("current view");
    let access = crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service);
    assert_eq!(view.head().seq, CommitSeq(2));
    view.resolve_path("/takeover", AttributeInclusion::Omit, &access)
        .await
        .expect("live commit");
    assert_eq!(
        view.resolve_path("/after-sleep", AttributeInclusion::Omit, &access)
            .await
            .expect_err("late commit is not replayed")
            .code(),
        ErrorCode::PathNotFound
    );
}

/// The store of [`acquire_over_an_emptied_number`]: a gate on the put at
/// WAL number 3, over a store that reports every object as old.
type EmptiedNumberStore = BlockingStore<MetadataMapStore<LocalFsStore>>;

/// Runs a new writer session's acquisition whose fence put at WAL number 3
/// a gate parks. While the put waits, the older session commits at 3 and 4,
/// a manifest folds both commits, and their objects are deleted, so the
/// fence put succeeds at a number that a collection emptied. With
/// `newer_claim`, a third session claims the next epoch, puts its fence at 5,
/// folds both commits, and a collection deletes them. Without it, the store
/// gets a manifest of the claim's own epoch that folds them, and their
/// objects are deleted, as a collection would delete them.
async fn acquire_over_an_emptied_number(
    newer_claim: bool,
) -> (
    tempfile::TempDir,
    EmptiedNumberStore,
    NamespaceId,
    crate::error::Result<crate::namespace::writer_epoch::WriterAcquisition>,
) {
    let temp_dir = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("emptied-number").expect("namespace");
    let blocked = BlockingStore::new(
        MetadataMapStore::aged(
            LocalFsStore::new(temp_dir.path()).expect("store"),
            KeyPredicate::any(),
        ),
        KeyPredicate::exact(wal_object(&namespace_id, &WalNo(3))),
        OperationSelector::PutCreateIfAbsent,
    );
    let setup = context(1_000);
    let acquired = {
        let store = blocked.inner();
        crate::test_support::NamespaceFixture::new(store, &namespace_id, &setup)
            .create()
            .await
            .expect("create");
        let mut older = NamespaceCommitEngine::new(
            crate::test_support::namespace_store(store, &namespace_id),
            setup.writer_id.clone(),
        );
        older
            .publish_batch_alone([directory("before")], &setup.clock())
            .await
            .results
            .remove(0)
            .expect("the older session commits at 2");
        assert_eq!(
            older
                .writer_position()
                .expect("a position")
                .read_basis()
                .head
                .wal_no,
            WalNo(2)
        );
        blocked.block_next();
        let newer = crate::test_support::namespace_store(&blocked, &namespace_id);
        let newer_writer = WriterId::parse("writer-b").expect("writer");
        let (acquired, ()) = futures::join!(newer.acquire_writer(&newer_writer), async {
            blocked.wait_until_blocked().await;
            for name in ["during-one", "during-two"] {
                older
                    .publish_batch_alone([directory(name)], &setup.clock())
                    .await
                    .results
                    .remove(0)
                    .expect("the older session commits before the fence");
            }
            let namespace = crate::test_support::namespace_store(store, &namespace_id);
            if newer_claim {
                let mut third = NamespaceCommitEngine::new(
                    namespace.clone(),
                    WriterId::parse("writer-c").expect("writer"),
                );
                third
                    .load_position_alone()
                    .await
                    .expect("a third session claims the next epoch");
                third.fold().await.expect("fold the commits");
                namespace
                    .gc(&WriterAt {
                        now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
                        ..setup.clone()
                    }
                    .clock())
                    .await
                    .expect("collect the folded commits");
            } else {
                crate::test_support::plant_a_fold_of_the_newest_epoch(
                    temp_dir.path(),
                    store,
                    &namespace_id,
                    WalNo(4),
                )
                .await;
                for wal_no in [WalNo(3), WalNo(4)] {
                    store
                        .delete(&wal_object(&namespace_id, &wal_no))
                        .await
                        .expect("delete a folded commit object, as a collection would");
                }
            }
            assert!(store
                .head(&wal_object(&namespace_id, &WalNo(3)))
                .await
                .expect("head")
                .is_none());
            blocked.release();
        });
        acquired
    };
    (temp_dir, blocked, namespace_id, acquired)
}

/// Returns the writer epoch of the fence at `wal_no`.
async fn fence_epoch<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    wal_no: WalNo,
) -> WriterEpoch {
    let fence = decode_wal_object_envelope_zstd(
        &store
            .get(&wal_object(namespace_id, &wal_no), None)
            .await
            .expect("get")
            .expect("fence"),
    )
    .expect("decode fence");
    assert_eq!(fence.payload().body, WalObjectBody::Fence);
    fence.payload().writer_epoch
}

/// Checks that a fence put at a number that a collection emptied returns
/// `namespace_corrupt` without a second fence, because the check after the
/// put finds the fold's manifest of the claim's epoch, which folds the
/// fence's number. Only a corrupt store has such a manifest, because a
/// claim's session publishes nothing between its claim and its fence.
#[tokio::test]
async fn a_fence_that_its_check_finds_folded_returns_namespace_corrupt() {
    let (_temp_dir, store, namespace_id, acquired) = acquire_over_an_emptied_number(false).await;
    let error = acquired.expect_err("a manifest of the claim's epoch after the claim");
    assert_matches!(
        &error,
        crate::CoreError::NamespaceCorrupt(message)
            if message == "manifest 5 of writer epoch 2 was published after the claim manifest 4 \
                           of that epoch and before the claim's fence at WAL number 3"
    );
    assert_eq!(
        fence_epoch(&store, &namespace_id, WalNo(3)).await,
        WriterEpoch(2)
    );
    assert!(store
        .head(&wal_object(&namespace_id, &WalNo(5)))
        .await
        .expect("head")
        .is_none());
}

/// Checks that the check after a fence put applies the writer ownership
/// rule: a newest manifest with a higher writer epoch than the claim means
/// that another session claimed since, so the acquisition returns
/// `writer_fenced`.
#[tokio::test]
async fn a_newer_claim_at_the_check_after_the_fence_fences_the_session() {
    let (_temp_dir, _store, _namespace_id, acquired) = acquire_over_an_emptied_number(true).await;
    let error = acquired.expect_err("a newer session claimed");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
}

/// Checks that a manifest of the claim's epoch, published during the fence
/// put, returns `namespace_corrupt` when it folds only below the fence. While
/// a gate parks the fence put at WAL number 3, the store gets a manifest of
/// the claim's epoch that folds the older session's commit at 2, with
/// `folded_wal_no` 2. The check after the put finds that newer manifest, so
/// the acquisition returns `namespace_corrupt`, and the session puts no
/// second fence. Only a corrupt store has such a manifest, because a claim's
/// session publishes nothing between its claim and its fence.
#[tokio::test]
async fn a_newer_manifest_of_the_claims_epoch_below_the_fence_returns_namespace_corrupt() {
    let temp_dir = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("fence-under-fold").expect("namespace");
    let blocked = BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::exact(wal_object(&namespace_id, &WalNo(3))),
        OperationSelector::PutCreateIfAbsent,
    );
    let store = blocked.inner();
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(store, &namespace_id, &setup)
        .create()
        .await
        .expect("create");
    let mut older = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(store, &namespace_id),
        setup.writer_id.clone(),
    );
    older
        .publish_batch_alone([directory("before")], &setup.clock())
        .await
        .results
        .remove(0)
        .expect("the older session commits at 2");
    blocked.block_next();
    let newer = crate::test_support::namespace_store(&blocked, &namespace_id);
    let newer_writer = WriterId::parse("writer-b").expect("writer");
    let (acquired, ()) = futures::join!(newer.acquire_writer(&newer_writer), async {
        blocked.wait_until_blocked().await;
        crate::test_support::plant_a_fold_of_the_newest_epoch(
            temp_dir.path(),
            store,
            &namespace_id,
            WalNo(2),
        )
        .await;
        blocked.release();
    });
    let error = acquired.expect_err("a manifest of the claim's epoch after the claim");
    assert_matches!(
        &error,
        crate::CoreError::NamespaceCorrupt(message)
            if message == "manifest 5 of writer epoch 2 was published after the claim manifest 4 \
                           of that epoch and before the claim's fence at WAL number 3"
    );
    assert_eq!(
        fence_epoch(store, &namespace_id, WalNo(3)).await,
        WriterEpoch(2)
    );
    assert!(store
        .head(&wal_object(&namespace_id, &WalNo(4)))
        .await
        .expect("head")
        .is_none());
}

/// Checks that an acquisition sends one manifest successor check, after the
/// fence put: the tail read before the fence doesn't check the manifest.
#[tokio::test]
async fn an_acquisition_checks_its_manifest_once_after_the_fence_put() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("one-check").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    store.reset();
    let acquired = crate::test_support::namespace_store(&store, &namespace_id)
        .acquire_writer(&context(1_000).writer_id)
        .await
        .expect("acquire");
    assert_eq!(acquired.anchor.read_state.wal_no, WalNo(1));
    let operations = store.take();
    let manifests = loonfs_objectstore::keys::metadata_manifest_prefix(&namespace_id);
    let fence_put = operations
        .iter()
        .position(|operation| {
            matches!(operation, RecordedOperation::Put { key, .. } if key.starts_with(&wal_prefix(&namespace_id)))
        })
        .expect("the fence put");
    let checks = operations
        .iter()
        .enumerate()
        .filter(|(_, operation)| {
            matches!(operation, RecordedOperation::Head { key } if key.starts_with(&manifests))
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    assert!(
        matches!(checks.as_slice(), [check] if *check > fence_put),
        "{operations:?}"
    );
}

/// The store of the fence retry tests, with one-shot gates on the puts at WAL
/// numbers 5 and 6, over a store that records the requests. A process that
/// writes through the innermost store passes neither gate, and its requests
/// aren't recorded.
type FenceRetryStore = BlockingStore<BlockingStore<RecordingStore<LocalFsStore>>>;

/// Returns the store of the fence retry tests at `path`, and the older
/// session, which wrote a fence at WAL number 1 and commits at 2 to 4.
async fn fence_retry_fixture<'a>(
    path: &std::path::Path,
    namespace_id: &NamespaceId,
    local: &'a LocalFsStore,
) -> (FenceRetryStore, NamespaceCommitEngine<&'a LocalFsStore>) {
    let gate = |number| KeyPredicate::exact(wal_object(namespace_id, &WalNo(number)));
    let store = BlockingStore::new(
        BlockingStore::new(
            RecordingStore::new(LocalFsStore::new(path).expect("store"), KeyPredicate::any()),
            gate(6),
            OperationSelector::PutCreateIfAbsent,
        ),
        gate(5),
        OperationSelector::PutCreateIfAbsent,
    );
    crate::test_support::NamespaceFixture::new(local, namespace_id, &context(1_000))
        .create()
        .await
        .expect("create");
    let mut older = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(local, namespace_id),
        context(1_000).writer_id,
    );
    for name in ["one", "two", "three"] {
        publish(&mut older, name)
            .await
            .expect("the older session commits");
    }
    (store, older)
}

/// Checks that a fence put that loses its number to a commit of the writer
/// that the claim displaced reads only the WAL objects above its tip before
/// it puts again, with no manifest or boundary request, and that the fence
/// that wins records the head of the last commit. While a gate parks each of
/// the fence puts at 5 and 6, the older session commits at that number.
#[tokio::test]
async fn a_lost_fence_put_reads_only_the_wal_objects_above_its_tip() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("fence-retry").expect("namespace");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, mut older) = fence_retry_fixture(directory.path(), &namespace_id, &local).await;
    store.block_next();
    store.inner().block_next();
    let newer = crate::test_support::namespace_store(&store, &namespace_id);
    let newer_writer = WriterId::parse("writer-b").expect("writer");
    let (acquired, ()) = futures::join!(newer.acquire_writer(&newer_writer), async {
        store.wait_until_blocked().await;
        publish(&mut older, "during-one")
            .await
            .expect("the older session commits at 5");
        store.release();
        store.inner().wait_until_blocked().await;
        publish(&mut older, "during-two")
            .await
            .expect("the older session commits at 6");
        store.inner().release();
    });
    let acquired = acquired.expect("the session is acquired");
    let numbers = acquired
        .anchor
        .tail
        .objects()
        .iter()
        .map(|object| object.envelope().payload().wal_no)
        .collect::<Vec<_>>();
    assert_eq!(numbers, (1..=7).map(WalNo).collect::<Vec<_>>());
    let fence = decode_wal_object_envelope_zstd(
        &local
            .get(&wal_object(&namespace_id, &WalNo(7)), None)
            .await
            .expect("get")
            .expect("the fence"),
    )
    .expect("decode the fence")
    .into_payload();
    assert_eq!(fence.body, WalObjectBody::Fence);
    assert_eq!(fence.writer_epoch, WriterEpoch(2));
    assert_eq!(fence.head_seq, CommitSeq(5));
    assert_eq!(acquired.anchor.read_state.seq, CommitSeq(5));

    let lines = loonfs_test_support::stores::request_lines(&store.inner().inner().take());
    let wal = |kind: &str, number: u64| format!("{kind} fence-retry WalObject {number:020}");
    let first_put = lines
        .iter()
        .position(|line| *line == wal("put", 5))
        .expect("the first fence put");
    let mut retries = lines[first_put + 1..].split(|line| line.starts_with("put "));
    for expected in [[5, 6, 7], [6, 7, 8]] {
        let mut reads = retries.next().expect("the reads before a put").to_vec();
        reads.sort();
        assert_eq!(
            reads,
            expected.map(|number| wal("get", number)),
            "{lines:?}"
        );
    }
    let fence_puts = lines
        .iter()
        .filter(|line| line.starts_with("put ") && line.contains("WalObject"))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(fence_puts, [5, 6, 7].map(|number| wal("put", number)));
}

/// Checks that a fence put that loses its number to a third process's
/// fence returns `writer_fenced` with the third process's writer block,
/// because the read above the tip rejects the fence's higher writer epoch,
/// and the load that follows finds the third process's claim.
#[tokio::test]
async fn a_fence_put_that_loses_to_a_newer_fence_returns_writer_fenced() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("fence-retry").expect("namespace");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, _older) = fence_retry_fixture(directory.path(), &namespace_id, &local).await;
    store.block_next();
    let newer = crate::test_support::namespace_store(&store, &namespace_id);
    let newer_writer = WriterId::parse("writer-b").expect("writer");
    let third_writer = WriterId::parse("writer-c").expect("writer");
    let (acquired, ()) = futures::join!(newer.acquire_writer(&newer_writer), async {
        store.wait_until_blocked().await;
        crate::test_support::namespace_store(&local, &namespace_id)
            .acquire_writer(&third_writer)
            .await
            .expect("a third process claims and puts its fence at 5");
        store.release();
    });
    assert_eq!(
        fence_epoch(&local, &namespace_id, WalNo(5)).await,
        WriterEpoch(3)
    );
    assert_matches!(
        acquired.expect_err("a newer claim"),
        crate::error::CoreError::WriterFenced(crate::error::WriterFence {
            fenced_epoch: WriterEpoch(2),
            active_epoch: WriterEpoch(3),
            active_writer,
        }) if active_writer.writer_id == third_writer
    );
}

/// Checks that a fence put that loses its number to an object that breaks
/// sequence continuity returns the corruption error for that object: the
/// read above the tip rejects the object, and the load that follows finds
/// the claim manifest still the newest and rejects the object again.
#[tokio::test]
async fn a_fence_put_that_loses_to_a_corrupt_object_returns_namespace_corrupt() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("fence-retry").expect("namespace");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, _older) = fence_retry_fixture(directory.path(), &namespace_id, &local).await;
    // The fence's epoch is below the claim's.
    let bytes = corrupt_object_at_five(&local, &namespace_id).await;
    let corrupt = wal_object(&namespace_id, &WalNo(5));
    store.block_next();
    let newer = crate::test_support::namespace_store(&store, &namespace_id);
    let newer_writer = WriterId::parse("writer-b").expect("writer");
    let (acquired, ()) = futures::join!(newer.acquire_writer(&newer_writer), async {
        store.wait_until_blocked().await;
        local
            .put_if_absent(&corrupt, bytes)
            .await
            .expect("put the corrupt object");
        store.release();
    });
    let error = acquired.expect_err("a corrupt object above the tip");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt, "{error:?}");
    assert_matches!(
        error,
        crate::error::CoreError::ControlObjectLoad(
            crate::control_object::ControlObjectLoadError::Codec { object_key, .. }
        ) if object_key == corrupt
    );
}

/// Checks that a retry's fence put that succeeds while a third process's
/// claim manifest exists, before that process's fence put, returns
/// `writer_fenced` with the third process's writer block, because the check
/// after the put finds the claim. The third process claims after the older
/// session's commit at 5, and a gate parks its fence put at 6 until the
/// second process's acquisition ends.
#[tokio::test]
async fn a_retry_that_wins_its_put_finds_a_claim_whose_fence_is_not_written() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("fence-retry").expect("namespace");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, mut older) = fence_retry_fixture(directory.path(), &namespace_id, &local).await;
    let third_store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(wal_object(&namespace_id, &WalNo(6))),
        OperationSelector::PutCreateIfAbsent,
    );
    store.block_next();
    third_store.block_next();
    let newer = crate::test_support::namespace_store(&store, &namespace_id);
    let third = crate::test_support::namespace_store(&third_store, &namespace_id);
    let newer_writer = WriterId::parse("writer-b").expect("writer");
    let third_writer = WriterId::parse("writer-c").expect("writer");
    let (acquired, third_acquired) = futures::join!(
        async {
            let acquired = newer.acquire_writer(&newer_writer).await;
            third_store.release();
            acquired
        },
        async {
            store.wait_until_blocked().await;
            publish(&mut older, "during")
                .await
                .expect("the older session commits at 5");
            let (third_acquired, ()) = futures::join!(third.acquire_writer(&third_writer), async {
                third_store.wait_until_blocked().await;
                store.release();
            });
            third_acquired
        }
    );
    assert_matches!(
        acquired.expect_err("a newer claim"),
        crate::error::CoreError::WriterFenced(crate::error::WriterFence {
            fenced_epoch: WriterEpoch(2),
            active_epoch: WriterEpoch(3),
            active_writer,
        }) if active_writer.writer_id == third_writer
    );
    assert_eq!(
        fence_epoch(&local, &namespace_id, WalNo(6)).await,
        WriterEpoch(2)
    );
    let third_acquired = third_acquired.expect("the third process's fence goes above");
    assert_eq!(third_acquired.anchor.read_state.wal_no, WalNo(7));
}

/// Returns the fence that the older session of [`fence_retry_fixture`] wrote
/// at WAL number 1, moved to WAL number 5 with head 1, which breaks the
/// sequence continuity of the older session's tail, whose head is at
/// sequence 3 after its commits at 2 to 4.
async fn corrupt_object_at_five(local: &LocalFsStore, namespace_id: &NamespaceId) -> bytes::Bytes {
    let mut payload = decode_wal_object_envelope_zstd(
        &local
            .get(&wal_object(namespace_id, &WalNo(1)), None)
            .await
            .expect("get")
            .expect("the older session's fence"),
    )
    .expect("decode the fence")
    .into_payload();
    payload.wal_no = WalNo(5);
    payload.head_seq = CommitSeq(1);
    encode_wal_object_envelope_zstd(payload)
        .expect("encode")
        .into_bytes()
        .into()
}

/// Checks that a fence put that succeeds after the retry's load moved the
/// anchor onto a manifest of the claim's epoch above the claim manifest
/// returns `namespace_corrupt`, even though that manifest is the newest when
/// the check after the put runs. While a gate parks the fence put at 5, the
/// older session commits at 5, the store gets a manifest of the claim's epoch
/// that folds 5, and the object at 5 is replaced by one that fails
/// validation. The put at 5 collides, the read above the tip fails, and the
/// load that follows starts from the planted manifest, so the next put at 6
/// succeeds with that manifest as the newest.
#[tokio::test]
async fn a_fence_put_after_a_load_onto_a_newer_manifest_of_the_claims_epoch_returns_namespace_corrupt(
) {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("fence-retry").expect("namespace");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let (store, mut older) = fence_retry_fixture(directory.path(), &namespace_id, &local).await;
    let corrupt = corrupt_object_at_five(&local, &namespace_id).await;
    store.block_next();
    let newer = crate::test_support::namespace_store(&store, &namespace_id);
    let newer_writer = WriterId::parse("writer-b").expect("writer");
    let (acquired, ()) = futures::join!(newer.acquire_writer(&newer_writer), async {
        store.wait_until_blocked().await;
        publish(&mut older, "during")
            .await
            .expect("the older session commits at 5");
        crate::test_support::plant_a_fold_of_the_newest_epoch(
            directory.path(),
            &local,
            &namespace_id,
            WalNo(5),
        )
        .await;
        let five = wal_object(&namespace_id, &WalNo(5));
        local.delete(&five).await.expect("delete the commit at 5");
        local
            .put_if_absent(&five, corrupt)
            .await
            .expect("put the corrupt object");
        store.release();
    });
    assert_matches!(
        &acquired.expect_err("a manifest of the claim's epoch after the claim"),
        crate::CoreError::NamespaceCorrupt(message)
            if message == "manifest 5 of writer epoch 2 was published after the claim manifest 4 \
                           of that epoch and before the claim's fence at WAL number 6"
    );
    assert_eq!(
        fence_epoch(&local, &namespace_id, WalNo(6)).await,
        WriterEpoch(2)
    );
}

/// Checks that a claim whose manifest put loses to a fold of the writer that
/// the claim displaces builds its claim on the fold's manifest, puts its
/// fence, and is acquired. While a gate parks the claim's put at manifest 4,
/// the older session folds its commit at 2 into manifest 4.
#[tokio::test]
async fn a_claim_that_loses_its_put_to_the_displaced_writers_fold_is_acquired() {
    let temp_dir = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("claim-over-fold").expect("namespace");
    let blocked = BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::exact(metadata_manifest_object(&namespace_id, &ManifestNo(4))),
        OperationSelector::PutCreateIfAbsent,
    );
    let store = blocked.inner();
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(store, &namespace_id, &setup)
        .create()
        .await
        .expect("create");
    let mut older = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(store, &namespace_id),
        setup.writer_id.clone(),
    );
    publish(&mut older, "before")
        .await
        .expect("the older session commits at 2");
    blocked.block_next();
    let newer = crate::test_support::namespace_store(&blocked, &namespace_id);
    let newer_writer = WriterId::parse("writer-b").expect("writer");
    let (acquired, ()) = futures::join!(newer.acquire_writer(&newer_writer), async {
        blocked.wait_until_blocked().await;
        older.fold().await.expect("the older session folds 2");
        blocked.release();
    });
    let acquired = acquired.expect("the claim builds on the fold and is acquired");
    assert_eq!(acquired.writer.writer_epoch, WriterEpoch(2));
    let manifest = acquired.anchor.current_manifest().payload();
    assert_eq!(manifest.manifest_no, ManifestNo(5));
    assert_eq!(manifest.writer_epoch, WriterEpoch(2));
    assert_eq!(manifest.folded_wal_no, WalNo(2));
    assert_eq!(acquired.anchor.read_state.wal_no, WalNo(3));
    assert_eq!(
        fence_epoch(store, &namespace_id, WalNo(3)).await,
        WriterEpoch(2)
    );
}

/// Checks that a claim whose first read of its tail finds a third process's
/// fence returns `writer_fenced` with the third process's writer block. A
/// gate parks the claim's read of WAL number 5, the first number above the
/// older session's commits, while a third process claims and puts its fence
/// at 5. The read then rejects the fence's higher writer epoch, and the load
/// that follows finds the third process's claim.
#[tokio::test]
async fn a_claim_whose_first_read_finds_a_newer_fence_returns_writer_fenced() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("fence-retry").expect("namespace");
    let local = LocalFsStore::new(directory.path()).expect("store");
    let _fixture = fence_retry_fixture(directory.path(), &namespace_id, &local).await;
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(wal_object(&namespace_id, &WalNo(5))),
        OperationSelector::Read,
    );
    store.block_next();
    let newer = crate::test_support::namespace_store(&store, &namespace_id);
    let newer_writer = WriterId::parse("writer-b").expect("writer");
    let third_writer = WriterId::parse("writer-c").expect("writer");
    let (acquired, ()) = futures::join!(newer.acquire_writer(&newer_writer), async {
        store.wait_until_blocked().await;
        crate::test_support::namespace_store(&local, &namespace_id)
            .acquire_writer(&third_writer)
            .await
            .expect("a third process claims and puts its fence at 5");
        store.release();
    });
    assert_eq!(
        fence_epoch(&local, &namespace_id, WalNo(5)).await,
        WriterEpoch(3)
    );
    assert_matches!(
        acquired.expect_err("a newer claim"),
        crate::error::CoreError::WriterFenced(crate::error::WriterFence {
            fenced_epoch: WriterEpoch(2),
            active_epoch: WriterEpoch(3),
            active_writer,
        }) if active_writer.writer_id == third_writer
    );
}
