//! Segment write concurrency, ordering, and publication failures.

use super::*;
use crate::in_flight::STORE_WRITES_IN_FLIGHT;
use crate::segment::row::manifest_rows_for_family;
use crate::segment::runs::MetadataRunPolicy;
use crate::test_support::WriterAt;
use crate::time::StdMonotonicTimer;
use loonfs_objectstore::keys::{
    metadata_manifest_object, metadata_manifest_prefix, metadata_segment_object_key,
    metadata_segment_prefix,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::stores::{
    BlockingStore, ConcurrencyWatchStore, FailStore, InjectedError, KeyPredicate, OperationKind,
    RecordedOperation, RecordingStore,
};
use loonfs_types::format::manifest::{
    decode_namespace_manifest_json, MetadataRow, MetadataRowFamily, MetadataSegmentRef,
    NamespaceManifestEnvelope,
};
use loonfs_types::format::segment_blocks::{
    decode_data_block, decode_filter_block, decode_index_block, BlockHandle,
};
use loonfs_types::WriterId;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use tempfile::tempdir;

async fn seed_tail(store: &LocalFsStore, namespace_id: &NamespaceId) {
    let context = WriterAt {
        writer_id: WriterId::parse("segment-writes").expect("writer id"),
        now_ms: 1_000,
    };
    crate::test_support::NamespaceFixture::new(store, namespace_id, &context)
        .create()
        .await
        .expect("namespace");
    crate::test_support::namespace_store(store, namespace_id)
        .acquire_writer_epoch(&context.writer_id)
        .await
        .expect("writer");
    // At two rows per segment, each row family has more segments than one
    // put wave holds.
    for index in 0..2 * STORE_WRITES_IN_FLIGHT + 8 {
        crate::test_support::NamespaceFixture::new(store, namespace_id, &context)
            .write_file_bytes(&format!("/file-{index:03}"), b"content", None)
            .await
            .expect("file");
    }
}

fn section<'a>(bytes: &'a [u8], handle: &BlockHandle) -> &'a [u8] {
    let start = loonfs_types::usize_from_u64(handle.offset);
    &bytes[start..start + handle.stored_bytes as usize]
}

async fn verify_segments<S: ObjectStore>(
    store: &S,
    descriptors: &[MetadataSegmentRef],
    expected: &[(MetadataRowFamily, Vec<MetadataRow>)],
) {
    for (descriptor, (family, expected_rows)) in descriptors.iter().zip(expected) {
        assert_eq!(descriptor.family, *family);
        assert_eq!(descriptor.row_count, expected_rows.len() as u64);
        assert_eq!(
            descriptor.min_row_key,
            expected_rows[0].row_key_for_family(*family)
        );
        assert_eq!(
            descriptor.max_row_key,
            expected_rows
                .last()
                .expect("rows")
                .row_key_for_family(*family)
        );
        let bytes = store
            .get(&metadata_segment_object_key(descriptor), None)
            .await
            .expect("get segment")
            .expect("segment exists before publication");
        decode_filter_block(
            section(&bytes, &descriptor.filter_block),
            &descriptor.filter_block,
        )
        .expect("verified filter");
        let index = decode_index_block(
            section(&bytes, &descriptor.index_block),
            &descriptor.index_block,
        )
        .expect("verified index");
        let rows = index
            .iter()
            .flat_map(|entry| {
                decode_data_block(section(&bytes, &entry.block), &entry.block)
                    .expect("verified data")
                    .rows
            })
            .collect::<Vec<MetadataRow>>();
        assert_eq!(&rows, expected_rows);
    }
}

#[tokio::test]
async fn a_fold_puts_segments_in_a_bounded_wave_before_publishing_in_builder_order() {
    for rows_per_segment in [2, usize::MAX] {
        let directory = tempdir().expect("tempdir");
        let namespace_id = NamespaceId::parse("segment-wave").expect("namespace id");
        let local = LocalFsStore::new(directory.path()).expect("store");
        seed_tail(&local, &namespace_id).await;
        let captured = Arc::new(Mutex::new(None::<NamespaceManifestEnvelope>));
        let manifest_prefix = metadata_manifest_prefix(&namespace_id);
        let store = BlockingStore::matching(
            ConcurrencyWatchStore::new(
                RecordingStore::new(local, KeyPredicate::any()),
                KeyPredicate::metadata_segment(),
            ),
            {
                let captured = Arc::clone(&captured);
                move |operation| {
                    if operation.key().starts_with(&manifest_prefix) {
                        if let OperationKind::Put { bytes, .. } = operation.kind() {
                            *captured.lock().expect("capture lock") =
                                Some(decode_namespace_manifest_json(bytes).expect("manifest"));
                            return true;
                        }
                    }
                    false
                }
            },
        );
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let projection = namespace
            .load_manifest_projection(crate::test_support::observed_now())
            .await
            .expect("projection");
        let tail_rows = projection.tail_state.combined_rows();
        let expected = MetadataRowFamily::ALL
            .into_iter()
            .flat_map(|family| {
                manifest_rows_for_family(&tail_rows, family)
                    .chunks(rows_per_segment)
                    .map(|rows| (family, rows.to_vec()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        if rows_per_segment == 2 {
            assert!(expected.len() > STORE_WRITES_IN_FLIGHT);
            for family in MetadataRowFamily::ALL {
                let count = expected
                    .iter()
                    .filter(|(actual, _)| *actual == family)
                    .count();
                assert!(count == 0 || count > STORE_WRITES_IN_FLIGHT);
            }
        } else {
            assert_eq!(expected.len(), 7);
        }
        let mut session = crate::publish::NamespaceCommitEngine::new(
            crate::test_support::namespace_store(&store, &namespace_id),
            crate::test_support::writer_at("test-writer", 0).writer_id,
        );
        let position = session
            .load_position_alone()
            .await
            .expect("the session's position");
        let lane = session.publication_lane();
        store.inner().inner().reset();
        store.block_next();
        let deadline = OperationClock::start(0, Arc::new(StdMonotonicTimer::default()));
        let namespace = crate::NamespaceStore {
            run_policy: MetadataRunPolicy {
                max_rows_per_segment: NonZeroUsize::new(rows_per_segment).expect("row limit"),
                ..MetadataRunPolicy::default()
            },
            ..crate::test_support::namespace_store(&store, &namespace_id)
        };
        let (result, verified_manifest) = tokio::try_join!(
            namespace.fold_wal_tail_in_lane(&position, &lane, &deadline),
            async {
                store.wait_until_blocked().await;
                let manifest = captured
                    .lock()
                    .expect("capture lock")
                    .clone()
                    .expect("manifest captured");
                let manifest_key =
                    metadata_manifest_object(&namespace_id, &manifest.payload().manifest_no);
                let descriptors = &manifest.payload().runs[0].segments;
                assert_eq!(descriptors.len(), expected.len());
                let concurrency = store.inner().puts();
                assert!(concurrency.peak_in_flight > 1);
                assert!(concurrency.peak_in_flight <= STORE_WRITES_IN_FLIGHT);
                assert_eq!(concurrency.total, expected.len());
                assert!(!store.inner().inner().snapshot().iter().any(|operation| {
                    matches!(operation, RecordedOperation::Put { key, .. } if key == &manifest_key)
                }));
                verify_segments(&store, descriptors, &expected).await;
                store.release();
                Ok(manifest)
            }
        )
        .expect("fold");
        assert_eq!(result.response.outcome, FoldWalOutcome::Published);
        let published = crate::test_support::namespace_store(&store, &namespace_id)
            .load_current_manifest()
            .await
            .expect("published manifest");
        assert_eq!(published.payload(), verified_manifest.payload());
        let operations = store.inner().inner().snapshot();
        let manifest_key =
            metadata_manifest_object(&namespace_id, &verified_manifest.payload().manifest_no);
        let publication = operations.iter().position(|operation| matches!(operation, RecordedOperation::Put { key, .. } if key == &manifest_key)).expect("manifest put recorded");
        for descriptor in &verified_manifest.payload().runs[0].segments {
            let key = metadata_segment_object_key(descriptor);
            assert!(operations[..publication].iter().any(|operation| matches!(operation, RecordedOperation::Put { key: actual, .. } if actual == &key)));
            assert!(operations[..publication].iter().any(|operation| matches!(operation, RecordedOperation::Get { key: actual, .. } if actual == &key)));
        }
    }
}

#[tokio::test]
async fn a_failed_segment_put_prevents_fold_publication() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("failed-segment-wave").expect("namespace id");
    let local = LocalFsStore::new(directory.path()).expect("store");
    seed_tail(&local, &namespace_id).await;
    let segment_prefix = metadata_segment_prefix(&namespace_id);
    let puts = AtomicUsize::new(0);
    let failing = FailStore::matching(
        local,
        move |operation| {
            operation.key().starts_with(&segment_prefix)
                && matches!(operation.kind(), OperationKind::Put { .. })
                && puts.fetch_add(1, Ordering::SeqCst) == STORE_WRITES_IN_FLIGHT
        },
        InjectedError::PermissionDenied("segment put refused".to_owned()),
    );
    failing.fail_next(1);
    let store = RecordingStore::new(
        ConcurrencyWatchStore::new(failing, KeyPredicate::metadata_segment()),
        KeyPredicate::any(),
    );
    // The session claims the namespace before the test counts, so the fold
    // is its next publication. The claim puts no segment, so the armed
    // fault is left for the fold.
    let mut session = crate::publish::NamespaceCommitEngine::new(
        crate::NamespaceStore {
            run_policy: MetadataRunPolicy {
                max_rows_per_segment: NonZeroUsize::new(2).expect("row limit"),
                ..MetadataRunPolicy::default()
            },
            ..crate::test_support::namespace_store(&store, &namespace_id)
        },
        WriterId::parse("segment-writes").expect("writer id"),
    );
    session
        .load_position_alone()
        .await
        .expect("claim the namespace");
    let before = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("current manifest");
    store.reset();
    let result = session.fold().await;
    assert!(matches!(
        result,
        Err(CoreError::Store {
            kind: loonfs_objectstore::ObjectStoreErrorKind::PermissionDenied,
            ..
        })
    ));
    assert_eq!(store.inner().inner().remaining(), 0);
    assert!(store.inner().puts().total > STORE_WRITES_IN_FLIGHT);
    assert!(!store.snapshot().iter().any(|operation| matches!(operation, RecordedOperation::Put { key, .. } if !key.starts_with(&metadata_segment_prefix(&namespace_id)))));
    let after = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("unchanged manifest");
    assert_eq!(after.payload(), before.payload());
}
