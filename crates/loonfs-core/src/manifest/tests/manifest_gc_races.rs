//! Finding the newest manifest, and publishing one, while a collection raises
//! the manifest boundary and deletes old manifests.

use super::*;
use crate::namespace::boundary::KeptBoundary;
use crate::test_support::observed_now;
use crate::{NamespaceEngine, RuntimeReadContext};
use loonfs_test_support::stores::MetadataMapStore;
use loonfs_types::format::control::ManifestRef;
use loonfs_types::options::StatOptions;
use loonfs_types::ROOT_INODE_ID;
use std::assert_matches;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Parks a search for the newest manifest after it listed manifests 1 to 3,
/// publishes manifests 4 and 5 and collects the manifests below 5 while the
/// search waits, and checks that the search starts again and returns
/// manifest 5.
///
/// With `park_last_boundary_read`, the parked request is the search's second
/// read of the boundary, after the search loaded manifest 3. Otherwise it's
/// the load of manifest 3, which the collection deletes.
async fn find_during_collection(park_last_boundary_read: bool) {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("discovery-gc").expect("namespace");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
    );
    let context = test_context();
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap");
    let claim = || async {
        crate::test_support::namespace_store(&store, &namespace_id)
            .acquire_writer_epoch(&context.writer_id)
            .await
            .expect("publish a manifest");
    };
    // The create publishes manifests 1 and 2, and the claim publishes 3.
    claim().await;
    let listed = metadata_manifest_object(&namespace_id, &ManifestNo(3));
    let boundary_key = boundary(&namespace_id);
    let boundary_reads = AtomicUsize::new(0);
    let blocked = BlockingStore::matching(store, move |operation| {
        if park_last_boundary_read {
            operation.key() == boundary_key
                && OperationSelector::Read.matches(operation.kind())
                && boundary_reads.fetch_add(1, Ordering::SeqCst) == 1
        } else {
            operation.key() == listed && OperationSelector::Get.matches(operation.kind())
        }
    });
    blocked.block_next();
    let namespace = crate::test_support::namespace_store(&blocked, &namespace_id);
    let (found, ()) = tokio::join!(namespace.load_current_manifest(), async {
        blocked.wait_until_blocked().await;
        for _ in 4..=5 {
            crate::test_support::namespace_store(blocked.inner(), &namespace_id)
                .acquire_writer_epoch(&context.writer_id)
                .await
                .expect("publish a manifest");
        }
        let report = crate::test_support::namespace_store(blocked.inner(), &namespace_id)
            .gc(&WriterAt {
                now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
                ..context.clone()
            }
            .clock())
            .await
            .expect("collect old manifests");
        assert_eq!(report.deleted.manifests, 4);
        blocked.release();
    });
    assert_eq!(
        found
            .expect("find the newest manifest")
            .manifest()
            .manifest_no,
        ManifestNo(5)
    );
}

/// Checks that a search for the newest manifest starts again when the
/// highest manifest that it listed is gone by its load.
#[tokio::test]
async fn the_cold_find_starts_again_when_the_listed_manifest_is_collected() {
    find_during_collection(false).await;
}

/// Checks that a search for the newest manifest starts again when a
/// collection raises the boundary over the manifest that it loaded, between
/// the load and the last read of the boundary, and returns the newer
/// manifest.
#[tokio::test]
async fn the_cold_find_starts_again_when_the_boundary_passes_the_loaded_manifest() {
    find_during_collection(true).await;
}

/// Checks that a search for the newest manifest that lists no manifest
/// returns `namespace_not_found` when the boundary object is missing, and
/// reports a corrupt store when the boundary object exists.
#[tokio::test]
async fn an_empty_listing_is_not_found_without_a_boundary_and_corrupt_with_one() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("missing-manifest").expect("namespace");
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    assert_matches!(
        namespace.load_current_manifest().await,
        Err(CoreError::NamespaceNotFound { .. })
    );
    bootstrap_namespace(&store, &namespace_id, &test_context())
        .await
        .expect("bootstrap");
    let current = namespace
        .load_current_manifest()
        .await
        .expect("current manifest");
    // Cleanup never raises the boundary to the newest manifest.
    namespace
        .raise_boundary(current.manifest().manifest_no)
        .await
        .expect("raise the boundary");
    let error = namespace
        .load_current_manifest()
        .await
        .expect_err("a boundary with no manifest above it is a corrupt store");
    assert_matches!(
        error,
        CoreError::ControlObjectLoad(crate::control_object::ControlObjectLoadError::Codec {
            object_key,
            ..
        }) if object_key == boundary(&namespace_id)
    );
}

/// Checks that a create whose put of manifest 1 is written after a collection
/// deleted the namespace's manifest 1 counts the put as lost because
/// manifest 1 is at the boundary. The create returns `namespace_exists`, and
/// the newest manifest stays the one that another create's namespace
/// published.
#[tokio::test]
async fn a_late_put_at_an_emptied_number_is_lost() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("late-manifest").expect("namespace");
    let store = Arc::new(MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
    ));
    let context = test_context();
    let object_key = metadata_manifest_object(&namespace_id, &ManifestNo(1));
    let recorded = Arc::new(RecordingStore::new(store.clone(), KeyPredicate::any()));
    let blocked = BlockingStore::new(
        recorded.clone(),
        KeyPredicate::exact(&object_key),
        OperationSelector::PutCreateIfAbsent,
    );
    let late = NamespaceManifestPayload::initial(
        namespace_id.clone(),
        loonfs_types::PoolId::generate(),
        context.now_ms,
        loonfs_test_support::test_actor(),
    );
    let late_namespace = crate::test_support::namespace_store(&blocked, &namespace_id);
    let clock = context.clock();
    blocked.block_next();
    let (outcome, ()) = tokio::join!(late_namespace.publish_first_manifest(late, &clock), async {
        blocked.wait_until_blocked().await;
        crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .create()
            .await
            .expect("another create");
        // The create publishes manifests 1 and 2, and the claim publishes 3.
        crate::test_support::namespace_store(&store, &namespace_id)
            .acquire_writer_epoch(&context.writer_id)
            .await
            .expect("publish a manifest");
        let report = crate::test_support::namespace_store(&store, &namespace_id)
            .gc(&WriterAt {
                now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
                ..context.clone()
            }
            .clock())
            .await
            .expect("collect old manifests");
        assert_eq!(report.deleted.manifests, 2);
        recorded.reset();
        blocked.release();
    });
    assert_matches!(outcome, Err(CoreError::NamespaceExists { .. }));
    let manifest = |number| metadata_manifest_object(&namespace_id, &ManifestNo(number));
    let boundary = boundary(&namespace_id);
    // The put, the boundary read that counts it as lost, and the search for
    // the newest manifest.
    assert_eq!(
        control_requests(&namespace_id, &recorded.take()),
        vec![
            ("put", manifest(1)),
            ("get", boundary.clone()),
            ("get", boundary.clone()),
            ("list", metadata_manifest_prefix(&namespace_id)),
            ("get", manifest(3)),
            ("get", boundary),
        ]
    );
    assert_eq!(
        crate::test_support::namespace_store(&store, &namespace_id)
            .load_current_manifest()
            .await
            .expect("current manifest")
            .manifest()
            .manifest_no,
        ManifestNo(3)
    );
}

/// Checks that an item of a writer session's publication lane whose basis's
/// successor a collection deleted puts the deleted number, counts that put
/// as lost because the number is at the boundary, and returns
/// `writer_fenced` with the writer of the newest manifest, without another
/// put (`writer_lane` `MC_PositionBasisLostBelowBoundaryWitness`).
///
/// A read on the deleted manifest then finds the lost put at that number,
/// which is the boundary, and returns `ManifestReplaced`, and the same read
/// from the newest manifest succeeds. A reference that doesn't match the
/// manifest at a number above the boundary is a corrupt store.
#[tokio::test]
async fn a_put_at_a_number_that_a_collection_emptied_returns_writer_fenced() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("stale-basis").expect("namespace");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
    );
    let context = test_context();
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("create");
    let successor = metadata_manifest_object(&namespace_id, &ManifestNo(4));
    let recorded = Arc::new(RecordingStore::new(store, KeyPredicate::any()));
    // The session claims manifest 3 and keeps it as its newest published
    // manifest.
    let mut session = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(recorded.clone(), &namespace_id),
        context.writer_id.clone(),
    );
    session
        .load_position_alone()
        .await
        .expect("the session claims");
    let namespace = || crate::test_support::namespace_store(recorded.as_ref(), &namespace_id);
    // Other processes publish manifests 4 and 5, a read starts on
    // manifest 4, and a collection one grace window later deletes every
    // manifest below 5.
    let claim = || async {
        namespace()
            .acquire_writer_epoch(&context.writer_id)
            .await
            .expect("another process publishes");
    };
    claim().await;
    let held = namespace().load_read_anchor(observed_now()).await;
    let held = RuntimeReadContext::new(&held.expect("manifest 4").held_basis(), None);
    claim().await;
    let report = crate::test_support::namespace_store(recorded.as_ref(), &namespace_id)
        .gc(&WriterAt {
            now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
            ..context.clone()
        }
        .clock())
        .await
        .expect("collect old manifests");
    assert_eq!(report.deleted.manifests, 4);
    assert!(recorded
        .head(&successor)
        .await
        .expect("the basis's successor")
        .is_none());
    recorded.reset();
    let published = session
        .set_retention_window(
            loonfs_types::RetentionWindow::new(2 * crate::limits::GC_GRACE_WINDOW_MS).ok(),
        )
        .await;
    let Err(CoreError::WriterFenced(fence)) = published.map(|report| report.value) else {
        panic!("expected writer_fenced");
    };
    assert_eq!(fence.active_epoch, loonfs_types::WriterEpoch(3));
    let manifest = |number| metadata_manifest_object(&namespace_id, &ManifestNo(number));
    let boundary = boundary(&namespace_id);
    assert_eq!(
        control_requests(&namespace_id, &recorded.take()),
        [
            ("put", manifest(4)),
            ("get", boundary.clone()),
            ("get", boundary.clone()),
            ("list", metadata_manifest_prefix(&namespace_id)),
            ("get", manifest(5)),
            ("get", boundary),
        ]
    );
    reads_after_the_lost_put(&recorded, &namespace_id, &held.expect("live")).await;
}

/// Checks that a read on manifest 4, which a collection deleted and a lost
/// put then wrote again with other bytes at the boundary, returns
/// `ManifestReplaced`, and that the read from the newest manifest, 5,
/// succeeds. A reference with manifest 4's digest at number 5, above the
/// boundary, is a corrupt store.
async fn reads_after_the_lost_put(
    recorded: &RecordingStore<MetadataMapStore<LocalFsStore>>,
    namespace_id: &NamespaceId,
    held: &RuntimeReadContext,
) {
    let namespace = || crate::test_support::namespace_store(recorded, namespace_id);
    let reader = NamespaceEngine::reader(namespace());
    let stat = |context| reader.stat_inode(ROOT_INODE_ID, StatOptions::default(), context);
    assert_matches!(
        stat(held).await,
        Err(CoreError::ManifestReplaced {
            replaced_manifest_no: ManifestNo(4),
            current_manifest_no: ManifestNo(5),
            ..
        })
    );
    let rerun = namespace().load_live_read_anchor(observed_now()).await;
    let rerun = RuntimeReadContext::new(&rerun.expect("rerun").held_basis(), None);
    stat(&rerun.expect("live"))
        .await
        .expect("the read from manifest 5");
    let mismatched = ManifestRef {
        manifest_no: ManifestNo(5),
        ..held.read_basis.basis.manifest().clone()
    };
    let Err(corrupt) = namespace()
        .load_held_manifest(&mismatched, KeptBoundary::default())
        .await
    else {
        panic!("expected namespace_corrupt");
    };
    assert_eq!(corrupt.code(), ErrorCode::NamespaceCorrupt);
    assert_matches!(
        corrupt,
        CoreError::MetadataProjection(MetadataProjectionLoadError::ManifestLoad(
            ManifestLoadError::ManifestReferenceMismatch { .. }
        ))
    );
    let manifest = |number| metadata_manifest_object(namespace_id, &ManifestNo(number));
    let boundary = boundary(namespace_id);
    let newest = [
        ("get", boundary.clone()),
        ("list", metadata_manifest_prefix(namespace_id)),
        ("get", manifest(5)),
        ("get", boundary.clone()),
    ];
    // The read on manifest 4 finds other bytes and reads the boundary, its
    // `ManifestReplaced` finds the newest manifest, and the rerun finds it
    // again and checks it. The reference at 5 reads the boundary too.
    assert_eq!(
        control_requests(namespace_id, &recorded.take()),
        [("get", manifest(4)), ("get", boundary.clone())]
            .into_iter()
            .chain(newest.clone())
            .chain(newest)
            .chain([
                ("head", manifest(6)),
                ("get", boundary.clone()),
                ("get", manifest(5)),
                ("get", manifest(5)),
                ("get", boundary),
            ])
            .collect::<Vec<_>>()
    );
}

/// Checks that a manifest put written after the namespace's retirement is
/// lost: a writer claim that found manifest 2 as the newest puts manifest 3
/// after the namespace was deleted and retired and its manifests were
/// collected. The claim returns `namespace_deleted`, and a reader doesn't take
/// manifest 3 as the newest.
#[tokio::test]
async fn a_manifest_put_after_the_retirement_is_lost() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("late-after-retirement").expect("namespace");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&namespace_id)),
    );
    let context = test_context();
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap");
    let late = metadata_manifest_object(&namespace_id, &ManifestNo(3));
    let blocked = BlockingStore::new(
        store,
        KeyPredicate::exact(&late),
        OperationSelector::PutCreateIfAbsent,
    );
    blocked.block_next();
    let publisher = crate::test_support::namespace_store(&blocked, &namespace_id);
    let (claimed, ()) = tokio::join!(publisher.acquire_writer_epoch(&context.writer_id), async {
        blocked.wait_until_blocked().await;
        crate::test_support::NamespaceFixture::new(blocked.inner(), &namespace_id, &context)
            .engine()
            .delete_namespace(
                &crate::test_support::administrator_of(blocked.inner(), &namespace_id),
                Default::default(),
            )
            .await
            .expect("delete");
        let retirement = WriterAt {
            now_ms: context.now_ms + crate::limits::GC_GRACE_WINDOW_MS,
            ..context.clone()
        };
        // The first collection retires the namespace, and the second deletes
        // its manifests.
        for _ in 0..2 {
            crate::test_support::namespace_store(blocked.inner(), &namespace_id)
                .gc(&retirement.clock())
                .await
                .expect("collect");
        }
        assert!(blocked
            .inner()
            .head(&late)
            .await
            .expect("head manifest 3")
            .is_none());
        blocked.release();
    });
    assert_matches!(claimed, Err(CoreError::NamespaceDeleted { .. }));
    assert!(blocked
        .inner()
        .head(&late)
        .await
        .expect("head manifest 3")
        .is_some());
    assert_matches!(
        crate::test_support::namespace_store(blocked.inner(), &namespace_id)
            .load_current_manifest()
            .await,
        Err(CoreError::NamespaceDeleted { .. })
    );
}
