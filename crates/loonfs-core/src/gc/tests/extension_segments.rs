//! Extension segments under the core segment rule: a segment stays while a
//! root lists it, and goes once it's unlisted and at least as old as the
//! grace window.

use super::*;
use crate::limits::OPERATION_SNAPSHOT_TTL_MS;
use crate::manifest::tests::extensions::{extension_run, write_extension_segment};
use loonfs_objectstore::keys::{
    extension_prefix, extension_segment_object_key, extension_segment_prefix,
};
use loonfs_types::format::manifest::ExtensionSegmentRef;
use loonfs_types::{ExtensionName, RunNo};

fn grep() -> ExtensionName {
    ExtensionName::parse("grep").expect("extension name")
}

/// Installs the grep entry with one run of `segment` over the current
/// manifest.
async fn publish_run<S: ObjectStore + Clone>(
    fixture: &crate::test_support::NamespaceFixture<S>,
    segment: ExtensionSegmentRef,
) {
    let basis = fixture
        .engine()
        .load_extension_basis()
        .await
        .expect("basis");
    let published = fixture
        .session()
        .await
        .install(crate::Build::Extension(crate::ExtensionBuild::new(
            &basis,
            grep(),
            1,
            vec![extension_run(RunNo(0), vec![segment])],
            serde_json::Map::new(),
        )))
        .await
        .expect("install");
    assert_matches!(published.value, crate::InstallTurnOutcome::Published { .. });
    assert_eq!(published.basis, crate::publish::UnitBasis::Store);
}

/// Writes the object of segment `number` of `namespace_id`, and returns the
/// segment's descriptor and key.
async fn write_segment(
    store: &LocalFsStore,
    namespace_id: &NamespaceId,
    number: u64,
) -> (ExtensionSegmentRef, String) {
    let segment = write_extension_segment(store, namespace_id, number).await;
    let key = extension_segment_object_key(&grep(), &segment);
    (segment, key)
}

async fn collect(store: &LocalFsStore, namespace_id: &NamespaceId) -> GcResponse {
    let aged = MetadataMapStore::aged(store, KeyPredicate::any());
    crate::test_support::namespace_store(&aged, namespace_id)
        .gc(&context(GC_GRACE_WINDOW_MS + 1).clock())
        .await
        .expect("collection")
}

/// Checks that a collection keeps the extension segments that the current
/// manifest or a snapshot's manifest lists, and the unrecognized keys under
/// the extensions' prefix (one has a segment's suffix on a name that isn't a
/// segment ID, and one has a segment's name under a name that no extension
/// can have), and deletes an aged segment once no root lists it,
/// including the segments of a tombstone, which lists none.
#[tokio::test]
async fn an_extension_segment_goes_once_no_root_lists_it() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("extension-gc").expect("namespace");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("create");
    write_test_file(&fixture, "/one", "one").await;
    fixture.folded_manifest().await.expect("fold");
    let (first, first_key) = write_segment(&store, &namespace_id, 1).await;
    publish_run(&fixture, first).await;
    let snapshot = create_snapshot(&fixture)
        .await
        .expect("take a snapshot of the first entry");
    let (second, second_key) = write_segment(&store, &namespace_id, 2).await;
    publish_run(&fixture, second).await;
    let (_, orphan_key) = write_segment(&store, &namespace_id, 3).await;
    let unrecognized = [
        format!("{}hint.json", extension_prefix(&namespace_id, &grep())),
        format!(
            "{}hint.sst",
            extension_segment_prefix(&namespace_id, &grep())
        ),
        orphan_key.replace("/extensions/grep/", "/extensions/BAD/"),
    ];
    for key in &unrecognized {
        store
            .put_if_absent(key, Bytes::from_static(b"{}"))
            .await
            .expect("unrecognized key");
    }

    let report = collect(&store, &namespace_id).await;
    assert_eq!(report.deleted.extension_segments, 1, "{report:?}");
    assert!(store.head(&orphan_key).await.expect("orphan").is_none());
    for kept in [&first_key, &second_key].into_iter().chain(&unrecognized) {
        assert!(store.head(kept).await.expect("kept").is_some(), "{kept}");
    }

    crate::test_support::namespace_store(&store, &namespace_id)
        .delete_snapshot_record(&snapshot.snapshot_id)
        .await
        .expect("delete the snapshot");
    let report = collect(&store, &namespace_id).await;
    assert_eq!(report.deleted.extension_segments, 1, "{report:?}");
    assert!(store.head(&first_key).await.expect("first").is_none());
    assert!(store.head(&second_key).await.expect("second").is_some());

    fixture
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &namespace_id),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete");
    let report = collect(&store, &namespace_id).await;
    assert_eq!(report.deleted.extension_segments, 1, "{report:?}");
    assert!(store.head(&second_key).await.expect("second").is_none());
    assert_eq!(report.retained.unrecognized_key, 3, "{report:?}");
    for key in &unrecognized {
        assert!(store.head(key).await.expect("unrecognized").is_some());
    }
}

/// Checks that a fork's first manifest lists the segments of its source's
/// entry, and that a segment the fork inherited stays after the source
/// stops listing it, because the fork snapshot keeps the source's manifest that
/// lists it, and goes once the fork's retirement releases the fork snapshot
/// and the fork's temporary snapshot has expired.
#[tokio::test]
async fn an_inherited_extension_segment_stays_until_no_fork_snapshot_keeps_it() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let source = NamespaceId::parse("extension-source").expect("namespace");
    let fork = NamespaceId::parse("extension-fork").expect("namespace");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &setup);
    fixture.create().await.expect("create");
    write_test_file(&fixture, "/one", "one").await;
    fixture.folded_manifest().await.expect("fold");
    let (inherited, inherited_key) = write_segment(&store, &source, 1).await;
    publish_run(&fixture, inherited.clone()).await;
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .fork_head(
                    fixture
                        .engine()
                        .find_fork_target(&fork)
                        .await
                        .expect("find the fork target"),
                )
                .await
                .expect("snapshot the head"),
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("fork");
    let first = crate::test_support::namespace_store(&store, &fork)
        .load_current_manifest()
        .await
        .expect("the fork's first manifest");
    assert_eq!(
        first.payload().extensions[&grep()]
            .segments()
            .collect::<Vec<_>>(),
        [&inherited]
    );
    let (replacement, _) = write_segment(&store, &source, 2).await;
    publish_run(&fixture, replacement).await;

    for namespace_id in [&source, &fork] {
        let report = collect(&store, namespace_id).await;
        assert_eq!(report.deleted.extension_segments, 0, "{namespace_id}");
    }
    assert!(store
        .head(&inherited_key)
        .await
        .expect("inherited")
        .is_some());

    crate::test_support::NamespaceFixture::new(&store, &fork, &setup)
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &fork),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete the fork");
    let retired = crate::test_support::namespace_store(&store, &fork)
        .gc(&context(setup.now_ms + GC_GRACE_WINDOW_MS).clock())
        .await
        .expect("retire the fork");
    assert_eq!(retired.deleted_snapshots_by_owner.fork, 2);
    // The fork's temporary snapshot keeps the same source manifest until the
    // grace window after its expiry, and the collection that deletes its
    // record still keeps the manifest that it listed.
    let expired = context(setup.now_ms + OPERATION_SNAPSHOT_TTL_MS + GC_GRACE_WINDOW_MS);
    let aged = MetadataMapStore::aged(&store, KeyPredicate::any());
    let source_namespace = crate::test_support::namespace_store(&aged, &source);
    let released = source_namespace
        .gc(&expired.clock())
        .await
        .expect("release the temporary snapshot");
    assert_eq!(released.deleted_snapshots_by_owner.user, 1);
    let report = source_namespace
        .gc(&expired.clock())
        .await
        .expect("collection");
    assert_eq!(report.deleted.extension_segments, 1, "{report:?}");
    assert!(store
        .head(&inherited_key)
        .await
        .expect("inherited")
        .is_none());
}
