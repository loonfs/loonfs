//! Build results: a builder's write, the writer's read, and a collection,
//! which deletes a result by its age because no root protects it.

use super::*;
use crate::error::ErrorCode;
use crate::manifest::tests::extensions::{extension_run, write_extension_segment};
use loonfs_objectstore::keys::{build_result, build_result_prefix};
use loonfs_test_support::stores::RecordedOperation;
use loonfs_types::{BuildId, ExtensionName, RunNo};

/// A namespace with one folded commit, and a grep build over its current
/// manifest that lists one run of one segment.
async fn built<'a>(
    store: &'a LocalFsStore,
    namespace_id: &NamespaceId,
    setup: &WriterAt,
) -> (
    crate::test_support::NamespaceFixture<&'a LocalFsStore>,
    crate::Build,
) {
    let fixture = crate::test_support::NamespaceFixture::new(store, namespace_id, setup);
    fixture.create().await.expect("create");
    write_test_file(&fixture, "/one", "one").await;
    fixture.folded_manifest().await.expect("fold");
    let segment = write_extension_segment(store, namespace_id, 1).await;
    let basis = fixture
        .engine()
        .load_extension_basis()
        .await
        .expect("basis");
    let build = crate::Build::Extension(crate::ExtensionBuild::new(
        &basis,
        ExtensionName::parse("grep").expect("extension name"),
        1,
        vec![extension_run(RunNo(0), vec![segment])],
        serde_json::Map::new(),
    ));
    (fixture, build)
}

/// Checks that a read returns the build that a builder wrote under its ID,
/// with one put and one GET, that an ID that no builder wrote returns
/// `build_not_found`, and that a build of another namespace, an object under
/// another result's key, and an object that isn't a build result return
/// `invalid_request`.
#[tokio::test]
async fn a_read_returns_the_build_that_a_builder_wrote_and_refuses_any_other_object() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("build-results").expect("namespace");
    let setup = context(1_000);
    let (_fixture, build) = built(&store, &namespace_id, &setup).await;
    let recording = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let builds = crate::test_support::namespace_store(&recording, &namespace_id);

    let build_id = builds.put_build(&build).await.expect("write the result");
    assert_eq!(builds.get_build(&build_id).await.expect("read"), build);
    let key = build_result(&namespace_id, &build_id);
    assert_matches!(
        recording.snapshot().as_slice(),
        [
            RecordedOperation::Put { key: put, .. },
            RecordedOperation::Get { key: got, .. }
        ] if *put == key && *got == key
    );

    let missing = builds
        .get_build(&BuildId::generate())
        .await
        .expect_err("no result under a fresh ID");
    assert_eq!(missing.code(), ErrorCode::BuildNotFound);

    let elsewhere = NamespaceId::parse("elsewhere").expect("namespace");
    let other = crate::test_support::namespace_store(&store, &elsewhere);
    assert_matches!(
        other.put_build(&build).await,
        Err(CoreError::InvalidBuild(_))
    );
    assert_eq!(
        other
            .get_build(&build_id)
            .await
            .expect_err("the result is under its own namespace's prefix")
            .code(),
        ErrorCode::BuildNotFound
    );

    let bytes = store.get(&key, None).await.expect("get").expect("object");
    let copied = BuildId::generate();
    store
        .put_if_absent(&build_result(&namespace_id, &copied), bytes.clone())
        .await
        .expect("copy the result to another ID");
    let foreign = BuildId::generate();
    store
        .put_if_absent(&build_result(&elsewhere, &foreign), bytes)
        .await
        .expect("copy the result to another namespace");
    let garbage = BuildId::generate();
    store
        .put_if_absent(
            &build_result(&namespace_id, &garbage),
            Bytes::from_static(b"not a build result"),
        )
        .await
        .expect("write an object");
    for (builds, build_id) in [(&builds, &copied), (&builds, &garbage)] {
        assert_matches!(
            builds.get_build(build_id).await,
            Err(CoreError::InvalidBuild(_)),
            "{build_id}"
        );
    }
    assert_matches!(
        other.get_build(&foreign).await,
        Err(CoreError::InvalidBuild(_))
    );
}

/// Checks that a collection keeps a build result that is younger than the
/// grace window and the unrecognized keys under the results' prefix, one
/// of which has a result's suffix on a name that isn't a build ID, and
/// deletes a result that is older, whether an install published it or not,
/// after which a read of it returns `build_not_found`.
#[tokio::test]
async fn a_collection_deletes_a_build_result_by_its_age() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("build-result-gc").expect("namespace");
    let setup = context(1_000);
    let (fixture, build) = built(&store, &namespace_id, &setup).await;
    let builds = crate::test_support::namespace_store(&store, &namespace_id);
    let installed = builds.put_build(&build).await.expect("write a result");
    let never_installed = builds.put_build(&build).await.expect("write a result");
    let published = fixture
        .session()
        .await
        .install(builds.get_build(&installed).await.expect("read"))
        .await
        .expect("install");
    assert_matches!(published.value, crate::InstallTurnOutcome::Published { .. });
    let unrecognized = ["hint.json", "hint.json.zst"]
        .map(|name| format!("{}{name}", build_result_prefix(&namespace_id)));
    for key in &unrecognized {
        store
            .put_if_absent(key, Bytes::from_static(b"{}"))
            .await
            .expect("unrecognized key");
    }

    let report = builds
        .gc(&context(GC_GRACE_WINDOW_MS + 1).clock())
        .await
        .expect("collection");
    assert_eq!(report.deleted.build_results, 0, "{report:?}");
    for build_id in [&installed, &never_installed] {
        builds.get_build(build_id).await.expect("a young result");
    }

    let aged = MetadataMapStore::aged(&store, KeyPredicate::any());
    let report = crate::test_support::namespace_store(&aged, &namespace_id)
        .gc(&context(GC_GRACE_WINDOW_MS + 1).clock())
        .await
        .expect("collection");
    assert_eq!(report.deleted.build_results, 2, "{report:?}");
    assert_eq!(report.retained.unrecognized_key, 2, "{report:?}");
    for build_id in [&installed, &never_installed] {
        assert_eq!(
            builds
                .get_build(build_id)
                .await
                .expect_err("a collected result")
                .code(),
            ErrorCode::BuildNotFound
        );
    }
    for key in &unrecognized {
        assert!(store.head(key).await.expect("unrecognized").is_some());
    }
}
