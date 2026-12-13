//! Store requests made by writer acquisition and the first publish after a fold.

use crate::common::expect_code;
use loonfs::{LoonFs, ManifestNo, NamespaceId};
use loonfs_core::limits::FOLD_AT_WAL_OBJECTS;
use loonfs_objectstore::keys::{
    boundary, metadata_manifest_object, metadata_manifest_prefix, wal_prefix,
};
use loonfs_objectstore::layout::DurableObjectFamily;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::stores::{
    BlockingStore, KeyPredicate, OperationSelector, RecordedOperation, RecordingStore,
};
use loonfs_types::ErrorCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Checks that the open of a new runtime, which has no cached head, claims
/// with one search for the newest manifest that the claim's publication and
/// the check of the claim share, that the first commit after the open sends
/// only its WAL put, and that the first commit after the session's own fold
/// reads no manifest boundary, sends no manifest HEAD, and reads no WAL
/// object.
#[tokio::test]
async fn acquisition_shares_discovery_and_an_own_fold_needs_none() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("discovery").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let creator = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("discovery-test"))
        .build()
        .await
        .expect("creator")
        .with_actor(loonfs_test_support::test_actor());
    creator
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    creator.shutdown().await.expect("shutdown creator");
    // The writer is a new runtime without a cached head of the namespace, so
    // its claim searches for the newest manifest first. The writer's timer
    // doesn't move, so no check for a newer manifest starts while the test
    // counts requests.
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("discovery-test"))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("fresh writer")
        .with_actor(loonfs_test_support::test_actor());
    store.reset();
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let requests = store.take();
    // The claim's one WAL put is its fence, at the first WAL number.
    assert_eq!(
        requests
            .iter()
            .map(kind_and_key)
            .filter(|(kind, key)| *kind == "put" && key.starts_with("wal "))
            .collect::<Vec<_>>(),
        [("put", "wal 1".to_owned())],
        "{requests:?}"
    );
    let boundary_gets = requests
        .iter()
        .filter(|request| is_get(request, &boundary(&namespace_id)))
        .count();
    assert_eq!(
        boundary_gets, 4,
        "one search for the newest manifest reads the manifest boundary twice, the \
         claim's publication reads it once after its put, and the check of the claim once \
         more; {requests:?}"
    );
    for number in 1..=3 {
        let key = metadata_manifest_object(&namespace_id, &loonfs::ManifestNo(number));
        assert!(
            requests
                .iter()
                .filter(|request| is_get(request, &key))
                .count()
                <= 1,
            "{requests:?}"
        );
    }
    assert_eq!(
        requests.len(),
        10,
        "the claim and its fence share discovery; {requests:?}"
    );
    namespace
        .create_directory("/first")
        .await
        .expect("first publish");
    writer.drain().await.expect("drain");
    let requests = store.take();
    assert_eq!(
        requests.iter().map(kind_and_key).collect::<Vec<_>>(),
        [("put", "wal 2".to_owned())],
        "the first commit after the open sends its WAL put; {requests:?}"
    );

    for number in 1..31 {
        namespace
            .create_directory(&format!("/entry-{number}"))
            .await
            .expect("reach fold threshold");
    }
    namespace.wait_for_fold().await.expect("fold");
    writer.drain().await.expect("the fold's compaction settles");
    store.reset();
    namespace
        .create_directory("/after-fold")
        .await
        .expect("publish after fold");
    let requests = store.take();
    let before_put = requests
        .iter()
        .take_while(|request| {
            !(request.key().starts_with(&wal_prefix(&namespace_id))
                && matches!(request, RecordedOperation::Put { .. }))
        })
        .collect::<Vec<_>>();
    assert!(before_put.len() < requests.len(), "{requests:?}");
    assert_eq!(
        before_put
            .iter()
            .filter(|request| is_get(request, &boundary(&namespace_id)))
            .count(),
        0,
        "{requests:?}"
    );
    assert!(before_put.iter().filter(|request| matches!(request, RecordedOperation::Get { key, .. } if key.contains("/manifests/"))).count() <= 1, "{requests:?}");
    assert!(!before_put.iter().any(|request| matches!(request, RecordedOperation::Head { key } if key.contains("/manifests/"))), "{requests:?}");
    assert!(
        !before_put
            .iter()
            .any(|request| request.key().starts_with(&wal_prefix(&namespace_id))),
        "{requests:?}"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that the open after a create in the same runtime builds its claim
/// on the manifest 2 that the create published, so the open sends the six
/// requests of the claim and no search for the newest manifest, and the
/// first commit after it sends only its WAL put.
#[tokio::test]
async fn the_open_after_a_create_claims_on_the_created_manifest() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("discovery-test"))
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    store.reset();
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let requests = store.take();
    assert_eq!(
        requests.iter().map(kind_and_key).collect::<Vec<_>>(),
        claim_requests(&namespace_id, ManifestNo(3)),
        "{requests:?}"
    );
    namespace
        .create_directory("/first")
        .await
        .expect("first publish");
    writer.drain().await.expect("drain");
    let requests = store.take();
    assert_eq!(
        requests.iter().map(kind_and_key).collect::<Vec<_>>(),
        [("put", "wal 2".to_owned())],
        "{requests:?}"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that the first read after a create in the same runtime, with no
/// writer session, starts from the manifest 2 that the create installed as
/// the namespace's cached head, with no store request: the head's checks are
/// younger than the read's maximum staleness, its WAL tail is empty, and the
/// create wrote the manifest through the segment cache.
#[tokio::test]
async fn the_first_read_after_a_create_sends_no_request() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("discovery-test"))
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    store.reset();
    writer
        .namespace(&namespace_id)
        .stat("/")
        .await
        .expect("stat the root");
    let requests = store.take();
    assert_eq!(
        requests.iter().map(kind_and_key).collect::<Vec<_>>(),
        Vec::<(&str, String)>::new(),
        "{requests:?}"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a create whose manifest 2 put the store applied, and whose
/// task continues only after another request in the same runtime found the
/// namespace active, deleted it, and returned, installs no cached head. A
/// default eventual read in the creating runtime then loads the namespace by
/// discovery and returns `namespace_deleted`, instead of reading the live
/// manifest 2 within the read's maximum staleness.
#[tokio::test]
async fn a_create_whose_namespace_is_deleted_before_it_continues_installs_no_head() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let manifest_2 = metadata_manifest_object(&namespace_id, &ManifestNo(2));
    let boundary_key = boundary(&namespace_id);
    // Whether the put of manifest 2 has been sent, so the next boundary
    // read is the create's read after that put.
    let manifest_2_put = AtomicBool::new(false);
    let store = Arc::new(RecordingStore::new(
        BlockingStore::matching(
            LocalFsStore::new(directory.path()).expect("store"),
            move |operation| {
                if operation.key() == manifest_2
                    && OperationSelector::PutCreateIfAbsent.matches(operation.kind())
                {
                    manifest_2_put.store(true, Ordering::SeqCst);
                }
                operation.key() == boundary_key
                    && OperationSelector::Read.matches(operation.kind())
                    && manifest_2_put.load(Ordering::SeqCst)
            },
        ),
        KeyPredicate::any(),
    ));
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("discovery-test"))
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    store.inner().block_next();
    let (created, ()) = tokio::join!(writer.create_namespace(&namespace_id), async {
        // The store applied the create's put of manifest 2, and the create
        // waits on its boundary read after that put.
        store.inner().wait_until_blocked().await;
        writer
            .open_namespace(&namespace_id)
            .await
            .expect("open the active namespace")
            .delete()
            .await
            .expect("the deletion is acknowledged");
        store.inner().release();
    });
    created.expect("the create publishes manifest 2");
    assert_eq!(
        head_inserts(&writer),
        0,
        "neither the create nor the deleted session's end installs a head"
    );
    store.reset();
    let error = writer
        .namespace(&namespace_id)
        .stat("/")
        .await
        .expect_err("the read sees the acknowledged deletion");
    assert_eq!(error.code(), ErrorCode::NamespaceDeleted, "{error}");
    let requests = store.take();
    assert!(
        listed_manifests(&requests, &namespace_id),
        "no cached head served the read, so it ran discovery; {requests:?}"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a create whose install a read's drop prevented leaves the
/// cache as it is. A first read lists no manifests before the create starts
/// and fails with `namespace_not_found` after the create began to publish
/// manifest 2, so the create installs nothing. Reads that then find the
/// initializing manifest 1 run discovery each time, because manifest 1 isn't
/// cached. A strong read that starts before the create publishes manifest 2
/// and finishes after the create returns installs its head, so a default
/// eventual read in the same runtime then sends no request.
#[tokio::test]
async fn a_create_whose_install_a_read_prevented_leaves_no_head_cached() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let manifests = metadata_manifest_prefix(&namespace_id);
    let boundary_key = boundary(&namespace_id);
    // Whether the manifests have been listed, so the next boundary read is
    // the first read's second read of the boundary after an empty listing.
    let listed = AtomicBool::new(false);
    let store = Arc::new(RecordingStore::new(
        BlockingStore::matching(
            BlockingStore::new(
                LocalFsStore::new(directory.path()).expect("store"),
                KeyPredicate::exact(metadata_manifest_object(&namespace_id, &ManifestNo(2))),
                OperationSelector::PutCreateIfAbsent,
            ),
            move |operation| {
                if operation.key() == manifests && OperationSelector::List.matches(operation.kind())
                {
                    listed.store(true, Ordering::SeqCst);
                }
                operation.key() == boundary_key
                    && OperationSelector::Read.matches(operation.kind())
                    && listed.load(Ordering::SeqCst)
            },
        ),
        KeyPredicate::any(),
    ));
    let reads = store.inner();
    let puts = reads.inner();
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("discovery-test"))
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    reads.block_next();
    puts.block_next();
    let (first_done, first_finished) = tokio::sync::oneshot::channel();
    let (created_done, created_finished) = tokio::sync::oneshot::channel();
    let (first, (created, strong)) = tokio::join!(
        async {
            let first = writer.namespace(&namespace_id).stat("/").await;
            first_done
                .send(())
                .expect("the test waits for the first read");
            first
        },
        async {
            // The first read listed no manifests and waits on its second
            // read of the boundary.
            reads.wait_until_blocked().await;
            let create = async {
                let created = writer.create_namespace(&namespace_id).await;
                created_done
                    .send(())
                    .expect("the test waits for the create");
                created
            };
            tokio::join!(create, async {
                // The create took the start of the namespace's head and waits
                // on its put of manifest 2.
                puts.wait_until_blocked().await;
                reads.release();
                first_finished.await.expect("the first read finishes");
                initializing_read(&writer, &*store, &namespace_id).await;
                reads.block_next();
                let strong = writer.namespace(&namespace_id).strong();
                let (read, ()) = tokio::join!(strong.stat("/"), async {
                    // The strong read waits on its first read of the boundary
                    // while the create publishes manifest 2.
                    reads.wait_until_blocked().await;
                    puts.release();
                    created_finished.await.expect("the create finishes");
                    assert_eq!(
                        head_inserts(&writer),
                        0,
                        "the create installs no head after the first read's drop"
                    );
                    reads.release();
                });
                read
            })
        }
    );
    assert_eq!(
        first.expect_err("no manifest was listed").code(),
        ErrorCode::NamespaceNotFound
    );
    created.expect("the create publishes manifest 2");
    strong.expect("the strong read sees the created namespace");
    assert_eq!(
        head_inserts(&writer),
        1,
        "the strong read installs its head"
    );
    store.reset();
    writer
        .namespace(&namespace_id)
        .stat("/")
        .await
        .expect("the read sees the created namespace");
    let requests = store.take();
    assert!(
        requests.is_empty(),
        "the strong read's head serves the read; {requests:?}"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a create whose put of manifest 2 loses to another runtime's
/// leaves no head of the namespace cached. Reads in the create's runtime that
/// find the initializing manifest 1 while the create waits on its put run
/// discovery each time, and after the create returns, a default eventual read
/// in the same runtime runs discovery and sees the active namespace.
#[tokio::test]
async fn a_create_that_loses_its_put_leaves_no_head_cached() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::exact(metadata_manifest_object(&namespace_id, &ManifestNo(2))),
            OperationSelector::PutCreateIfAbsent,
        ),
        KeyPredicate::any(),
    ));
    let creator = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("creator"))
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("creator")
        .with_actor(loonfs_test_support::test_actor());
    let other = LoonFs::builder_with_store(
        Arc::new(LocalFsStore::new(directory.path()).expect("store")),
        loonfs::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("other"))
    .build()
    .await
    .expect("other runtime")
    .with_actor(loonfs_test_support::test_actor());
    store.inner().block_next();
    let (created, ()) = tokio::join!(creator.create_namespace(&namespace_id), async {
        // The create published manifest 1 and waits on its put of manifest 2.
        store.inner().wait_until_blocked().await;
        initializing_read(&creator, &*store, &namespace_id).await;
        other
            .create_namespace(&namespace_id)
            .await
            .expect("the other runtime publishes manifest 2");
        store.inner().release();
    });
    created.expect("the create finds the namespace active");
    assert_eq!(
        head_inserts(&creator),
        0,
        "no head of the namespace is cached"
    );
    read_after_discovery(&creator, &*store, &namespace_id).await;
    other.shutdown().await.expect("shutdown other");
    creator.shutdown().await.expect("shutdown creator");
}

/// Checks that a create that finds the namespace already active, because
/// another runtime finished the create and then claimed the namespace and
/// committed, installs no cached head. The first read in the create's
/// runtime loads the namespace by discovery and sees the other runtime's
/// commit, with no wait for the read's maximum staleness.
#[tokio::test]
async fn a_create_that_finds_the_namespace_claimed_leaves_the_first_read_to_discovery() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::family(DurableObjectFamily::PoolMember),
            OperationSelector::PutCreateIfAbsent,
        ),
        KeyPredicate::any(),
    ));
    let creator = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("creator"))
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("creator")
        .with_actor(loonfs_test_support::test_actor());
    let other = LoonFs::builder_with_store(
        Arc::new(LocalFsStore::new(directory.path()).expect("store")),
        loonfs::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("other"))
    .build()
    .await
    .expect("other runtime")
    .with_actor(loonfs_test_support::test_actor());
    store.inner().block_next();
    let (created, ()) = tokio::join!(creator.create_namespace(&namespace_id), async {
        // The create published manifest 1 and waits on its member entry.
        store.inner().wait_until_blocked().await;
        other
            .create_namespace(&namespace_id)
            .await
            .expect("the other runtime finishes the create");
        other
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .create_directory("/acknowledged")
            .await
            .expect("the other runtime's claim and commit");
        other.drain().await.expect("drain");
        store.inner().release();
    });
    created.expect("the create finds the namespace active");
    let namespace = creator.namespace(&namespace_id);
    store.reset();
    namespace
        .stat("/acknowledged")
        .await
        .expect("the first read sees the other runtime's commit");
    // The discovery reads the boundary, lists the manifests, and reads the
    // boundary again. It then reads the WAL objects above the other
    // runtime's claim, manifest 3, in a concurrent window whose reads can
    // finish in any order: the claim's fence, the commit, and the first
    // missing number. Last come the successor check and the boundary read
    // after it.
    let requests = store.take();
    let mut sent = requests.iter().map(kind_and_key).collect::<Vec<_>>();
    sent.sort();
    let mut expected = vec![
        ("get", boundary(&namespace_id)),
        ("list", metadata_manifest_prefix(&namespace_id)),
        ("get", boundary(&namespace_id)),
        ("get", "wal 1".to_owned()),
        ("get", "wal 2".to_owned()),
        ("get", "wal 3".to_owned()),
        (
            "head",
            metadata_manifest_object(&namespace_id, &ManifestNo(4)),
        ),
        ("get", boundary(&namespace_id)),
    ];
    expected.sort();
    assert_eq!(sent, expected, "{requests:?}");
    other.shutdown().await.expect("shutdown other");
    creator.shutdown().await.expect("shutdown creator");
}

/// Checks that the open of a fork's new namespace in the runtime that forked
/// it builds its claim on the fork's active manifest 2, with the same six
/// requests as the open after a create, and that the first commit after it
/// sends only its WAL put. The source's session folded the source's WAL tail
/// for the fork's snapshot of the head, and the commit's planning reads the
/// segments of that fold from the segment cache, because the fold wrote them
/// in this runtime.
#[tokio::test]
async fn the_open_after_a_fork_claims_on_the_forked_manifest() {
    let directory = tempfile::tempdir().expect("directory");
    let source_id = NamespaceId::parse("source").expect("source");
    let fork_id = NamespaceId::parse("fork").expect("fork");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("discovery-test"))
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer.create_namespace(&source_id).await.expect("source");
    writer
        .open_namespace(&source_id)
        .await
        .expect("open source")
        .create_directory("/inherited")
        .await
        .expect("source commit");
    writer
        .fork_namespace(&source_id, &fork_id)
        .await
        .expect("fork");
    store.reset();
    let fork = writer.open_namespace(&fork_id).await.expect("open fork");
    let requests = store.take();
    assert_eq!(
        requests.iter().map(kind_and_key).collect::<Vec<_>>(),
        claim_requests(&fork_id, ManifestNo(3)),
        "{requests:?}"
    );
    fork.create_directory("/inherited/child")
        .await
        .expect("first publish");
    writer.drain().await.expect("drain");
    let requests = store.take();
    assert_eq!(
        requests.iter().map(kind_and_key).collect::<Vec<_>>(),
        [("put", "wal 2".to_owned())],
        "{requests:?}"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a commit that depends on a commit made during a fold
/// succeeds after the session's position was dropped while the fold ran. The
/// session loads its position again after the fold, from the WAL above the
/// folded number, and the commit then sends only its WAL put.
#[tokio::test]
async fn a_directory_created_during_a_fold_is_seen_after_the_projection_is_dropped() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("dropped-projection").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::prefix(metadata_manifest_prefix(&namespace_id)),
            OperationSelector::Put,
        ),
        KeyPredicate::any(),
    ));
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("discovery-test"))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    let namespace_writer = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace_writer
        .create_directory("/first")
        .await
        .expect("first publish");
    store.inner().block_next();
    // The claim's fence and the first directory are two of the tail's WAL
    // objects, so the last of these directories reaches the fold trigger.
    for number in 1..FOLD_AT_WAL_OBJECTS.get() - 1 {
        namespace_writer
            .create_directory(&format!("/entry-{number}"))
            .await
            .expect("reach fold threshold");
    }
    store.inner().wait_until_blocked().await;
    store.reset();
    namespace_writer
        .create_directory("/during")
        .await
        .expect("publish during fold");
    let during_wal = store
        .take()
        .into_iter()
        .find_map(|request| match request {
            RecordedOperation::Put { key, .. } if key.starts_with(&wal_prefix(&namespace_id)) => {
                Some(key)
            }
            _ => None,
        })
        .expect("WAL above the folded number");
    // Dropping the writer's views drops the session's projection while the
    // fold runs. The compaction check that follows the fold loads the
    // session's position again.
    loonfs::test_support::drop_namespace_view(&writer, &namespace_id).await;
    store.reset();
    store.inner().release();
    namespace_writer.wait_for_fold().await.expect("fold");
    writer.drain().await.expect("the fold's compaction settles");
    let reload = store.take();
    assert_eq!(
        reload
            .iter()
            .filter(|request| is_get(request, &boundary(&namespace_id)))
            .count(),
        4,
        "the fold reads the manifest boundary after its put, the search for the newest \
         manifest reads it twice, and the check of the loaded manifest once more; {reload:?}"
    );
    assert_eq!(
        reload
            .iter()
            .filter(|request| is_get(request, request.key())
                && request
                    .key()
                    .starts_with(&metadata_manifest_prefix(&namespace_id)))
            .count(),
        0,
        "the fold's publication cached the fold's manifest; {reload:?}"
    );
    assert_eq!(
        reload
            .iter()
            .filter(|request| matches!(request, RecordedOperation::Head { .. }))
            .count(),
        1,
        "one successor check; {reload:?}"
    );
    assert!(
        reload.iter().any(|request| is_get(request, &during_wal)),
        "{reload:?}"
    );
    let during_wal_no = loonfs_objectstore::layout::wal_no_of(&during_wal).expect("WAL number");
    assert!(
        reload
            .iter()
            .filter(|request| is_get(request, request.key()))
            .filter_map(|request| loonfs_objectstore::layout::wal_no_of(request.key()))
            .all(|number| number >= during_wal_no),
        "{reload:?}"
    );

    namespace_writer
        .create_directory("/during/child")
        .await
        .expect("publish depends on the commit made during the fold");
    let requests = store.take();
    assert!(
        matches!(
            requests.as_slice(),
            [RecordedOperation::Put { key, .. }] if key.starts_with(&wal_prefix(&namespace_id))
        ),
        "the commit starts from the position that the session loaded: {requests:?}"
    );
    let reader = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("fresh reader");
    let namespace = reader.namespace(&namespace_id);
    namespace
        .stat("/during/child")
        .await
        .expect("durable child");
    writer.shutdown().await.expect("shutdown");
}

/// Returns the requests of an open whose claim of `namespace_id` builds on
/// the manifest before `claim_no` without a request first: the claim's put
/// and the boundary read after the put, a WAL read for the tip, the fence,
/// and the successor check and boundary read after the fence.
fn claim_requests(namespace_id: &NamespaceId, claim_no: ManifestNo) -> Vec<(&'static str, String)> {
    vec![
        ("put", metadata_manifest_object(namespace_id, &claim_no)),
        ("get", boundary(namespace_id)),
        ("get", "wal 1".to_owned()),
        ("put", "wal 1".to_owned()),
        (
            "head",
            metadata_manifest_object(namespace_id, &ManifestNo(claim_no.0 + 1)),
        ),
        ("get", boundary(namespace_id)),
    ]
}

/// Reads the root of `namespace_id`, which is initializing, twice through
/// `writer`, and checks that each read returns `namespace_not_found` after
/// it lists the namespace's manifests, which shows that the first read
/// cached no head.
async fn initializing_read<S>(
    writer: &LoonFs<loonfs::Writable>,
    store: &RecordingStore<S>,
    namespace_id: &NamespaceId,
) {
    for _ in 0..2 {
        store.reset();
        expect_code(
            writer.namespace(namespace_id).stat("/").await,
            ErrorCode::NamespaceNotFound,
        );
        let requests = store.take();
        assert!(
            listed_manifests(&requests, namespace_id),
            "the read ran no discovery; {requests:?}"
        );
    }
}

/// Checks that a default read of `namespace_id` through `writer` succeeds
/// after it lists the namespace's manifests, which shows that the runtime had
/// no cached head of the namespace.
async fn read_after_discovery<S>(
    writer: &LoonFs<loonfs::Writable>,
    store: &RecordingStore<S>,
    namespace_id: &NamespaceId,
) {
    store.reset();
    writer
        .namespace(namespace_id)
        .stat("/")
        .await
        .expect("the read after the create sees the namespace");
    let requests = store.take();
    assert!(
        listed_manifests(&requests, namespace_id),
        "no cached head served the read, so it ran discovery; {requests:?}"
    );
}

/// Counts the heads that `runtime`'s metadata cache has inserted.
fn head_inserts<M>(runtime: &LoonFs<M>) -> usize {
    runtime.metadata_cache().stats().heads.inserts
}

/// Returns whether `requests` include a listing of the namespace's manifests.
fn listed_manifests(requests: &[RecordedOperation], namespace_id: &NamespaceId) -> bool {
    requests
        .iter()
        .map(kind_and_key)
        .any(|request| request == ("list", metadata_manifest_prefix(namespace_id)))
}

/// Returns the request's kind and key, with a conditional read counted as a
/// read and a WAL object's key written as `wal N`.
fn kind_and_key(request: &RecordedOperation) -> (&'static str, String) {
    let kind = match request {
        RecordedOperation::Head { .. } => "head",
        RecordedOperation::Get { .. } | RecordedOperation::GetWithMetadata { .. } => "get",
        RecordedOperation::Put { .. } | RecordedOperation::PutStreamed { .. } => "put",
        RecordedOperation::List { .. } => "list",
        _ => "other",
    };
    let key = match loonfs_objectstore::layout::wal_no_of(request.key()) {
        Some(wal_no) => format!("wal {}", wal_no.0),
        None => request.key().to_owned(),
    };
    (kind, key)
}

fn is_get(request: &RecordedOperation, expected_key: &str) -> bool {
    matches!(request, RecordedOperation::Get { key, .. } | RecordedOperation::GetWithMetadata { key, .. } if key == expected_key)
}
