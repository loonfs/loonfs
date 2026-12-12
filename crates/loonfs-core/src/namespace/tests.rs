//! Namespace installation, numbered publication, and fork ownership contracts.

use crate::commit::engine::NamespaceCommitEngine;
use crate::limits::{
    MAX_TAIL_COMMIT_AGE_MS, METADATA_PUBLICATION_BUDGET_MS, OPERATION_SNAPSHOT_TTL_MS,
};
use crate::manifest::tests::control_requests;
use crate::namespace::fork::ForkOutcome;
use crate::namespace::held::Held;
use crate::namespace::store::NamespaceStore;
use crate::test_support::{NamespaceFixture, WriterAt};
use crate::wal::tests::publish;
use crate::CoreError;
use loonfs_objectstore::layout::{parse_object_key, DurableObjectFamily};
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_objectstore::{
    keys::{boundary, metadata_manifest_object, metadata_manifest_prefix, pool_member},
    local_fs_store::LocalFsStore,
    ObjectStore,
};
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::stores::{
    BlockingStore, FailStore, InjectedError, KeyPredicate, OperationSelector, RecordedOperation,
    RecordingStore,
};
use loonfs_types::format::control::{NamespaceStatus, SnapshotOwner, SnapshotPayload};
use loonfs_types::format::manifest::NamespaceManifestPayload;
use loonfs_types::options::AttributeInclusion;
use loonfs_types::{DestinationBehavior, ErrorCode, ManifestNo, NamespaceId, SnapshotId};
use std::assert_matches;
use std::sync::Arc;
use tempfile::tempdir;

/// The store operations of the create in
/// `a_new_namespace_is_looked_up_before_its_first_write`: 3 for the lookup, 2
/// for manifest 1, 1 for the member entry, and 2 for manifest 2.
const CREATE_STORE_OPERATIONS: usize = 8;

/// The store operations of the fork in
/// `a_new_namespace_is_looked_up_before_its_first_write`, after the fold of
/// the source's WAL tail: 7 for the discovery of the folded source, 2 for the
/// check of the snapshot that the fork is built from, 1 for the fork point
/// snapshot, 1 for the member entry, and the target's lookup and its two
/// manifests.
const FORK_STORE_OPERATIONS: usize = 23;

/// The store operations of the deletion in
/// `a_delete_of_an_initializing_namespace_publishes_the_tombstone_without_a_writer_session`:
/// 4 for the search for the newest manifest, 1 for the tombstone's put, and
/// 1 for the boundary read after the put.
const INITIALIZING_DELETE_STORE_OPERATIONS: usize = 6;

impl<S: ObjectStore> crate::namespace::store::NamespaceStore<S> {
    /// Acquires the namespace's writer epoch for `writer_id`, as a test that
    /// needs a fence without a writer session does.
    pub(crate) async fn acquire_writer_epoch(
        &self,
        writer_id: &loonfs_types::WriterId,
    ) -> crate::error::Result<crate::namespace::writer_epoch::AcquiredWriter> {
        Ok(self.acquire_writer(writer_id).await?.writer)
    }
}

fn context() -> WriterAt {
    crate::test_support::writer_at("writer", 1_000)
}

/// Returns the key of every member entry in `store`.
async fn member_entry_keys<S: ObjectStore>(store: &S) -> Vec<String> {
    store
        .list_prefix("pools/")
        .await
        .expect("list the pools")
        .into_iter()
        .filter(|key| {
            parse_object_key(key)
                .is_some_and(|parsed| parsed.family() == DurableObjectFamily::PoolMember)
        })
        .collect()
}

/// Does what a create of `namespace_id` with `options` does through manifest
/// 1 in the store at `root`, and stops there, because the store refuses the
/// member entry's put. Returns manifest 1.
async fn half_done_create(
    root: &std::path::Path,
    namespace_id: &NamespaceId,
    options: &loonfs_types::options::CreateNamespaceOptions,
) -> NamespaceManifestPayload {
    let store = LocalFsStore::new(root).expect("store");
    let refusing = FailStore::new(
        LocalFsStore::new(root).expect("store"),
        KeyPredicate::family(DurableObjectFamily::PoolMember),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::PermissionDenied("refused".to_owned()),
    );
    refusing.fail_next(1);
    crate::test_support::NamespaceFixture::new(&refusing, namespace_id, &context())
        .create_with_options(options)
        .await
        .expect_err("the create stops at the member entry");
    let manifests = manifest_payloads(&store, namespace_id).await;
    let [manifest_1] = &manifests[..] else {
        panic!("manifest 1 alone, got {manifests:?}");
    };
    assert_eq!(manifest_1.status, NamespaceStatus::Initializing {});
    manifest_1.clone()
}

/// Returns `manifests` with each publication ID replaced by the first
/// manifest's, so a test can compare a later manifest with the first one as
/// the successor rules change it. (Each put generates its own ID.)
fn with_the_first_publication_id(
    mut manifests: Vec<NamespaceManifestPayload>,
) -> Vec<NamespaceManifestPayload> {
    let first = manifests[0].publication_id.clone();
    for manifest in &mut manifests {
        manifest.publication_id = first.clone();
    }
    manifests
}

/// Returns every manifest of `namespace_id`, from manifest 1 up to the first
/// number without a manifest.
async fn manifest_payloads<S: ObjectStore>(
    store: S,
    namespace_id: &NamespaceId,
) -> Vec<NamespaceManifestPayload> {
    let namespace = crate::test_support::namespace_store(store, namespace_id);
    let mut manifests = Vec::new();
    for manifest_no in (1..).map(ManifestNo) {
        let Some(manifest) = namespace
            .load_manifest_by_no(manifest_no)
            .await
            .expect("load a manifest")
        else {
            return manifests;
        };
        manifests.push(manifest.payload().clone());
    }
    manifests
}

/// Returns the snapshot records of `namespace_id`, in key order.
async fn snapshot_records<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
) -> Vec<SnapshotPayload> {
    let mut records = Vec::new();
    for key in store
        .list_prefix(&loonfs_objectstore::keys::snapshot_prefix(namespace_id))
        .await
        .expect("list the snapshots")
    {
        records.push(
            crate::snapshot::record::load_snapshot_record_at_key(store, &key)
                .await
                .expect("load a snapshot record")
                .state,
        );
    }
    records
}

/// Returns the fork snapshots of `source`.
async fn fork_snapshots<S: ObjectStore>(store: &S, source: &NamespaceId) -> Vec<SnapshotId> {
    snapshot_records(store, source)
        .await
        .into_iter()
        .filter(|record| matches!(record.owner, SnapshotOwner::Fork { .. }))
        .map(|record| record.snapshot_id)
        .collect()
}

/// Checks that a create with the same request as a create that's waiting on
/// its member entry finishes the namespace, that both creates return the
/// same pool ID, and that a create with another retention window returns
/// `namespace_exists` while the first create still finishes the namespace.
#[tokio::test]
async fn a_create_finishes_a_concurrent_create_with_the_same_request_and_refuses_other_options() {
    let other_window = loonfs_types::options::CreateNamespaceOptions {
        retention_window_ms: loonfs_types::RetentionWindow::new(7 * 24 * 60 * 60 * 1_000).ok(),
        ..Default::default()
    };
    for (second_options, second_finishes) in [(Default::default(), true), (other_window, false)] {
        let directory = tempdir().expect("directory");
        let namespace_id = NamespaceId::parse("created").expect("namespace");
        let store = BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::family(DurableObjectFamily::PoolMember),
            OperationSelector::PutCreateIfAbsent,
        );
        store.block_next();
        let context = context();
        let namespace = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context);
        let (first, second) = futures::join!(namespace.create(), async {
            store.wait_until_blocked().await;
            let result =
                crate::test_support::NamespaceFixture::new(store.inner(), &namespace_id, &context)
                    .create_with_options(&second_options)
                    .await;
            store.release();
            result
        });
        let first = first.expect("the first create finishes the namespace");
        if second_finishes {
            assert_eq!(second.expect("the second create finishes it too"), first);
        } else {
            assert_matches!(second, Err(CoreError::NamespaceExists { .. }));
        }
        assert_eq!(
            member_entry_keys(&store).await,
            vec![pool_member(&first.pool_id, &namespace_id)]
        );
        let manifests = manifest_payloads(&store, &namespace_id).await;
        assert_eq!(
            manifests
                .iter()
                .map(|manifest| manifest.status)
                .collect::<Vec<_>>(),
            [NamespaceStatus::Initializing {}, NamespaceStatus::Active {}]
        );
    }
}

/// Checks that a create and a fork each look for the new namespace before
/// their first write, publish manifest 1 with its put and one read of the
/// manifest boundary, write the member entry, publish manifest 2, and return
/// the state that manifest 2 records. A fork also writes a temporary snapshot
/// before manifest 1, and its fork snapshot after the member entry.
#[tokio::test]
async fn a_new_namespace_is_looked_up_before_its_first_write() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let source = NamespaceId::parse("source").expect("source");
    let target = NamespaceId::parse("target").expect("target");
    let created = crate::test_support::NamespaceFixture::new(&store, &source, &context())
        .create()
        .await
        .expect("create");
    let operations = store.take();
    let member_entry = pool_member(&created.pool_id, &source);
    assert_eq!(
        operations
            .iter()
            .map(RecordedOperation::key)
            .collect::<Vec<_>>(),
        [
            boundary(&source),
            metadata_manifest_prefix(&source),
            boundary(&source),
            metadata_manifest_object(&source, &ManifestNo(1)),
            boundary(&source),
            member_entry.clone(),
            metadata_manifest_object(&source, &ManifestNo(2)),
            boundary(&source),
        ]
    );
    assert_eq!(operations.len(), CREATE_STORE_OPERATIONS);
    assert_matches!(&operations[5], RecordedOperation::Put { .. });
    let lookup = |namespace_id: &NamespaceId| {
        vec![
            ("get", boundary(namespace_id)),
            ("list", metadata_manifest_prefix(namespace_id)),
            ("get", boundary(namespace_id)),
        ]
    };
    let first_manifest = |namespace_id: &NamespaceId| {
        vec![
            (
                "put",
                metadata_manifest_object(namespace_id, &ManifestNo(1)),
            ),
            ("get", boundary(namespace_id)),
        ]
    };
    let second_manifest = |namespace_id: &NamespaceId| {
        vec![
            (
                "put",
                metadata_manifest_object(namespace_id, &ManifestNo(2)),
            ),
            ("get", boundary(namespace_id)),
        ]
    };
    assert_eq!(
        control_requests(&source, &operations),
        [
            lookup(&source),
            first_manifest(&source),
            second_manifest(&source)
        ]
        .concat()
    );
    let entry = loonfs_types::format::control::decode_control_object::<
        loonfs_types::format::control::PoolMemberPayload,
    >(
        &store
            .get(&member_entry, None)
            .await
            .expect("get the member entry")
            .expect("a member entry"),
        loonfs_types::format::control::ControlObjectKind::PoolMember,
    )
    .expect("decode the member entry");
    assert_eq!(
        entry.payload(),
        &loonfs_types::format::control::PoolMemberPayload {
            pool_id: created.pool_id.clone(),
            namespace_id: source.clone(),
        }
    );
    let manifests = manifest_payloads(&store, &source).await;
    assert_eq!(
        manifests
            .iter()
            .map(|manifest| manifest.status)
            .collect::<Vec<_>>(),
        [NamespaceStatus::Initializing {}, NamespaceStatus::Active {}]
    );
    assert_eq!(
        created,
        crate::test_support::namespace_store(&store, &source)
            .load_metadata()
            .await
            .expect("load the created namespace")
    );
    publish(
        &mut NamespaceCommitEngine::new(
            crate::test_support::namespace_store(&store, &source),
            context().writer_id,
        ),
        "inherited",
    )
    .await
    .expect("source data");
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    let folded = fixture.fold_before_fork().await.expect("fold the WAL tail");
    // The fold's requests are pinned in
    // `a_session_fold_sends_these_requests_in_order`.
    store.reset();
    let forked = fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .engine()
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            folded,
        )
        .await
        .expect("fork")
        .created()
        .expect("a fork of a tail with no old commit");
    let operations = store.take();
    let manifest_2 = metadata_manifest_object(&target, &ManifestNo(2));
    assert_eq!(
        control_requests(&target, &operations),
        [
            lookup(&target),
            first_manifest(&target),
            second_manifest(&target),
        ]
        .concat()
    );
    assert_eq!(operations.len(), FORK_STORE_OPERATIONS, "{operations:?}");
    let snapshots = loonfs_objectstore::keys::snapshot_prefix(&source);
    let snapshot_puts = operations
        .iter()
        .enumerate()
        .filter_map(|(index, operation)| match operation {
            RecordedOperation::Put { key, .. } if key.starts_with(&snapshots) => Some((index, key)),
            _ => None,
        })
        .collect::<Vec<_>>();
    let [(temporary_put, temporary_key), (fork_put, fork_key)] = snapshot_puts[..] else {
        panic!("a temporary snapshot and a fork snapshot, got {operations:?}");
    };
    let position = |key: &str| {
        operations
            .iter()
            .position(|operation| operation.key() == key)
            .expect(key)
    };
    let target_boundary_reads = operations
        .iter()
        .enumerate()
        .filter(|(_, operation)| operation.key() == boundary(&target))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let target_entry = position(&pool_member(&created.pool_id, &target));
    // The fork point snapshot's put comes between manifest 1's boundary read
    // and the member entry.
    assert!(
        temporary_put < position(&metadata_manifest_object(&target, &ManifestNo(1)))
            && target_boundary_reads[2] + 2 == target_entry
            && target_entry < fork_put
            && fork_put < position(&manifest_2),
        "{operations:?}"
    );
    let record = |key: &str| {
        let store = &store;
        let key = key.to_owned();
        async move {
            crate::snapshot::record::load_snapshot_record_at_key(store, &key)
                .await
                .expect("load the snapshot record")
                .state
        }
    };
    let temporary = record(temporary_key).await;
    assert_eq!(
        temporary.owner,
        SnapshotOwner::User {
            name: None,
            expires_at_ms: Some(temporary.created_at_ms + OPERATION_SNAPSHOT_TTL_MS),
            deleted_at_ms: None,
        }
    );
    assert_eq!(
        record(fork_key).await.owner,
        SnapshotOwner::Fork {
            target_namespace_id: target.clone(),
        }
    );
    assert_eq!(
        operations
            .iter()
            .filter(|operation| operation.key().starts_with("pools/"))
            .map(RecordedOperation::key)
            .collect::<Vec<_>>(),
        [pool_member(&created.pool_id, &target)]
    );
    let manifests = manifest_payloads(&store, &target).await;
    let [manifest_1, manifest_2] = &manifests[..] else {
        panic!("manifests 1 and 2, got {manifests:?}");
    };
    assert_eq!(manifest_1.status, NamespaceStatus::Initializing {});
    assert_eq!(
        manifest_2,
        &NamespaceManifestPayload {
            manifest_no: ManifestNo(2),
            publication_id: manifest_2.publication_id.clone(),
            ..manifest_1.activated()
        }
    );
    assert!(forked.fork_basis.is_some());
    assert_eq!(
        forked,
        crate::test_support::namespace_store(&store, &target)
            .load_metadata()
            .await
            .expect("load the fork")
    );
}

/// Checks that identical bytes at manifest 1 confirm a create and a fork
/// after a lost response, that both then publish manifest 2, and that a
/// create of the existing namespace with `allow_existing` returns the
/// namespace and writes no member entry.
#[tokio::test]
async fn an_ambiguous_first_manifest_confirms_a_create_and_a_fork() {
    let directory = tempdir().expect("directory");
    let source = NamespaceId::parse("source").expect("source");
    let target = NamespaceId::parse("target").expect("target");
    let source_key = metadata_manifest_object(&source, &ManifestNo(1));
    let target_key = metadata_manifest_object(&target, &ManifestNo(1));
    let store = FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::new(move |key| key == source_key || key == target_key),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::Transport("response lost".to_owned()),
    )
    .apply_then_fail();
    store.fail_next(1);
    let actor_id = loonfs_test_support::test_actor();
    let created = crate::test_support::NamespaceFixture::new(&store, &source, &context())
        .create()
        .await
        .expect("the pool ID proves authorship from matching bytes");
    assert_eq!(store.attempts(), 1);
    let adopted = crate::test_support::NamespaceFixture::new(&store, &source, &context())
        .engine()
        .bootstrap_namespace(
            &actor_id,
            &loonfs_types::options::CreateNamespaceOptions {
                allow_existing: true,
                ..Default::default()
            },
        )
        .await
        .expect("allow existing returns the created namespace");
    assert_eq!(adopted, created);
    assert_eq!(
        member_entry_keys(&store).await,
        vec![pool_member(&created.pool_id, &source)]
    );
    store.fail_next(1);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    let forked = fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .engine()
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &actor_id,
            fixture.fold_before_fork().await.expect("fold the WAL tail"),
        )
        .await
        .expect("fork snapshot proves authorship from matching bytes")
        .created()
        .expect("a fork of a tail with no old commit");
    assert!(forked.fork_basis.is_some());
    assert_eq!(store.attempts(), 1);
    assert_eq!(store.remaining(), 0);
    let manifests = manifest_payloads(&store, &target).await;
    assert_eq!(
        manifests
            .iter()
            .map(|manifest| manifest.status)
            .collect::<Vec<_>>(),
        [NamespaceStatus::Initializing {}, NamespaceStatus::Active {}]
    );
}

/// Checks that a create whose member entry put has an unknown outcome sends
/// the put again after its read-back finds no entry, and that a create whose
/// manifest 1 put has an unknown outcome writes no entry, so a later create
/// with the same request finishes the namespace.
#[tokio::test]
async fn a_lost_member_entry_put_is_sent_again_and_a_lost_manifest_one_put_leaves_an_initializing_namespace(
) {
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let manifest_key = metadata_manifest_object(&namespace_id, &ManifestNo(1));
    for (keys, creates) in [
        (KeyPredicate::family(DurableObjectFamily::PoolMember), true),
        (KeyPredicate::exact(&manifest_key), false),
    ] {
        let directory = tempdir().expect("directory");
        let store = FailStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            keys,
            OperationSelector::PutCreateIfAbsent,
            InjectedError::Transport("request lost".to_owned()),
        );
        store.fail_next(1);
        let created = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context())
            .create()
            .await;
        if creates {
            created.expect("the create sends the member entry put again");
        } else {
            assert_matches!(
                created.expect_err("the create fails"),
                crate::CoreError::OutcomeUnknown { object_key, .. } if object_key == manifest_key
            );
            assert!(member_entry_keys(store.inner()).await.is_empty());
            crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context())
                .create()
                .await
                .expect("a later create with the same request finishes the namespace");
        }
        assert_eq!(member_entry_keys(store.inner()).await.len(), 1);
        let manifests = manifest_payloads(store.inner(), &namespace_id).await;
        assert_eq!(
            manifests
                .iter()
                .map(|manifest| manifest.status)
                .collect::<Vec<_>>(),
            [NamespaceStatus::Initializing {}, NamespaceStatus::Active {}]
        );
    }
}

/// Checks that a create call with the request of a create that stopped after
/// manifest 1 writes the member entry in the pool that manifest 1 records,
/// and publishes manifest 2.
#[tokio::test]
async fn a_create_that_stopped_after_manifest_one_is_finished_by_the_same_request() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let manifest_1 = half_done_create(directory.path(), &namespace_id, &Default::default()).await;
    assert!(member_entry_keys(&store).await.is_empty());
    let created = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context())
        .create()
        .await
        .expect("finish the create");
    assert_eq!(created.pool_id, manifest_1.pool_id);
    assert_eq!(
        member_entry_keys(&store).await,
        [pool_member(&manifest_1.pool_id, &namespace_id)]
    );
    assert_eq!(
        with_the_first_publication_id(manifest_payloads(&store, &namespace_id).await),
        [
            manifest_1.clone(),
            NamespaceManifestPayload {
                manifest_no: ManifestNo(2),
                ..manifest_1.activated()
            }
        ]
    );
    assert_eq!(
        created,
        crate::test_support::namespace_store(&store, &namespace_id)
            .load_metadata()
            .await
            .expect("load the created namespace")
    );
}

/// Checks that a create can't finish an initializing fork and a fork can't
/// finish an initializing create, and that neither writes anything to the
/// namespace.
#[tokio::test]
async fn a_create_never_finishes_a_fork_and_a_fork_never_finishes_a_create() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (source, target) = source_and_target();
    let (_, fork_manifest_1) =
        crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
    for allow_existing in [false, true] {
        let created = crate::test_support::NamespaceFixture::new(&store, &target, &context())
            .create_with_options(&loonfs_types::options::CreateNamespaceOptions {
                allow_existing,
                ..Default::default()
            })
            .await;
        assert_matches!(created, Err(CoreError::NamespaceExists { .. }));
    }
    assert_eq!(
        manifest_payloads(&store, &target).await,
        std::slice::from_ref(&fork_manifest_1)
    );
    let created = NamespaceId::parse("created").expect("namespace");
    let create_manifest_1 = half_done_create(directory.path(), &created, &Default::default()).await;
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    let forked = fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .engine()
                .find_fork_target(&created)
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            fixture.fold_before_fork().await.expect("fold the WAL tail"),
        )
        .await;
    assert_matches!(forked, Err(CoreError::NamespaceExists { .. }));
    assert_eq!(
        manifest_payloads(&store, &created).await,
        [create_manifest_1]
    );
    assert_eq!(
        member_entry_keys(&store).await,
        [pool_member(&fork_manifest_1.pool_id, &source)],
        "only the source has a member entry"
    );
    assert!(fork_snapshots(&store, &source).await.is_empty());
}

/// Checks that a create with `allow_existing` and another retention window
/// returns `namespace_exists` for an initializing create,
/// because an initializing namespace isn't an existing one, and writes
/// nothing to it.
#[tokio::test]
async fn a_create_with_allow_existing_returns_namespace_exists_for_an_initializing_namespace_with_other_options(
) {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("created").expect("namespace");
    let manifest_1 = half_done_create(directory.path(), &namespace_id, &Default::default()).await;
    let other_window = loonfs_types::options::CreateNamespaceOptions {
        allow_existing: true,
        retention_window_ms: loonfs_types::RetentionWindow::new(7 * 24 * 60 * 60 * 1_000).ok(),
    };
    let created = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context())
        .create_with_options(&other_window)
        .await;
    assert_matches!(created, Err(CoreError::NamespaceExists { .. }));
    assert_eq!(manifest_payloads(&store, &namespace_id).await, [manifest_1]);
    assert!(member_entry_keys(&store).await.is_empty());
}

#[tokio::test]
async fn nested_forks_read_copied_runs_without_source_control_reads() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let source = NamespaceId::parse("source").expect("source");
    let target = NamespaceId::parse("target").expect("target");
    let nested = NamespaceId::parse("nested").expect("nested");
    crate::test_support::NamespaceFixture::new(&store, &source, &context())
        .create()
        .await
        .expect("create");
    publish(
        &mut NamespaceCommitEngine::new(
            crate::test_support::namespace_store(&store, &source),
            context().writer_id,
        ),
        "inherited",
    )
    .await
    .expect("source data");
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .engine()
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            fixture.fold_before_fork().await.expect("fold the WAL tail"),
        )
        .await
        .expect("fork");
    let target_manifest = crate::test_support::namespace_store(&store, &target)
        .load_current_manifest()
        .await
        .expect("target manifest");
    assert!(target_manifest
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .all(|segment| segment.owner_namespace_id == source));
    publish(
        &mut NamespaceCommitEngine::new(
            crate::test_support::namespace_store(&store, &target),
            context().writer_id,
        ),
        "child",
    )
    .await
    .expect("unfolded child data");
    let fixture = crate::test_support::NamespaceFixture::new(&store, &target, &context());
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .engine()
                .find_fork_target(&nested)
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            fixture.fold_before_fork().await.expect("fold the WAL tail"),
        )
        .await
        .expect("nested fork");
    let manifest = crate::test_support::namespace_store(&store, &nested)
        .load_current_manifest()
        .await
        .expect("nested manifest");
    let owners = manifest
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .map(|segment| segment.owner_namespace_id.clone())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        owners,
        [source.clone(), target.clone()].into_iter().collect()
    );
    let source_boundary = boundary(&source);
    let target_boundary = boundary(&target);
    let source_manifests = loonfs_objectstore::keys::metadata_manifest_prefix(&source);
    let target_manifests = loonfs_objectstore::keys::metadata_manifest_prefix(&target);
    let store = RecordingStore::new(
        store,
        KeyPredicate::new(move |key| {
            key == source_boundary
                || key == target_boundary
                || key.starts_with(&source_manifests)
                || key.starts_with(&target_manifests)
        }),
    );
    let namespace = crate::test_support::namespace_store(&store, &nested);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("nested view");
    for path in ["/inherited", "/child"] {
        view.resolve_path(
            path,
            AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("inherited path");
    }
    assert_eq!(store.count(OperationSelector::Any), 0);
}

#[tokio::test]
async fn fork_into_a_deleted_id_leaves_no_source_snapshot() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let source = NamespaceId::parse("source").expect("namespace");
    let target = NamespaceId::parse("deleted-target").expect("namespace");
    let context = context();
    for namespace_id in [&source, &target] {
        crate::test_support::NamespaceFixture::new(&store, namespace_id, &context)
            .create()
            .await
            .expect("bootstrap");
    }
    NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &target),
        context.writer_id.clone(),
    )
    .delete_namespace_alone(
        &crate::test_support::administrator_of(&store, &target),
        Default::default(),
    )
    .await
    .expect("delete target");
    store.reset();
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context);
    let error = fixture
        .engine()
        .find_fork_target(&target)
        .await
        .expect_err("deleted target");
    assert_eq!(error.code(), ErrorCode::NamespaceDeleted);
    // The fork finds the target's tombstone before its first write, so it
    // writes and deletes nothing.
    assert_eq!(store.counts().create_if_absent_puts, 0);
    assert_eq!(store.counts().compare_and_swaps, 0);
    assert_eq!(store.counts().deletes, 0);
    assert!(store
        .list_prefix(&loonfs_objectstore::keys::snapshot_prefix(&source))
        .await
        .expect("fork snapshots")
        .is_empty());
}

/// Checks that a fork whose manifest 1 loses to a create, or to a create and a
/// delete, writes no fork snapshot and leaves its temporary snapshot to
/// expire.
#[tokio::test]
async fn a_fork_that_loses_target_publication_writes_no_fork_snapshot() {
    for deleted in [false, true] {
        let directory = tempdir().expect("directory");
        let source = NamespaceId::parse("source").expect("source");
        let target = NamespaceId::parse("target").expect("target");
        let snapshot_prefix = loonfs_objectstore::keys::snapshot_prefix(&source);
        let store = BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::prefix(&snapshot_prefix),
            OperationSelector::PutCreateIfAbsent,
        );
        let setup = context();
        let actor = loonfs_test_support::test_actor();
        crate::test_support::NamespaceFixture::new(&store, &source, &setup)
            .create()
            .await
            .expect("source");
        store.block_next();
        let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &setup);
        let engine = fixture.engine();
        let administrator = crate::test_support::administrator(&engine);
        let fork = engine.fork_namespace(
            &administrator,
            engine
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &actor,
            fixture.fold_before_fork().await.expect("fold the WAL tail"),
        );
        let competing_create = async {
            store.wait_until_blocked().await;
            crate::test_support::NamespaceFixture::new(store.inner(), &target, &setup)
                .create()
                .await
                .expect("competing create");
            if deleted {
                crate::test_support::NamespaceFixture::new(store.inner(), &target, &setup)
                    .engine()
                    .delete_namespace(
                        &crate::test_support::administrator_of(store.inner(), &target),
                        Default::default(),
                    )
                    .await
                    .expect("competing delete");
            }
            store.release();
        };
        let (result, ()) = tokio::join!(fork, competing_create);
        assert_eq!(
            result.expect_err("lost fork").code(),
            if deleted {
                ErrorCode::NamespaceDeleted
            } else {
                ErrorCode::NamespaceExists
            }
        );
        let records = snapshot_records(&store, &source).await;
        let [temporary] = &records[..] else {
            panic!("only the temporary snapshot, got {records:?}");
        };
        assert_matches!(
            temporary.owner,
            SnapshotOwner::User {
                name: None,
                expires_at_ms: Some(_),
                deleted_at_ms: None,
            }
        );
    }
}

/// Checks that a writer session's deletion over unfolded commits publishes
/// its tombstone over the fold's manifest, which the fold recorded as the
/// session's newest published manifest: between the fold's put and the
/// tombstone's put, the deletion sends only the boundary read after the
/// fold's put.
#[tokio::test]
async fn a_deletion_publishes_its_tombstone_from_the_position_its_fold_moved() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let namespace_id = NamespaceId::parse("deleted-after-fold").expect("namespace");
    let context = context();
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        context.writer_id.clone(),
    );
    publish(&mut engine, "first").await.expect("first commit");
    let last = publish(&mut engine, "second").await.expect("second commit");
    store.reset();

    let deleted = engine
        .delete_namespace_alone(
            &crate::test_support::administrator_of(&store, &namespace_id),
            Default::default(),
        )
        .await
        .expect("delete");

    assert_eq!(deleted.head_seq, last.committed_seq);
    let operations = store.take();
    let manifest_prefix = metadata_manifest_prefix(&namespace_id);
    let manifest_puts = operations
        .iter()
        .enumerate()
        .filter(|(_, operation)| {
            matches!(operation, RecordedOperation::Put { key, .. } if key.starts_with(&manifest_prefix))
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let [fold, tombstone] = manifest_puts[..] else {
        panic!("the fold and the tombstone, got {operations:?}");
    };
    let between = &operations[fold + 1..tombstone];
    assert!(
        matches!(between, [read] if read.key() == boundary(&namespace_id)),
        "{between:?}"
    );
    let current = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("current manifest");
    assert!(current.payload().status.is_deleted());
    assert_eq!(current.object_key, operations[tombstone].key());
}

fn source_and_target() -> (NamespaceId, NamespaceId) {
    (
        NamespaceId::parse("source").expect("source"),
        NamespaceId::parse("target").expect("target"),
    )
}

/// Checks that a fork call with the request of a fork that stopped after
/// manifest 1 writes the fork snapshot that manifest 1 records and publishes
/// manifest 2.
#[tokio::test]
async fn a_fork_that_stopped_after_manifest_one_is_finished_by_the_same_request() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (source, target) = source_and_target();
    let (_, manifest_1) =
        crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    let forked = fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .engine()
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            fixture.fold_before_fork().await.expect("fold the WAL tail"),
        )
        .await
        .expect("finish the fork");
    let basis = manifest_1.fork_basis.as_ref().expect("a fork basis");
    assert_eq!(
        fork_snapshots(&store, &source).await,
        std::slice::from_ref(&basis.source_snapshot_id)
    );
    assert_eq!(
        with_the_first_publication_id(manifest_payloads(&store, &target).await),
        [
            manifest_1.clone(),
            NamespaceManifestPayload {
                manifest_no: ManifestNo(2),
                ..manifest_1.activated()
            }
        ]
    );
    assert_eq!(
        forked,
        ForkOutcome::Created(
            crate::test_support::namespace_store(&store, &target)
                .load_metadata()
                .await
                .expect("load the fork")
        )
    );
}

/// Checks that a fork from another source and a fork at another snapshot
/// can't finish an initializing fork, and write nothing to it.
#[tokio::test]
async fn a_fork_request_that_differs_from_manifest_one_returns_namespace_exists() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (source, target) = source_and_target();
    let other = NamespaceId::parse("other").expect("other");
    let actor = loonfs_test_support::test_actor();
    let (_, manifest_1) =
        crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
    let other_fixture = crate::test_support::NamespaceFixture::new(&store, &other, &context());
    other_fixture
        .create()
        .await
        .expect("create the other source");
    let from_other = other_fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&other_fixture.engine()),
            other_fixture
                .engine()
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &actor,
            other_fixture
                .fold_before_fork()
                .await
                .expect("fold the WAL tail"),
        )
        .await;
    assert_matches!(from_other, Err(CoreError::NamespaceExists { .. }));
    let source_fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    let named = source_fixture
        .namespace()
        .create_snapshot_record(
            SnapshotOwner::User {
                name: Some("named".to_owned()),
                expires_at_ms: None,
                deleted_at_ms: None,
            },
            source_fixture
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
            &context().clock(),
        )
        .await
        .map(|(record, _)| record)
        .expect("take a named snapshot");
    let at_named = source_fixture
        .engine()
        .fork_namespace_at_snapshot(
            &crate::test_support::administrator(&source_fixture.engine()),
            source_fixture
                .engine()
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &actor,
            &named.snapshot_id,
        )
        .await;
    assert_matches!(at_named, Err(CoreError::NamespaceExists { .. }));
    assert_eq!(manifest_payloads(&store, &target).await, [manifest_1]);
    assert!(fork_snapshots(&store, &source).await.is_empty());
}

/// Checks that LoonFS treats an initializing namespace as missing for reads,
/// commits, folds, and forks from it, while a maintenance read of its current
/// manifest still loads manifest 1.
#[tokio::test]
async fn an_initializing_namespace_is_not_found_except_by_create_fork_and_delete() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (source, target) = source_and_target();
    let (_, manifest_1) =
        crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
    let namespace = crate::test_support::namespace_store(&store, &target);
    assert_matches!(
        namespace.load_metadata().await,
        Err(CoreError::NamespaceNotFound { .. })
    );
    let mut engine = NamespaceCommitEngine::new(namespace.clone(), context().writer_id);
    assert_matches!(
        publish(&mut engine, "refused").await,
        Err(CoreError::NamespaceNotFound { .. })
    );
    // A snapshot and a fork of the head fold the WAL tail first.
    assert_matches!(
        crate::test_support::NamespaceFixture::new(&store, &target, &context())
            .folded_manifest()
            .await,
        Err(CoreError::NamespaceNotFound { .. })
    );
    let fixture = crate::test_support::NamespaceFixture::new(&store, &target, &context());
    let snapshot = fixture
        .engine()
        .create_snapshot(
            &crate::test_support::administrator(&fixture.engine()),
            None,
            None,
            Held::new(
                namespace.load_current_manifest().await.expect("current"),
                crate::test_support::observed_now(),
                Default::default(),
            ),
        )
        .await;
    assert_matches!(snapshot, Err(CoreError::HeadMoved(_)));
    let fork = fixture
        .engine()
        .fork_namespace_at_snapshot(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .engine()
                .find_fork_target(&NamespaceId::parse("nested").expect("nested"))
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            &SnapshotId::generate(ManifestNo(1)),
        )
        .await;
    assert_matches!(fork, Err(CoreError::NamespaceNotFound { .. }));
    assert_eq!(
        namespace
            .load_current_manifest()
            .await
            .expect("a maintenance read of the current manifest")
            .payload(),
        &manifest_1
    );
    assert_eq!(manifest_payloads(&store, &target).await, [manifest_1]);
    assert_eq!(
        crate::test_support::deleted_snapshot_records(&store, &target)
            .await
            .len(),
        1,
        "the refused snapshot's record is deleted"
    );
}

/// Checks that a delete of an initializing namespace publishes its tombstone
/// as manifest 2, with no claim manifest, fence, or other WAL object, and
/// checks `expected_head_seq` against manifest 1 first.
#[tokio::test]
async fn a_delete_of_an_initializing_namespace_publishes_the_tombstone_without_a_writer_session() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (source, target) = source_and_target();
    let (_, manifest_1) =
        crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
    let engine =
        crate::NamespaceEngine::reader(crate::test_support::namespace_store(&store, &target));
    let stale = delete_if_initializing(
        &engine,
        loonfs_types::options::DeleteNamespaceOptions {
            expected_head_seq: Some(loonfs_types::CommitSeq(manifest_1.head_seq.0 + 1)),
        },
    )
    .await;
    assert_matches!(stale, Err(CoreError::StaleHeadPrecondition { .. }));
    store.reset();
    let deleted = delete_if_initializing(&engine, Default::default())
        .await
        .expect("delete the initializing namespace")
        .expect("the namespace is initializing");
    let operations = store.take();
    assert_eq!(
        operations.len(),
        INITIALIZING_DELETE_STORE_OPERATIONS,
        "{operations:?}"
    );
    assert_eq!(deleted.head_seq, manifest_1.head_seq);
    let manifest_2 = metadata_manifest_object(&target, &ManifestNo(2));
    assert_eq!(
        store
            .list_prefix(&loonfs_objectstore::keys::namespace_prefix(&target))
            .await
            .expect("list the target"),
        [
            metadata_manifest_object(&target, &ManifestNo(1)),
            manifest_2
        ]
    );
    let manifests = manifest_payloads(&store, &target).await;
    let deleted_at_ms = manifests[1]
        .status
        .deleted_at_ms()
        .expect("manifest 2 is a tombstone");
    assert_eq!(
        manifests,
        [
            manifest_1.clone(),
            NamespaceManifestPayload {
                manifest_no: ManifestNo(2),
                publication_id: manifests[1].publication_id.clone(),
                ..manifest_1.tombstone(deleted_at_ms)
            }
        ]
    );
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    assert_matches!(
        fixture.engine().find_fork_target(&target).await,
        Err(CoreError::NamespaceDeleted { .. })
    );
}

/// Checks that the deletion of an initializing namespace refuses a manifest
/// that isn't initializing: for an active namespace it returns `None` and
/// publishes nothing, because only the namespace's writer deletes it.
#[tokio::test]
async fn a_delete_of_an_initializing_namespace_refuses_an_active_manifest() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("active").expect("namespace id");
    let fixture = NamespaceFixture::new(&store, &namespace_id, &context());
    fixture.create().await.expect("create");
    let engine = fixture.engine();
    let namespace = &engine.namespace;
    let crate::namespace::control::NewestManifest::Manifest(active) = namespace
        .find_newest_manifest(namespace.start_clock().origin())
        .await
        .expect("the newest manifest")
    else {
        panic!("the namespace has a manifest");
    };
    let before = manifest_payloads(&store, &namespace_id).await;
    let administrator = crate::test_support::administrator_of(&store, &namespace_id);
    let refused = engine
        .delete_initializing(&administrator, active, Default::default())
        .await
        .expect("the call");
    assert_eq!(refused, None);
    assert_eq!(manifest_payloads(&store, &namespace_id).await, before);
}

/// Checks that a deletion of an initializing fork whose tombstone put loses
/// to the fork's own manifest 2 checks its expected head again on that
/// manifest: the head moved to the fork point, so the deletion returns
/// `stale_head` after its one put, and publishes nothing.
#[tokio::test]
async fn a_delete_of_an_initializing_fork_checks_its_expected_head_on_the_forks_manifest_two() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (source, target) = source_and_target();
    fork_of_a_tail_stopped_after_manifest_one(directory.path(), &source, &target).await;
    let engine =
        crate::NamespaceEngine::reader(crate::test_support::namespace_store(&store, &target));
    let namespace = &engine.namespace;
    let manifest_1 = namespace
        .find_initializing_manifest(namespace.start_clock().origin())
        .await
        .expect("find manifest 1")
        .expect("manifest 1 is initializing");
    let administrator = engine
        .verify_deletion_administrator(&manifest_1)
        .await
        .expect("the administrator");
    // A call that finishes the fork publishes its manifest 2 after the
    // deletion found manifest 1, and stops before the active manifest.
    let refusing = FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(metadata_manifest_object(&target, &ManifestNo(3))),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::PermissionDenied("refused".to_owned()),
    );
    refusing.fail_next(1);
    let stopped = fork_head(
        &NamespaceFixture::new(&refusing, &source, &context()),
        &target,
    )
    .await
    .expect_err("the fork stops at the active manifest");
    assert_eq!(stopped.code(), ErrorCode::StoragePermissionDenied);
    assert_eq!(refusing.remaining(), 0);
    let before = manifest_payloads(&store, &target).await;
    let expected = manifest_1.manifest().payload().head_seq;
    let fork_point = before[1].head_seq;
    assert!(fork_point > expected);
    store.reset();
    let deleted = engine
        .delete_initializing(
            &administrator,
            manifest_1,
            loonfs_types::options::DeleteNamespaceOptions {
                expected_head_seq: Some(expected),
            },
        )
        .await;
    assert_matches!(
        deleted,
        Err(CoreError::StaleHeadPrecondition { expected: e, actual })
            if e == expected && actual == fork_point
    );
    let manifest_puts = store
        .take()
        .into_iter()
        .filter(|operation| {
            matches!(operation, RecordedOperation::Put { key, .. } if key.starts_with(&metadata_manifest_prefix(&target)))
        })
        .map(|operation| operation.key().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(
        manifest_puts,
        [metadata_manifest_object(&target, &ManifestNo(2))]
    );
    assert_eq!(manifest_payloads(&store, &target).await, before);
}

/// Deletes the namespace of `engine` when its newest manifest is
/// initializing, as a runtime does: it finds the manifest, checks the
/// engine's reader against it, and publishes the tombstone.
async fn delete_if_initializing<S: ObjectStore, M>(
    engine: &crate::NamespaceEngine<S, M>,
    options: loonfs_types::options::DeleteNamespaceOptions,
) -> crate::error::Result<Option<loonfs_types::DeleteNamespaceResponse>> {
    let namespace = &engine.namespace;
    let observed = namespace.start_clock().origin();
    let Some(initializing) = namespace.find_initializing_manifest(observed).await? else {
        return Ok(None);
    };
    let administrator = engine.verify_deletion_administrator(&initializing).await?;
    engine
        .delete_initializing(&administrator, initializing, options)
        .await
}

/// Deletes `namespace_id`, which is initializing, at the time of
/// [`context`].
async fn delete<S: ObjectStore + Clone>(
    store: S,
    namespace_id: &NamespaceId,
) -> crate::error::Result<loonfs_types::DeleteNamespaceResponse> {
    let fixture = NamespaceFixture::new(store, namespace_id, &context());
    let deleted = delete_if_initializing(&fixture.engine(), Default::default()).await?;
    Ok(deleted.expect("the namespace is initializing"))
}

/// Checks that a delete of an initializing namespace whose tombstone put
/// loses its response returns the deletion's response when the put was
/// written, and `namespace_deleted` when another delete published the same
/// tombstone content at that number first.
#[tokio::test]
async fn a_delete_of_an_initializing_namespace_whose_put_loses_its_response_reads_back_whose_tombstone_it_is(
) {
    for rival in [false, true] {
        let directory = tempdir().expect("directory");
        let base = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
        let (source, target) = source_and_target();
        crate::test_support::half_done_fork(&base, &source, &target, &context()).await;
        let tombstone = metadata_manifest_object(&target, &ManifestNo(2));
        let failing = FailStore::new(
            base.clone(),
            KeyPredicate::exact(&tombstone),
            OperationSelector::PutCreateIfAbsent,
            InjectedError::Transport("lost response".to_owned()),
        );
        // Without a rival, the put is written and its response is lost. With
        // one, the put waits while the rival publishes, and then fails before
        // it reaches the store.
        let failing = if rival {
            failing
        } else {
            failing.apply_then_fail()
        };
        failing.fail_next(1);
        let store = BlockingStore::new(
            failing,
            KeyPredicate::exact(&tombstone),
            OperationSelector::PutCreateIfAbsent,
        );
        if rival {
            store.block_next();
        }
        let (deleted, ()) = tokio::join!(delete(&store, &target), async {
            if rival {
                store.wait_until_blocked().await;
                delete(&base, &target).await.expect("the rival delete");
                store.release();
            }
        });
        assert_eq!(store.inner().remaining(), 0);
        if rival {
            assert_matches!(deleted, Err(CoreError::NamespaceDeleted { .. }));
        } else {
            assert_eq!(deleted.expect("the delete").namespace_id, target);
        }
        let manifests = manifest_payloads(&base, &target).await;
        assert_eq!(manifests.len(), 2);
        assert!(manifests[1].status.is_deleted());
    }
}

/// Checks that a call that finishes a fork after the fork's temporary
/// snapshot expired returns `snapshot_not_found`, publishes no manifest, and
/// writes no fork snapshot: the source keeps the fork snapshot that a call
/// wrote before the snapshot expired, and has none otherwise.
#[tokio::test]
async fn a_finishing_fork_whose_snapshot_ended_returns_snapshot_not_found_and_leaves_the_namespace_initializing(
) {
    for fork_snapshot_written in [false, true] {
        let directory = tempdir().expect("directory");
        let store = LocalFsStore::new(directory.path()).expect("store");
        let (source, target) = source_and_target();
        let (_, manifest_1) =
            crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
        if fork_snapshot_written {
            crate::test_support::write_fork_snapshot(&store, &manifest_1).await;
        }
        let later =
            crate::test_support::writer_at("writer", context().now_ms + OPERATION_SNAPSHOT_TTL_MS);
        let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &later);
        let finished = fixture
            .engine()
            .fork_namespace(
                &crate::test_support::administrator(&fixture.engine()),
                fixture
                    .engine()
                    .find_fork_target(&target)
                    .await
                    .expect("find the fork target"),
                &loonfs_test_support::test_actor(),
                fixture.fold_before_fork().await.expect("fold the WAL tail"),
            )
            .await;
        assert_matches!(finished, Err(CoreError::SnapshotNotFound { .. }));
        assert_eq!(manifest_payloads(&store, &target).await, [manifest_1]);
        assert_eq!(
            fork_snapshots(&store, &source).await.len(),
            usize::from(fork_snapshot_written)
        );
    }
}

/// Checks that a call that finishes a fork of a deleted source returns
/// `namespace_deleted`, publishes no manifest, and writes no fork snapshot.
#[tokio::test]
async fn a_finishing_fork_whose_source_was_deleted_returns_namespace_deleted() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (source, target) = source_and_target();
    let (_, manifest_1) =
        crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    fixture
        .engine()
        .delete_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            Default::default(),
        )
        .await
        .expect("delete the source");
    let finished = fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .engine()
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            None,
        )
        .await;
    assert_matches!(finished, Err(CoreError::NamespaceDeleted { .. }));
    assert_eq!(manifest_payloads(&store, &target).await, [manifest_1]);
    assert_eq!(fork_snapshots(&store, &source).await.len(), 0);
}

/// Checks that a call that finishes a fork, and whose manifest 2 put loses to
/// another call's identical manifest 2, returns success without another
/// attempt, and that its put of a fork snapshot that another call wrote keeps
/// that call's record.
#[tokio::test]
async fn a_finisher_whose_manifest_two_put_loses_to_another_finisher_returns_success() {
    let directory = tempdir().expect("directory");
    let (source, target) = source_and_target();
    let manifest_2_key = metadata_manifest_object(&target, &ManifestNo(2));
    let store = BlockingStore::new(
        RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        ),
        KeyPredicate::exact(&manifest_2_key),
        OperationSelector::PutCreateIfAbsent,
    );
    let (_, manifest_1) =
        crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
    crate::test_support::write_fork_snapshot(&store, &manifest_1).await;
    let written = snapshot_records(&store, &source).await;
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &context());
    store.inner().reset();
    store.block_next();
    let finisher = fixture.engine();
    let fork_target = finisher
        .find_fork_target(&target)
        .await
        .expect("find the fork target");
    let other_finisher = async {
        store.wait_until_blocked().await;
        let namespace = crate::test_support::namespace_store(store.inner(), &target);
        let crate::namespace::control::NewestManifest::Manifest(current) = namespace
            .find_newest_manifest(crate::test_support::observed_now())
            .await
            .expect("find manifest 1")
        else {
            panic!("manifest 1 is the newest manifest");
        };
        namespace
            .publish_manifest_from(
                current.manifest().payload().activated(),
                crate::manifest::publish::AddedSegments::WrittenUnderClock,
                &context().clock(),
                Some(&current),
            )
            .await
            .expect("publish manifest 2");
        store.release();
    };
    let actor = loonfs_test_support::test_actor();
    let administrator = crate::test_support::administrator(&finisher);
    let (finished, ()) = tokio::join!(
        finisher.fork_namespace(&administrator, fork_target, &actor, None),
        other_finisher
    );
    let finished = finished.expect("the finisher returns success");
    let manifest_2_puts = store
        .inner()
        .take()
        .into_iter()
        .filter(|operation| {
            matches!(operation, RecordedOperation::Put { key, .. } if key.starts_with(&metadata_manifest_prefix(&target)))
        })
        .map(|operation| operation.key().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(manifest_2_puts, [manifest_2_key.clone(), manifest_2_key]);
    assert_eq!(
        with_the_first_publication_id(manifest_payloads(&store, &target).await),
        [
            manifest_1.clone(),
            NamespaceManifestPayload {
                manifest_no: ManifestNo(2),
                ..manifest_1.activated()
            }
        ]
    );
    assert_eq!(snapshot_records(&store, &source).await, written);
    assert_eq!(
        finished,
        ForkOutcome::Created(
            crate::test_support::namespace_store(&store, &target)
                .load_metadata()
                .await
                .expect("load the fork")
        )
    );
}

/// Returns the fixture of `namespace_id` at `writer`'s time whose operation
/// clocks read `timer`, so a test sets how much time passes during a call.
fn fixture_with_timer<S: ObjectStore + Clone>(
    store: S,
    namespace_id: &NamespaceId,
    writer: &WriterAt,
    timer: Arc<ManualClock>,
) -> NamespaceFixture<S> {
    let fixture = NamespaceFixture::new(store, namespace_id, writer);
    NamespaceFixture::writer(
        NamespaceStore {
            timer,
            ..fixture.namespace().clone()
        },
        fixture.writer_id().clone(),
    )
}

/// Forks the head of `fixture`'s namespace into `target`, reading the head
/// with a discovery.
async fn fork_head<S: ObjectStore + Clone>(
    fixture: &NamespaceFixture<S>,
    target: &NamespaceId,
) -> crate::Result<ForkOutcome> {
    let engine = fixture.engine();
    engine
        .fork_namespace(
            &crate::test_support::administrator(&engine),
            engine.find_fork_target(target).await?,
            &loonfs_test_support::test_actor(),
            None,
        )
        .await
}

/// Returns the fixture of `namespace_id` at `writer`'s time with a head
/// cache that keeps the heads that calls install, so a test can see which
/// heads a call installed.
fn fixture_with_head_cache<S: ObjectStore + Clone>(
    store: S,
    namespace_id: &NamespaceId,
    writer: &WriterAt,
) -> NamespaceFixture<S> {
    let fixture = NamespaceFixture::new(store, namespace_id, writer);
    NamespaceFixture::writer(
        NamespaceStore {
            head_and_wal_tail_cache: Arc::new(crate::cache::HeadAndWalTailCache::unshared(1 << 20)),
            ..fixture.namespace().clone()
        },
        fixture.writer_id().clone(),
    )
}

/// Forks `fixture`'s namespace at the user snapshot `snapshot_id` into
/// `target`.
async fn fork_snapshot<S: ObjectStore + Clone>(
    fixture: &NamespaceFixture<S>,
    target: &NamespaceId,
    snapshot_id: &SnapshotId,
) -> crate::Result<loonfs_types::NamespaceMetadata> {
    let engine = fixture.engine();
    engine
        .fork_namespace_at_snapshot(
            &crate::test_support::administrator(&engine),
            engine.find_fork_target(target).await?,
            &loonfs_test_support::test_actor(),
            snapshot_id,
        )
        .await
}

/// Checks that a fork whose manifest 2 put loses to another call that
/// finished the same fork returns the fork's state without installing a
/// cached head of the fork, and that the other call, which published the
/// active manifest, installs one.
#[tokio::test]
async fn a_fork_that_another_call_made_active_installs_no_cached_head() {
    let directory = tempdir().expect("directory");
    let (source, target) = source_and_target();
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(metadata_manifest_object(&target, &ManifestNo(2))),
        OperationSelector::PutCreateIfAbsent,
    );
    let fixture = fixture_with_head_cache(&store, &source, &context());
    fixture.create().await.expect("create the source");
    fixture
        .put_file("/tail.txt", b"tail", DestinationBehavior::NoReplace, None)
        .await
        .expect("a commit in the source's tail");
    let other = fixture_with_head_cache(store.inner(), &source, &context());
    store.block_next();
    let (forked, other_forked) = tokio::join!(fork_head(&fixture, &target), async {
        // The fork published manifest 1 and waits on its manifest 2.
        store.wait_until_blocked().await;
        let forked = fork_head(&other, &target).await;
        store.release();
        forked
    });
    assert_eq!(
        forked.expect("the fork finds the target active"),
        other_forked.expect("the other call finishes the fork")
    );
    assert!(fixture
        .namespace()
        .head_and_wal_tail_cache
        .get_head(&target)
        .is_none());
    assert!(other
        .namespace()
        .head_and_wal_tail_cache
        .get_head(&target)
        .is_some());
}

/// Checks that a fork whose checks after the fork snapshot fail, and which
/// then finds that another call made the fork active, returns the fork's
/// state without installing a cached head of the fork.
#[tokio::test]
async fn a_fork_that_finds_its_target_active_after_a_failed_check_installs_no_cached_head() {
    let directory = tempdir().expect("directory");
    let (source, target) = source_and_target();
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::snapshot_prefix(&source)),
        OperationSelector::PutCreateIfAbsent,
    );
    let fixture = fixture_with_head_cache(&store, &source, &context());
    fixture.create().await.expect("create the source");
    let named = fixture
        .namespace()
        .create_snapshot_record(
            SnapshotOwner::User {
                name: Some("named".to_owned()),
                expires_at_ms: None,
                deleted_at_ms: None,
            },
            fixture.folded_manifest().await.expect("fold the WAL tail"),
            &context().clock(),
        )
        .await
        .map(|(record, _)| record)
        .expect("take a named snapshot");
    let other = fixture_with_head_cache(store.inner(), &source, &context());
    store.block_next();
    let (forked, other_forked) = tokio::join!(
        fork_snapshot(&fixture, &target, &named.snapshot_id),
        async {
            // The fork waits on its fork snapshot. The other call finishes the
            // fork, and deleting the named snapshot then makes the first
            // fork's check after its fork snapshot fail.
            store.wait_until_blocked().await;
            let forked = fork_snapshot(&other, &target, &named.snapshot_id).await;
            other
                .engine()
                .delete_snapshot(
                    &crate::test_support::administrator(&other.engine()),
                    &named.snapshot_id,
                )
                .await
                .expect("delete the named snapshot");
            store.release();
            forked
        }
    );
    assert_eq!(
        forked.expect("the fork finds the target active"),
        other_forked.expect("the other call finishes the fork")
    );
    assert!(fixture
        .namespace()
        .head_and_wal_tail_cache
        .get_head(&target)
        .is_none());
    assert!(other
        .namespace()
        .head_and_wal_tail_cache
        .get_head(&target)
        .is_some());
}

/// Checks that the fork of `source` into `target` stopped after its
/// `manifest_count` initializing manifests: the target has no other
/// manifest, no fork point snapshot, and no member entry, and the source has
/// no fork snapshot.
async fn assert_fork_stopped_after_manifests<S: ObjectStore>(
    store: &S,
    source: &NamespaceId,
    target: &NamespaceId,
    manifest_count: usize,
) {
    let manifests = manifest_payloads(store, target).await;
    assert_eq!(manifests.len(), manifest_count, "{manifests:?}");
    assert!(manifests
        .iter()
        .all(|manifest| manifest.status == NamespaceStatus::Initializing {}));
    assert!(snapshot_records(store, target).await.is_empty());
    assert!(!member_entry_keys(store)
        .await
        .contains(&pool_member(&manifests[0].pool_id, target)));
    assert!(fork_snapshots(store, source).await.is_empty());
}

/// Checks that a fork of a head whose WAL tail has a commit older than
/// `MAX_TAIL_COMMIT_AGE_MS` returns `SourceTailTooOld` and writes nothing:
/// no object under the target's prefix, no member entry, and no snapshot
/// record on the source.
#[tokio::test]
async fn a_fork_of_a_head_whose_tail_has_an_old_commit_writes_nothing() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (source, target) = source_and_target();
    let fixture = NamespaceFixture::new(&store, &source, &context());
    fixture.create().await.expect("create the source");
    fixture
        .put_file("/old.txt", b"old", DestinationBehavior::NoReplace, None)
        .await
        .expect("a commit in the source's tail");
    let members = member_entry_keys(&store).await;
    let later =
        crate::test_support::writer_at("writer", context().now_ms + MAX_TAIL_COMMIT_AGE_MS + 1);
    let forked = fork_head(&NamespaceFixture::new(&store, &source, &later), &target)
        .await
        .expect("the fork");
    assert_eq!(forked, ForkOutcome::SourceTailTooOld);
    assert!(store
        .list_prefix(&loonfs_objectstore::keys::namespace_prefix(&target))
        .await
        .expect("list the target")
        .is_empty());
    assert_eq!(member_entry_keys(&store).await, members);
    assert!(snapshot_records(&store, &source).await.is_empty());
}

/// Starts a fork of the head of `source` into `target` in the store at
/// `root`, where `source`'s WAL tail has a commit, and stops it after
/// manifest 1, because the store refuses manifest 2's put. Returns the ID of
/// the fork's temporary snapshot.
async fn fork_of_a_tail_stopped_after_manifest_one(
    root: &std::path::Path,
    source: &NamespaceId,
    target: &NamespaceId,
) -> SnapshotId {
    let store = LocalFsStore::new(root).expect("store");
    let fixture = NamespaceFixture::new(&store, source, &context());
    fixture.create().await.expect("create the source");
    fixture
        .put_file("/tail.txt", b"tail", DestinationBehavior::NoReplace, None)
        .await
        .expect("a commit in the source's tail");
    let refusing = FailStore::new(
        LocalFsStore::new(root).expect("store"),
        KeyPredicate::exact(metadata_manifest_object(target, &ManifestNo(2))),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::PermissionDenied("refused".to_owned()),
    );
    refusing.fail_next(1);
    fork_head(
        &NamespaceFixture::new(&refusing, source, &context()),
        target,
    )
    .await
    .expect_err("the fork stops at manifest 2");
    let manifests = manifest_payloads(&store, target).await;
    let [manifest_1] = &manifests[..] else {
        panic!("manifest 1 alone, got {manifests:?}");
    };
    manifest_1
        .fork_basis
        .as_ref()
        .expect("a fork basis")
        .forked_from_snapshot_id
        .clone()
}

/// Checks that a call that finishes a fork that folds the source's WAL tail
/// succeeds until `OPERATION_SNAPSHOT_TTL_MS` after the temporary snapshot
/// was created, and from then on returns `snapshot_not_found` and writes
/// nothing, although a caller extended the temporary snapshot to 48 hours.
#[tokio::test]
async fn a_finishing_fork_of_a_tail_ends_when_its_temporary_snapshot_would_have_expired() {
    for elapsed_ms in [OPERATION_SNAPSHOT_TTL_MS - 1, OPERATION_SNAPSHOT_TTL_MS] {
        let directory = tempdir().expect("directory");
        let store = LocalFsStore::new(directory.path()).expect("store");
        let (source, target) = source_and_target();
        let temporary =
            fork_of_a_tail_stopped_after_manifest_one(directory.path(), &source, &target).await;
        NamespaceFixture::new(&store, &source, &context())
            .engine()
            .extend_snapshot(
                &crate::test_support::administrator_of(&store, &source),
                &crate::test_support::read_context(&store, &source).await,
                &temporary,
                context().now_ms + 48 * 60 * 60 * 1_000,
            )
            .await
            .expect("extend the temporary snapshot");
        let later = crate::test_support::writer_at("writer", context().now_ms + elapsed_ms);
        let finished = fork_head(
            &fixture_with_timer(&store, &source, &later, Arc::new(ManualClock::new(0))),
            &target,
        )
        .await;
        if elapsed_ms < OPERATION_SNAPSHOT_TTL_MS {
            assert_matches!(finished, Ok(ForkOutcome::Created(_)));
        } else {
            assert_matches!(
                finished,
                Err(CoreError::SnapshotNotFound { snapshot_id }) if snapshot_id == temporary
            );
            assert_fork_stopped_after_manifests(&store, &source, &target, 1).await;
        }
    }
}

/// Checks that a fork of a head whose WAL tail has no commits has no
/// deadline: a call later than `OPERATION_SNAPSHOT_TTL_MS` after the
/// temporary snapshot was created, which a caller extended so that it's
/// still live, finishes the fork that stopped after manifest 1.
#[tokio::test]
async fn a_finishing_fork_that_folds_no_tail_has_no_deadline() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (source, target) = source_and_target();
    let (temporary, manifest_1) =
        crate::test_support::half_done_fork(&store, &source, &target, &context()).await;
    NamespaceFixture::new(&store, &source, &context())
        .engine()
        .extend_snapshot(
            &crate::test_support::administrator_of(&store, &source),
            &crate::test_support::read_context(&store, &source).await,
            &temporary.snapshot_id,
            context().now_ms + 48 * 60 * 60 * 1_000,
        )
        .await
        .expect("extend the temporary snapshot");
    let later =
        crate::test_support::writer_at("writer", context().now_ms + OPERATION_SNAPSHOT_TTL_MS + 1);
    let finished = fork_head(
        &fixture_with_timer(&store, &source, &later, Arc::new(ManualClock::new(0))),
        &target,
    )
    .await;
    assert_matches!(finished, Ok(ForkOutcome::Created(_)));
    assert_eq!(
        with_the_first_publication_id(manifest_payloads(&store, &target).await),
        [
            manifest_1.clone(),
            NamespaceManifestPayload {
                manifest_no: ManifestNo(2),
                ..manifest_1.activated()
            }
        ]
    );
}

/// Checks that a first fork call whose clock reaches
/// `OPERATION_SNAPSHOT_TTL_MS` after its temporary snapshot's creation while
/// it publishes manifest 2 returns `snapshot_not_found` and writes nothing
/// more.
#[tokio::test]
async fn a_fork_of_the_head_that_runs_out_of_time_after_manifest_two_writes_nothing_more() {
    let directory = tempdir().expect("directory");
    let (source, target) = source_and_target();
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(metadata_manifest_object(&target, &ManifestNo(2))),
        OperationSelector::PutCreateIfAbsent,
    );
    let fixture = NamespaceFixture::new(&store, &source, &context());
    fixture.create().await.expect("create the source");
    fixture
        .put_file("/tail.txt", b"tail", DestinationBehavior::NoReplace, None)
        .await
        .expect("a commit in the source's tail");
    let timer = Arc::new(ManualClock::new(0));
    let forking = fixture_with_timer(&store, &source, &context(), Arc::clone(&timer));
    store.block_next();
    let (forked, ()) = tokio::join!(fork_head(&forking, &target), async {
        store.wait_until_blocked().await;
        timer.advance_ms(OPERATION_SNAPSHOT_TTL_MS);
        store.release();
    });
    assert_matches!(forked, Err(CoreError::SnapshotNotFound { .. }));
    assert_fork_stopped_after_manifests(&store, &source, &target, 2).await;
}

/// Checks that a fork call whose timer passes `METADATA_PUBLICATION_BUDGET_MS`
/// after manifest 1 returns `metadata_publication_budget_exceeded` before the
/// fork point snapshot's write, and writes neither fork snapshot, no member
/// entry, and no active manifest.
#[tokio::test]
async fn a_fork_past_its_budget_writes_no_fork_point_snapshot() {
    let directory = tempdir().expect("directory");
    let (source, target) = source_and_target();
    let store = BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(metadata_manifest_object(&target, &ManifestNo(1))),
        OperationSelector::PutCreateIfAbsent,
    );
    let fixture = NamespaceFixture::new(&store, &source, &context());
    fixture.create().await.expect("create the source");
    let named = fixture
        .namespace()
        .create_snapshot_record(
            SnapshotOwner::User {
                name: Some("named".to_owned()),
                expires_at_ms: None,
                deleted_at_ms: None,
            },
            fixture.folded_manifest().await.expect("fold the WAL tail"),
            &context().clock(),
        )
        .await
        .map(|(record, _)| record)
        .expect("take a named snapshot");
    let timer = Arc::new(ManualClock::new(0));
    let engine = fixture_with_timer(&store, &source, &context(), Arc::clone(&timer)).engine();
    let fork_target = engine
        .find_fork_target(&target)
        .await
        .expect("find the fork target");
    store.block_next();
    let actor = loonfs_test_support::test_actor();
    let administrator = crate::test_support::administrator(&engine);
    let (forked, ()) = tokio::join!(
        engine.fork_namespace_at_snapshot(&administrator, fork_target, &actor, &named.snapshot_id),
        async {
            store.wait_until_blocked().await;
            timer.advance_ms(METADATA_PUBLICATION_BUDGET_MS + 1);
            store.release();
        }
    );
    assert_matches!(
        forked,
        Err(CoreError::MetadataPublicationBudgetExceeded { .. })
    );
    assert_fork_stopped_after_manifests(&store, &source, &target, 1).await;
}

/// Checks that a call whose publication budget passed before it wrote a
/// namespace's member entry returns the budget error and writes nothing, so a
/// stalled call that finishes a fork can't write an entry again after the
/// fork's retirement deleted it.
#[tokio::test]
async fn a_member_entry_past_its_publication_budget_writes_nothing() {
    let directory = tempdir().expect("directory");
    let inner = LocalFsStore::new(directory.path()).expect("store");
    let (source, target) = source_and_target();
    NamespaceFixture::new(&inner, &source, &context())
        .create()
        .await
        .expect("create the source");
    let pool_id = crate::test_support::load_pool_id(&inner, &source).await;
    let entry = loonfs_objectstore::keys::pool_member(&pool_id, &target);
    let store = RecordingStore::new(inner, KeyPredicate::exact(&entry));
    let timer = Arc::new(ManualClock::new(0));
    let clock = crate::time::OperationClock::start(context().now_ms, timer.clone());
    timer.advance_ms(crate::limits::METADATA_PUBLICATION_BUDGET_MS + 1);
    let error = crate::test_support::namespace_store(&store, &target)
        .write_member_entry(&pool_id, &clock)
        .await
        .expect_err("a call past its budget is refused");
    assert_matches!(error, CoreError::MetadataPublicationBudgetExceeded { .. });
    assert_eq!(store.take(), [], "no request for the member entry");
}
