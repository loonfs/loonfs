//! The store's namespace listing.

use crate::common::*;
use bytes::Bytes;
use loonfs::{
    CommitSeq, EffectiveLimit, ErrorCode, ExecutionBudget, InodeId, ListNamespacesOptions,
    ListNamespacesResponse, NamespaceId, NamespaceMetadata, NamespacesPager, SharedObjectStore,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::{ObjectStore as _, ObjectStoreExtension as _, PutMode};
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{FailStore, InjectedError, KeyPredicate, OperationSelector};
use loonfs_types::{NamespacesPageCursor, TrashPageCursor};
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

/// Returns every page of `pager`.
async fn pages(mut pager: NamespacesPager) -> Vec<ListNamespacesResponse> {
    let mut pages = Vec::new();
    while let Some(page) = pager.next().await {
        pages.push(page.expect("namespace page"));
    }
    pages
}

/// Returns the IDs of a page's namespaces.
fn ids(page: &ListNamespacesResponse) -> Vec<&str> {
    page.namespaces
        .iter()
        .map(|namespace| namespace.namespace_id.as_str())
        .collect()
}

async fn create(fs: &TestRuntime, names: &[&str]) -> Vec<NamespaceId> {
    let mut created = Vec::new();
    for name in names {
        let id = namespace_id(name);
        fs.create_namespace(&id).await.expect("create namespace");
        created.push(id);
    }
    created
}

/// Puts the file `/kept` in the namespace and folds the namespace's WAL tail.
async fn put_folded_file(fs: &TestRuntime, namespace_id: &NamespaceId) {
    let namespace = fs
        .writer
        .open_namespace(namespace_id)
        .await
        .expect("open namespace");
    namespace.put_file("/kept", b"kept").await.expect("put");
    namespace.fold_wal().await.expect("fold");
}

fn page_limit(limit: u32) -> EffectiveLimit {
    EffectiveLimit::new(NonZeroU32::new(limit).expect("nonzero limit"))
}

/// Checks the listing's order, which is the order of the keys
/// `namespaces/{id}/`: `a-b` comes before `a`, because `-` sorts before the
/// `/` that ends `a`'s key, and `a_b` and `alpha` come after `a`.
#[tokio::test]
async fn namespaces_are_listed_in_key_order_with_their_metadata() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = open_runtime_async(store(temp_dir.path()), "namespace-list-order").await;
    create(&fs, &["alpha", "a", "a_b", "a-b"]).await;

    let pages = pages(fs.writer.list_namespaces().page_limit(page_limit(2))).await;

    let listed: Vec<_> = pages
        .iter()
        .flat_map(|page| page.namespaces.clone())
        .collect();
    assert_eq!(
        listed
            .iter()
            .map(|namespace| namespace.namespace_id.as_str())
            .collect::<Vec<_>>(),
        ["a-b", "a", "a_b", "alpha"]
    );
    for namespace in &listed {
        let metadata = fs
            .writer
            .namespace(&namespace.namespace_id)
            .strong()
            .metadata()
            .await
            .expect("namespace metadata");
        assert_eq!(namespace, &metadata);
    }
}

/// A runtime whose store has the namespaces `alpha`, `bravo` and `charlie`,
/// with `bravo` deleted after a folded write of one file.
struct DeletedBravo {
    fs: TestRuntime,
    store: SharedObjectStore,
    bravo: NamespaceId,
    /// The metadata that `bravo` had before its deletion, after the fold.
    metadata: NamespaceMetadata,
}

impl DeletedBravo {
    async fn new(directory: &Path, writer_id: &str) -> Self {
        let store = store(directory);
        let fs = open_runtime_async(store.clone(), writer_id).await;
        let [_, bravo, _] =
            <[NamespaceId; 3]>::try_from(create(&fs, &["alpha", "bravo", "charlie"]).await)
                .expect("three namespaces");
        put_folded_file(&fs, &bravo).await;
        let metadata = fs
            .writer
            .namespace(&bravo)
            .strong()
            .metadata()
            .await
            .expect("namespace metadata");
        fs.writer
            .open_namespace(&bravo)
            .await
            .expect("open namespace")
            .delete()
            .await
            .expect("delete namespace");
        Self {
            fs,
            store,
            bravo,
            metadata,
        }
    }

    /// Retires `bravo` and deletes its tombstone, and checks that no manifest
    /// of `bravo` is left.
    async fn retire(&self) {
        let maintenance =
            loonfs::test_support::maintenance_past_the_grace_window(self.store.clone()).await;
        // The first collection retires the namespace, and a later one deletes
        // the tombstone.
        for _ in 0..4 {
            maintenance.gc(&self.bravo).await.expect("collect");
        }
        let manifests = loonfs_objectstore::keys::metadata_manifest_prefix(&self.bravo);
        let left = self
            .store
            .list_prefix(&manifests)
            .await
            .expect("list manifests");
        assert!(
            left.is_empty(),
            "the collections delete the tombstone: {left:?}"
        );
    }
}

/// Checks that a deleted namespace is left out of its page but still ends
/// the page it was listed on, so the page after it resumes past it, before
/// and after its retirement.
#[tokio::test]
async fn a_deleted_namespace_is_left_out_by_default_before_and_after_its_retirement() {
    let temp_dir = tempdir().expect("tempdir");
    let deleted = DeletedBravo::new(temp_dir.path(), "namespace-list-deleted").await;
    for retired in [false, true] {
        if retired {
            deleted.retire().await;
        }
        let paged = pages(
            deleted
                .fs
                .reader
                .list_namespaces()
                .page_limit(page_limit(1)),
        )
        .await;
        assert_eq!(
            paged
                .iter()
                .map(|page| (ids(page), page.next_cursor.is_some()))
                .collect::<Vec<_>>(),
            [
                (vec!["alpha"], true),
                (vec![], true),
                (vec!["charlie"], false),
            ],
            "retired: {retired}"
        );

        let page = deleted
            .fs
            .reader
            .list_namespaces()
            .page()
            .await
            .expect("one page");
        assert_eq!(ids(&page), ["alpha", "charlie"], "retired: {retired}");
        assert_eq!(page.next_cursor, None, "retired: {retired}");
    }
}

/// Checks that with `include_deleted`, a deleted namespace is listed with the
/// metadata it had before its deletion and the time of the deletion, and that
/// the item, its activity and inode count included, is the same before and
/// after the namespace's retirement.
#[tokio::test]
async fn a_deleted_namespace_is_listed_with_include_deleted_before_and_after_its_retirement() {
    let temp_dir = tempdir().expect("tempdir");
    let deleted = DeletedBravo::new(temp_dir.path(), "namespace-list-include-deleted").await;
    let options = ListNamespacesOptions {
        include_deleted: true,
    };
    let mut listed = Vec::new();
    for retired in [false, true] {
        if retired {
            deleted.retire().await;
        }
        let paged = pages(
            deleted
                .fs
                .reader
                .list_namespaces_with_options(&options)
                .page_limit(page_limit(1)),
        )
        .await;
        assert_eq!(
            paged.iter().map(ids).collect::<Vec<_>>(),
            [vec!["alpha"], vec!["bravo"], vec!["charlie"]],
            "retired: {retired}"
        );
        let [item] =
            <[NamespaceMetadata; 1]>::try_from(paged[1].namespaces.clone()).expect("one namespace");
        listed.push(item);
    }

    // The root and the file each have an inode row.
    assert_eq!(deleted.metadata.inode_count, 2);
    assert_eq!(deleted.metadata.activity.file_revisions, 1);
    assert_eq!(deleted.metadata.activity.content_bytes, 4);
    let deleted_at_ms = listed[0].deleted_at_ms.expect("a deletion time");
    assert_eq!(
        listed[0],
        NamespaceMetadata {
            deleted_at_ms: Some(deleted_at_ms),
            ..deleted.metadata.clone()
        }
    );
    assert_eq!(
        listed[1], listed[0],
        "the item is the same after retirement"
    );
}

/// Checks that a fork's item has no activity and the inode count of its
/// source, whose tail is folded before the fork.
#[tokio::test]
async fn a_forks_item_has_no_activity_and_the_inode_count_of_its_source() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = open_runtime_async(store(temp_dir.path()), "namespace-list-fork").await;
    let [source] =
        <[NamespaceId; 1]>::try_from(create(&fs, &["source"]).await).expect("one namespace");
    put_folded_file(&fs, &source).await;
    let fork = namespace_id("source-fork");
    let forked = fs
        .writer
        .fork_namespace(&source, &fork)
        .await
        .expect("fork namespace");

    let page = fs.writer.list_namespaces().page().await.expect("one page");

    // `source-fork` comes first, because `-` sorts before the `/` that ends
    // `source`'s key.
    let [fork_item, source_item] =
        <[NamespaceMetadata; 2]>::try_from(page.namespaces).expect("two namespaces");
    assert_eq!(
        (
            fork_item.namespace_id.as_str(),
            source_item.namespace_id.as_str()
        ),
        ("source-fork", "source")
    );
    assert_eq!(fork_item, forked);
    assert_eq!(source_item.activity.file_revisions, 1);
    assert_eq!(fork_item.activity, Default::default());
    assert_eq!(source_item.inode_count, 2);
    assert_eq!(fork_item.inode_count, source_item.inode_count);
}

/// Checks that a namespace whose creation stopped after its first manifest,
/// which reads as `namespace_not_found`, is left out of the listing.
#[tokio::test]
async fn an_initializing_namespace_is_left_out() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(FailStore::new(
        LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
        KeyPredicate::new(|key| key.starts_with("pools/") && key.contains("/members/")),
        OperationSelector::Put,
        InjectedError::Transport("member entry".into()),
    ));
    let object_store: SharedObjectStore = store.clone();
    let fs = open_runtime_async(object_store, "namespace-list-initializing").await;
    let half = namespace_id("half");
    store.fail_all();
    fs.create_namespace(&half)
        .await
        .expect_err("the member entry write fails");
    store.clear();
    expect_code(
        fs.writer.namespace(&half).strong().metadata().await,
        ErrorCode::NamespaceNotFound,
    );
    create(&fs, &["zulu"]).await;

    let page = fs.writer.list_namespaces().page().await.expect("one page");

    assert_eq!(ids(&page), ["zulu"]);
    assert_eq!(page.next_cursor, None);
}

/// Checks that a store page with no namespace in it, here a page of one
/// child of `namespaces/` that is not a namespace, returns no namespaces and
/// a cursor, and that the next page resumes after it, with one store listing
/// per page.
#[tokio::test]
async fn a_store_page_without_a_namespace_returns_a_cursor_and_no_namespaces() {
    let temp_dir = tempdir().expect("tempdir");
    let store = store(temp_dir.path());
    let fs = open_runtime_async(store.clone(), "namespace-list-foreign").await;
    // An uppercase name is not a namespace ID, and sorts before every ID.
    store
        .put(
            "namespaces/Foreign/object",
            Bytes::from_static(b"not a namespace"),
            PutMode::CreateIfAbsent,
        )
        .await
        .expect("put a foreign object");
    create(&fs, &["alpha"]).await;

    let paged = pages(fs.reader.list_namespaces().page_limit(page_limit(1))).await;

    assert_eq!(
        paged
            .iter()
            .map(|page| (ids(page), page.next_cursor.is_some()))
            .collect::<Vec<_>>(),
        [(vec![], true), (vec!["alpha"], false)]
    );
}

#[tokio::test]
async fn a_cursor_outside_the_namespace_listing_is_rejected() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = open_runtime_async(store(temp_dir.path()), "namespace-list-key").await;
    let cursor = loonfs_types::encode_cursor(&NamespacesPageCursor {
        last_key: "pools/pool_01/".to_owned(),
    })
    .expect("encode cursor");

    expect_code(
        fs.reader
            .list_namespaces()
            .cursor(Some(cursor))
            .page()
            .await,
        ErrorCode::InvalidRequest,
    );
}

#[tokio::test]
async fn a_cursor_from_another_listing_is_rejected() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = open_runtime_async(store(temp_dir.path()), "namespace-list-cursor").await;
    let trash_cursor = loonfs_types::encode_cursor(&TrashPageCursor {
        head_seq: CommitSeq(1),
        last_deletion_seq: CommitSeq(1),
        last_root_inode_id: InodeId(2),
    })
    .expect("encode cursor");

    expect_code(
        fs.reader
            .list_namespaces()
            .cursor(Some(trash_cursor))
            .page()
            .await,
        ErrorCode::InvalidRequest,
    );
}

/// Checks that a page finishes on a runtime with one read permit: the store
/// listing takes the permit and releases it before the metadata reads take
/// theirs, one at a time.
#[tokio::test]
async fn a_listing_finishes_with_one_read_permit() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = open_runtime_with_async(store(temp_dir.path()), "namespace-list-permit", |builder| {
        builder.execution_budget(
            ExecutionBudget::builder()
                .max_concurrent_reads(NonZeroUsize::MIN)
                .build(),
        )
    })
    .await;
    create(&fs, &["alpha", "bravo"]).await;

    let page = loonfs_test_support::clock::bounded(
        Duration::from_secs(30),
        fs.writer.list_namespaces().page(),
    )
    .await
    .expect("a page before the timeout")
    .expect("one page");

    assert_eq!(ids(&page), ["alpha", "bravo"]);
    assert_eq!(page.next_cursor, None);
}

#[tokio::test]
async fn a_listing_without_a_page_limit_returns_a_small_store_in_one_page() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = open_runtime_async(store(temp_dir.path()), "namespace-list-default").await;
    create(&fs, &["alpha", "bravo", "charlie"]).await;

    let page = fs.writer.list_namespaces().page().await.expect("one page");

    assert_eq!(ids(&page), ["alpha", "bravo", "charlie"]);
    assert_eq!(page.next_cursor, None);
}
