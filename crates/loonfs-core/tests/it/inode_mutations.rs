use crate::common::*;
use loonfs_core::publish::{CommitIntent, FilesystemOperation};
use loonfs_core::test_support::{namespace_store, NamespaceFixture};
use loonfs_core::{CoreError, ErrorCode};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::commit_id;
use loonfs_types::{
    AbsolutePath, AccessGrants, AttributeKey, AttributeValue, AttributesRevisionNo, BindingVersion,
    CommitId, CommitPrecondition, ContentRef, DeleteDirectoryBehavior, DestinationBehavior,
    DestinationPrecondition, DisplayName, InodeId, NamespaceId, RevisionNo, ROOT_INODE_ID,
};
use std::collections::BTreeMap;
use tempfile::tempdir;

fn display_name(value: &str) -> DisplayName {
    DisplayName::parse(value).expect("valid display name")
}

fn attributes(entries: &[(&str, &str)]) -> BTreeMap<AttributeKey, AttributeValue> {
    entries
        .iter()
        .map(|(key, value)| {
            (
                AttributeKey::parse(*key).expect("attribute key"),
                AttributeValue::parse(*value).expect("attribute value"),
            )
        })
        .collect()
}

fn copy_by_inode(
    inode_id: InodeId,
    destination_parent_inode_id: InodeId,
    name: &str,
    precondition: DestinationPrecondition,
) -> FilesystemOperation {
    FilesystemOperation::CopyByInode {
        inode_id,
        destination_parent_inode_id,
        destination_display_name: display_name(name),
        precondition,
    }
}

/// A restore of the deletion at `deletion_seq` that binds `inode_id` as
/// `name` under the root.
fn restore_deleted_under_root(
    inode_id: InodeId,
    deletion_seq: loonfs_types::CommitSeq,
    name: &str,
) -> FilesystemOperation {
    FilesystemOperation::RestoreDeleted {
        inode_id,
        deletion_seq,
        destination: loonfs_types::options::RestoreDeletedDestination::Name {
            parent_inode_id: ROOT_INODE_ID,
            display_name: display_name(name),
        },
    }
}

async fn guarded_mkdir(
    store: &LocalFsStore,
    namespace_id: &NamespaceId,
    context: &loonfs_core::test_support::WriterAt,
    path: &str,
    precondition: CommitPrecondition,
) -> Result<loonfs_types::Commit, CoreError> {
    submit_commit(
        store,
        namespace_id,
        CommitIntent::single(
            CommitId::generate(),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::CreateDirectory {
                path: AbsolutePath::parse(path).expect("path"),
                parents: false,
            },
        )
        .preconditions(vec![precondition]),
        context,
    )
    .await
}

async fn read_entry<S: loonfs_objectstore::ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    absolute_path: &str,
) -> (InodeId, BindingVersion) {
    let entry = resolve_path(store, namespace_id, absolute_path)
        .await
        .expect("resolve path");
    (
        entry.inode_id,
        entry
            .binding_version
            .expect("named entry has a binding version"),
    )
}

async fn namespace_with_docs() -> (
    tempfile::TempDir,
    LocalFsStore,
    NamespaceId,
    loonfs_core::test_support::WriterAt,
) {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let context = default_writer();
    NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap");
    create_directory_path(
        &store,
        &namespace_id,
        "/docs",
        &context,
        Some(&commit_id("mkdir-docs")),
    )
    .await
    .expect("create /docs");
    (temp_dir, store, namespace_id, context)
}

async fn rebind_report<S: loonfs_objectstore::ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    context: &loonfs_core::test_support::WriterAt,
) -> (InodeId, BindingVersion, BindingVersion) {
    NamespaceFixture::new(store, namespace_id, context)
        .write_file_bytes("/docs/report.txt", b"body", Some(&commit_id("put-report")))
        .await
        .expect("put file");
    let (inode_id, stale_version) = read_entry(store, namespace_id, "/docs/report.txt").await;
    submit_operation(
        store,
        namespace_id,
        commit_id("rename-report"),
        FilesystemOperation::MovePath {
            source_path: AbsolutePath::parse("/docs/report.txt").expect("path"),
            destination_path: AbsolutePath::parse("/docs/renamed.txt").expect("path"),
            precondition: loonfs_types::DestinationPrecondition {
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        },
        context,
    )
    .await
    .expect("rename file");
    let (_, current_version) = read_entry(store, namespace_id, "/docs/renamed.txt").await;
    (inode_id, stale_version, current_version)
}

#[tokio::test]
async fn creates_entries_under_a_parent_inode() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (docs_inode_id, _) = read_entry(&store, &namespace_id, "/docs").await;
    let content_ref = namespace_store(&store, &namespace_id)
        .store_bytes_as_content(b"january")
        .await
        .expect("stage content")
        .into_content_ref();

    submit_commit(
        &store,
        &namespace_id,
        CommitIntent {
            preconditions: Vec::new(),
            commit_id: commit_id("create-by-inode"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            operations: vec![
                FilesystemOperation::CreateDirectoryByInode {
                    parent_inode_id: docs_inode_id,
                    display_name: display_name("archive"),
                },
                FilesystemOperation::CreateFileByInode {
                    parent_inode_id: docs_inode_id,
                    display_name: display_name("january.txt"),
                    content: loonfs_types::FileContent::Ref(content_ref),
                },
            ],
        },
        &context,
    )
    .await
    .expect("create entries by inode");

    assert_eq!(
        resolve_path(&store, &namespace_id, "/docs/archive")
            .await
            .expect("resolve created directory")
            .parent_inode_id,
        Some(docs_inode_id)
    );
    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/docs/january.txt")
            .await
            .expect("read created file")
            .bytes,
        b"january"
    );
}

#[tokio::test]
async fn creating_by_inode_rejects_a_bound_name() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (docs_inode_id, _) = read_entry(&store, &namespace_id, "/docs").await;
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/taken.txt", b"first", Some(&commit_id("put-taken")))
        .await
        .expect("put existing file");
    let content_ref = namespace_store(&store, &namespace_id)
        .store_bytes_as_content(b"second")
        .await
        .expect("stage content")
        .into_content_ref();

    let error = submit_operation(
        &store,
        &namespace_id,
        commit_id("put-over-taken"),
        FilesystemOperation::CreateFileByInode {
            parent_inode_id: docs_inode_id,
            display_name: display_name("taken.txt"),
            content: loonfs_types::FileContent::Ref(content_ref),
        },
        &context,
    )
    .await
    .expect_err("bound name must conflict");

    assert_eq!(error.code(), ErrorCode::PathConflict);
}

#[tokio::test]
async fn revision_write_requires_the_current_revision_and_survives_a_move() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/report.txt", b"first", Some(&commit_id("put-first")))
        .await
        .expect("put first revision");
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes(
            "/docs/report.txt",
            b"second",
            Some(&commit_id("put-second")),
        )
        .await
        .expect("put second revision");
    let (report_inode_id, _) = read_entry(&store, &namespace_id, "/docs/report.txt").await;

    let stale = submit_operation(
        &store,
        &namespace_id,
        commit_id("write-stale"),
        put_revision_by_inode(
            &store,
            &namespace_id,
            report_inode_id,
            b"third",
            RevisionNo(1),
        )
        .await,
        &context,
    )
    .await
    .expect_err("stale revision must fail");
    assert_eq!(stale.code(), ErrorCode::StaleRevision);

    submit_operation(
        &store,
        &namespace_id,
        commit_id("move-report"),
        FilesystemOperation::MovePath {
            source_path: AbsolutePath::parse("/docs/report.txt").expect("path"),
            destination_path: AbsolutePath::parse("/report.txt").expect("path"),
            precondition: loonfs_types::DestinationPrecondition {
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        },
        &context,
    )
    .await
    .expect("move file");

    submit_operation(
        &store,
        &namespace_id,
        commit_id("write-fresh"),
        put_revision_by_inode(
            &store,
            &namespace_id,
            report_inode_id,
            b"third",
            RevisionNo(2),
        )
        .await,
        &context,
    )
    .await
    .expect("current revision must commit");

    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/report.txt")
            .await
            .expect("read moved file")
            .bytes,
        b"third"
    );
}

#[tokio::test]
async fn move_requires_the_current_binding_version() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (report_inode_id, stale_version, fresh_version) =
        rebind_report(&store, &namespace_id, &context).await;

    let error = submit_operation(
        &store,
        &namespace_id,
        commit_id("move-stale"),
        FilesystemOperation::MoveByInode {
            inode_id: report_inode_id,
            expected_binding_version: stale_version.clone(),
            destination_parent_inode_id: ROOT_INODE_ID,
            destination_display_name: display_name("moved.txt"),
            precondition: loonfs_types::DestinationPrecondition {
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        },
        &context,
    )
    .await
    .expect_err("stale binding version must fail");
    assert_eq!(error.code(), ErrorCode::BindingVersionMismatch);
    let details = error.details().expect("operation details");
    assert_eq!(details.operation_index, Some(0));
    assert_eq!(details.precondition_index, None);
    assert_eq!(details.inode_id, Some(report_inode_id));
    assert_eq!(
        details.expected_binding_version,
        Some(stale_version.clone())
    );
    assert_eq!(details.actual_binding_version, Some(fresh_version.clone()));

    let binding_precondition = |path: &str, inode_id| {
        CommitIntent::single(
            commit_id("binding-precondition"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::CreateDirectory {
                path: AbsolutePath::parse("/unwritten").expect("path"),
                parents: false,
            },
        )
        .preconditions(vec![loonfs_types::CommitPrecondition::PathBinding {
            path: AbsolutePath::parse(path).expect("path"),
            expected_inode_id: inode_id,
            expected_binding_version: Some(stale_version.clone()),
        }])
    };
    let error = submit_commit(
        &store,
        &namespace_id,
        binding_precondition("/docs/renamed.txt", report_inode_id),
        &context,
    )
    .await
    .expect_err("binding precondition must fail");
    assert_eq!(error.code(), ErrorCode::BindingVersionMismatch);
    let details = error.details().expect("precondition details");
    assert_eq!(details.precondition_index, Some(0));
    assert_eq!(details.operation_index, None);
    assert_eq!(details.inode_id, Some(report_inode_id));
    assert_eq!(
        details.expected_binding_version,
        Some(stale_version.clone())
    );
    assert_eq!(details.actual_binding_version, Some(fresh_version.clone()));
    let error = submit_commit(
        &store,
        &namespace_id,
        binding_precondition("/", ROOT_INODE_ID),
        &context,
    )
    .await
    .expect_err("the root has no binding version to expect");
    assert_eq!(error.code(), ErrorCode::InvalidRequest);

    submit_operation(
        &store,
        &namespace_id,
        commit_id("move-fresh"),
        FilesystemOperation::MoveByInode {
            inode_id: report_inode_id,
            expected_binding_version: fresh_version,
            destination_parent_inode_id: ROOT_INODE_ID,
            destination_display_name: display_name("moved.txt"),
            precondition: loonfs_types::DestinationPrecondition {
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        },
        &context,
    )
    .await
    .expect("current binding version must move file");

    let (moved_inode_id, _) = read_entry(&store, &namespace_id, "/moved.txt").await;
    assert_eq!(moved_inode_id, report_inode_id);
}

#[tokio::test]
async fn delete_requires_the_current_binding_version() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (report_inode_id, stale_version, fresh_version) =
        rebind_report(&store, &namespace_id, &context).await;

    let error = submit_operation(
        &store,
        &namespace_id,
        commit_id("delete-stale"),
        FilesystemOperation::DeleteByInode {
            inode_id: report_inode_id,
            expected_binding_version: stale_version,
            behavior: DeleteDirectoryBehavior::NonRecursive,
        },
        &context,
    )
    .await
    .expect_err("stale binding version must fail");
    assert_eq!(error.code(), ErrorCode::BindingVersionMismatch);

    submit_operation(
        &store,
        &namespace_id,
        commit_id("delete-fresh"),
        FilesystemOperation::DeleteByInode {
            inode_id: report_inode_id,
            expected_binding_version: fresh_version,
            behavior: DeleteDirectoryBehavior::NonRecursive,
        },
        &context,
    )
    .await
    .expect("current binding version must delete file");

    assert_eq!(
        resolve_path(&store, &namespace_id, "/docs/renamed.txt")
            .await
            .expect_err("file must be deleted")
            .code(),
        ErrorCode::PathNotFound
    );
}

#[tokio::test]
async fn earlier_move_makes_a_later_precondition_stale_and_rolls_back_the_commit() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/report.txt", b"body", Some(&commit_id("put-report")))
        .await
        .expect("put file");
    let (report_inode_id, binding_version) =
        read_entry(&store, &namespace_id, "/docs/report.txt").await;

    let error = submit_commit(
        &store,
        &namespace_id,
        CommitIntent {
            preconditions: Vec::new(),
            commit_id: commit_id("move-then-delete-with-old-version"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            operations: vec![
                FilesystemOperation::MoveByInode {
                    inode_id: report_inode_id,
                    expected_binding_version: binding_version.clone(),
                    destination_parent_inode_id: ROOT_INODE_ID,
                    destination_display_name: display_name("moved.txt"),
                    precondition: loonfs_types::DestinationPrecondition {
                        behavior: DestinationBehavior::NoReplace,
                        expected_inode_id: None,
                        expected_revision_no: None,
                    },
                },
                FilesystemOperation::DeleteByInode {
                    inode_id: report_inode_id,
                    expected_binding_version: binding_version,
                    behavior: DeleteDirectoryBehavior::NonRecursive,
                },
            ],
        },
        &context,
    )
    .await
    .expect_err("the move must make the old version stale");

    assert_eq!(error.code(), ErrorCode::BindingVersionMismatch);
    assert_eq!(
        read_entry(&store, &namespace_id, "/docs/report.txt")
            .await
            .0,
        report_inode_id
    );
    assert_eq!(
        resolve_path(&store, &namespace_id, "/moved.txt")
            .await
            .expect_err("the rejected commit must not publish its first operation")
            .code(),
        ErrorCode::PathNotFound
    );
}

#[tokio::test]
async fn content_write_preserves_the_precondition_for_a_later_move() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/report.txt", b"first", Some(&commit_id("put-report")))
        .await
        .expect("put file");
    let (report_inode_id, binding_version) =
        read_entry(&store, &namespace_id, "/docs/report.txt").await;

    submit_commit(
        &store,
        &namespace_id,
        CommitIntent {
            preconditions: Vec::new(),
            commit_id: commit_id("write-then-move-with-same-version"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            operations: vec![
                put_revision_by_inode(
                    &store,
                    &namespace_id,
                    report_inode_id,
                    b"second",
                    RevisionNo(1),
                )
                .await,
                FilesystemOperation::MoveByInode {
                    inode_id: report_inode_id,
                    expected_binding_version: binding_version.clone(),
                    destination_parent_inode_id: ROOT_INODE_ID,
                    destination_display_name: display_name("moved.txt"),
                    precondition: loonfs_types::DestinationPrecondition {
                        behavior: DestinationBehavior::NoReplace,
                        expected_inode_id: None,
                        expected_revision_no: None,
                    },
                },
            ],
        },
        &context,
    )
    .await
    .expect("content-only writes must preserve the binding precondition");

    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/moved.txt")
            .await
            .expect("read moved file")
            .bytes,
        b"second"
    );
    let (moved_inode_id, moved_version) = read_entry(&store, &namespace_id, "/moved.txt").await;
    assert_eq!(moved_inode_id, report_inode_id);
    assert_ne!(moved_version, binding_version);
}

#[tokio::test]
async fn foreign_and_root_binding_preconditions_are_invalid() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (docs_inode_id, local_version) = read_entry(&store, &namespace_id, "/docs").await;

    let other_namespace_id = NamespaceId::parse("other").expect("valid namespace id");
    NamespaceFixture::new(&store, &other_namespace_id, &context)
        .create()
        .await
        .expect("bootstrap other namespace");
    create_directory_path(
        &store,
        &other_namespace_id,
        "/docs",
        &context,
        Some(&commit_id("mkdir-other-docs")),
    )
    .await
    .expect("create directory in other namespace");
    let (_, foreign_version) = read_entry(&store, &other_namespace_id, "/docs").await;

    let error = submit_operation(
        &store,
        &namespace_id,
        CommitId::generate(),
        FilesystemOperation::DeleteByInode {
            inode_id: docs_inode_id,
            expected_binding_version: foreign_version,
            behavior: DeleteDirectoryBehavior::NonRecursive,
        },
        &context,
    )
    .await
    .expect_err("foreign precondition must fail");
    assert_eq!(error.code(), ErrorCode::InvalidRequest);

    let root_error = submit_operation(
        &store,
        &namespace_id,
        commit_id("delete-root"),
        FilesystemOperation::DeleteByInode {
            inode_id: ROOT_INODE_ID,
            expected_binding_version: local_version,
            behavior: DeleteDirectoryBehavior::Recursive,
        },
        &context,
    )
    .await
    .expect_err("root mutation must fail");
    assert_eq!(root_error.code(), ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn inode_operation_observes_an_earlier_delete_in_the_same_commit() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/report.txt", b"body", Some(&commit_id("put-report")))
        .await
        .expect("put file");
    let (report_inode_id, _) = read_entry(&store, &namespace_id, "/docs/report.txt").await;

    let error = submit_commit(
        &store,
        &namespace_id,
        CommitIntent {
            preconditions: Vec::new(),
            commit_id: commit_id("delete-then-write"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            operations: vec![
                FilesystemOperation::DeletePath {
                    path: AbsolutePath::parse("/docs/report.txt").expect("path"),
                    behavior: DeleteDirectoryBehavior::NonRecursive,
                    expected_inode_id: None,
                },
                put_revision_by_inode(
                    &store,
                    &namespace_id,
                    report_inode_id,
                    b"after",
                    RevisionNo(1),
                )
                .await,
            ],
        },
        &context,
    )
    .await
    .expect_err("deleted inode must not be addressable");
    assert_eq!(error.code(), ErrorCode::InodeNotFound);
    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/docs/report.txt")
            .await
            .expect("failed commit must leave file unchanged")
            .bytes,
        b"body"
    );
}

async fn put_revision_by_inode<S: loonfs_objectstore::ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    inode_id: InodeId,
    bytes: &[u8],
    expected_revision_no: RevisionNo,
) -> FilesystemOperation {
    let content_ref: ContentRef = namespace_store(store, namespace_id)
        .store_bytes_as_content(bytes)
        .await
        .expect("stage content")
        .into_content_ref();
    FilesystemOperation::PutFileRevisionByInode {
        inode_id,
        content: loonfs_types::FileContent::Ref(content_ref),
        expected_revision_no,
    }
}

#[tokio::test]
async fn copy_by_inode_follows_the_source_and_carries_its_attributes() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (docs_inode_id, _) = read_entry(&store, &namespace_id, "/docs").await;
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/report.txt", b"body", Some(&commit_id("put-report")))
        .await
        .expect("put file");
    let (report_inode_id, _) = read_entry(&store, &namespace_id, "/report.txt").await;
    submit_operation(
        &store,
        &namespace_id,
        commit_id("label-report"),
        FilesystemOperation::UpdateAttributesByInode {
            inode_id: report_inode_id,
            set: attributes(&[("owner", "ada")]),
            remove: Vec::new(),
            expected_attributes_revision_no: Some(AttributesRevisionNo(0)),
        },
        &context,
    )
    .await
    .expect("label by inode");
    let stale = submit_operation(
        &store,
        &namespace_id,
        commit_id("label-report-stale"),
        FilesystemOperation::UpdateAttributesByInode {
            inode_id: report_inode_id,
            set: attributes(&[("owner", "grace")]),
            remove: Vec::new(),
            expected_attributes_revision_no: Some(AttributesRevisionNo(0)),
        },
        &context,
    )
    .await
    .expect_err("stale attribute revision must fail");
    assert_eq!(stale.code(), ErrorCode::StaleAttributes);
    submit_operation(
        &store,
        &namespace_id,
        commit_id("move-report"),
        FilesystemOperation::MovePath {
            source_path: AbsolutePath::parse("/report.txt").expect("path"),
            destination_path: AbsolutePath::parse("/moved.txt").expect("path"),
            precondition: DestinationPrecondition::default(),
        },
        &context,
    )
    .await
    .expect("move source");

    submit_operation(
        &store,
        &namespace_id,
        commit_id("copy-by-inode"),
        copy_by_inode(
            report_inode_id,
            docs_inode_id,
            "copy.txt",
            DestinationPrecondition::default(),
        ),
        &context,
    )
    .await
    .expect("copy by inode");
    let copy = resolve_path(&store, &namespace_id, "/docs/copy.txt")
        .await
        .expect("resolve copy");
    assert_ne!(copy.inode_id, report_inode_id);
    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/docs/copy.txt")
            .await
            .expect("read copy")
            .bytes,
        b"body"
    );
    let copied_attributes = copy.attributes.expect("projected attributes");
    assert_eq!(
        copied_attributes.attributes_revision_no,
        AttributesRevisionNo(1)
    );
    assert_eq!(
        copied_attributes.attributes.as_map(),
        &attributes(&[("owner", "ada")])
    );

    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes(
            "/docs/existing.txt",
            b"old",
            Some(&commit_id("put-existing")),
        )
        .await
        .expect("put destination");
    let (existing_inode_id, _) = read_entry(&store, &namespace_id, "/docs/existing.txt").await;
    let occupied = submit_operation(
        &store,
        &namespace_id,
        commit_id("copy-onto-existing"),
        copy_by_inode(
            report_inode_id,
            docs_inode_id,
            "existing.txt",
            DestinationPrecondition::default(),
        ),
        &context,
    )
    .await
    .expect_err("an occupied name must conflict without replace");
    assert_eq!(occupied.code(), ErrorCode::PathConflict);
    submit_operation(
        &store,
        &namespace_id,
        commit_id("copy-replacing-existing"),
        copy_by_inode(
            report_inode_id,
            docs_inode_id,
            "existing.txt",
            DestinationPrecondition {
                behavior: DestinationBehavior::Replace,
                expected_inode_id: Some(existing_inode_id),
                expected_revision_no: Some(RevisionNo(1)),
            },
        ),
        &context,
    )
    .await
    .expect("replace by inode");
    let replaced = resolve_path(&store, &namespace_id, "/docs/existing.txt")
        .await
        .expect("resolve replaced");
    assert_eq!(replaced.inode_id, existing_inode_id);
    assert_eq!(replaced.revision_no(), Some(RevisionNo(2)));
    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/docs/existing.txt")
            .await
            .expect("read replaced")
            .bytes,
        b"body"
    );
}

#[tokio::test]
async fn restore_revision_by_inode_restores_a_moved_file() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    for (bytes, commit) in [(&b"first"[..], "put-first"), (&b"second"[..], "put-second")] {
        NamespaceFixture::new(&store, &namespace_id, &context)
            .write_file_bytes("/docs/report.txt", bytes, Some(&commit_id(commit)))
            .await
            .expect("put revision");
    }
    let (report_inode_id, _) = read_entry(&store, &namespace_id, "/docs/report.txt").await;
    submit_operation(
        &store,
        &namespace_id,
        commit_id("move-report"),
        FilesystemOperation::MovePath {
            source_path: AbsolutePath::parse("/docs/report.txt").expect("path"),
            destination_path: AbsolutePath::parse("/report.txt").expect("path"),
            precondition: DestinationPrecondition::default(),
        },
        &context,
    )
    .await
    .expect("move file");

    submit_operation(
        &store,
        &namespace_id,
        commit_id("restore-by-inode"),
        FilesystemOperation::RestoreRevisionByInode {
            inode_id: report_inode_id,
            source_revision_no: RevisionNo(1),
        },
        &context,
    )
    .await
    .expect("restore by inode");
    let restored = read_file_bytes(&store, &namespace_id, "/report.txt")
        .await
        .expect("read restored file");
    assert_eq!(restored.bytes, b"first");
    assert_eq!(restored.entry.revision_no(), Some(RevisionNo(3)));

    let (docs_inode_id, _) = read_entry(&store, &namespace_id, "/docs").await;
    let directory = submit_operation(
        &store,
        &namespace_id,
        commit_id("restore-directory"),
        FilesystemOperation::RestoreRevisionByInode {
            inode_id: docs_inode_id,
            source_revision_no: RevisionNo(1),
        },
        &context,
    )
    .await
    .expect_err("a directory has no revisions");
    assert_eq!(directory.code(), ErrorCode::WrongKind);
}

#[tokio::test]
async fn inode_writes_refuse_the_root_except_for_access() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (docs_inode_id, _) = read_entry(&store, &namespace_id, "/docs").await;
    for operation in [
        copy_by_inode(
            ROOT_INODE_ID,
            docs_inode_id,
            "root-copy",
            DestinationPrecondition::default(),
        ),
        FilesystemOperation::RestoreRevisionByInode {
            inode_id: ROOT_INODE_ID,
            source_revision_no: RevisionNo(1),
        },
        FilesystemOperation::UpdateAttributesByInode {
            inode_id: ROOT_INODE_ID,
            set: attributes(&[("owner", "ada")]),
            remove: Vec::new(),
            expected_attributes_revision_no: None,
        },
    ] {
        let error = submit_operation(
            &store,
            &namespace_id,
            CommitId::generate(),
            operation,
            &context,
        )
        .await
        .expect_err("the root is not a mutation target");
        assert_eq!(error.code(), ErrorCode::InvalidRequest);
    }
    submit_operation(
        &store,
        &namespace_id,
        CommitId::generate(),
        FilesystemOperation::UpdateAccessByInode {
            inode_id: ROOT_INODE_ID,
            boundary: false,
            grants: AccessGrants::default(),
            expected_access_revision_no: None,
        },
        &context,
    )
    .await
    .expect("the root's access row is a mutation target");
}

#[tokio::test]
async fn a_restore_of_a_deleted_file_binds_under_a_parent_inode() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    for (path, commit) in [
        ("/docs/report.txt", "put-report"),
        ("/taken.txt", "put-taken"),
    ] {
        NamespaceFixture::new(&store, &namespace_id, &context)
            .write_file_bytes(path, b"body", Some(&commit_id(commit)))
            .await
            .expect("put file");
    }
    let (report_inode_id, _) = read_entry(&store, &namespace_id, "/docs/report.txt").await;
    let deletion_seq = submit_operation(
        &store,
        &namespace_id,
        commit_id("delete-report"),
        FilesystemOperation::DeletePath {
            path: AbsolutePath::parse("/docs/report.txt").expect("path"),
            behavior: DeleteDirectoryBehavior::NonRecursive,
            expected_inode_id: None,
        },
        &context,
    )
    .await
    .expect("delete file")
    .committed_seq;

    let taken = submit_operation(
        &store,
        &namespace_id,
        CommitId::generate(),
        restore_deleted_under_root(report_inode_id, deletion_seq, "TAKEN.txt"),
        &context,
    )
    .await
    .expect_err("an occupied name must conflict");
    assert_eq!(taken.code(), ErrorCode::PathConflict);

    submit_operation(
        &store,
        &namespace_id,
        commit_id("restore-under-root"),
        restore_deleted_under_root(report_inode_id, deletion_seq, "restored.txt"),
        &context,
    )
    .await
    .expect("restore under a parent inode");
    let (restored_inode_id, _) = read_entry(&store, &namespace_id, "/restored.txt").await;
    assert_eq!(restored_inode_id, report_inode_id);
    assert_eq!(
        resolve_path(&store, &namespace_id, "/docs/report.txt")
            .await
            .expect_err("the recorded binding stays free")
            .code(),
        ErrorCode::PathNotFound
    );
}

/// Deletes `path` recursively and returns the deletion's sequence.
async fn delete_recursively(
    store: &LocalFsStore,
    namespace_id: &NamespaceId,
    context: &loonfs_core::test_support::WriterAt,
    path: &str,
) -> loonfs_types::CommitSeq {
    submit_operation(
        store,
        namespace_id,
        CommitId::generate(),
        FilesystemOperation::DeletePath {
            path: AbsolutePath::parse(path).expect("path"),
            behavior: DeleteDirectoryBehavior::Recursive,
            expected_inode_id: None,
        },
        context,
    )
    .await
    .expect("delete")
    .committed_seq
}

/// Restores the deletion of `inode_id` twice, in place and by name under
/// `parent_inode_id` as `name` (its saved parent and original name),
/// requires both restores to fail with the same code, details, and message,
/// and returns that error.
async fn restore_in_place_and_by_name_err(
    store: &LocalFsStore,
    namespace_id: &NamespaceId,
    context: &loonfs_core::test_support::WriterAt,
    (inode_id, deletion_seq): (InodeId, loonfs_types::CommitSeq),
    (parent_inode_id, name): (InodeId, &str),
) -> CoreError {
    let restore = |destination| async move {
        let operation = FilesystemOperation::RestoreDeleted {
            inode_id,
            deletion_seq,
            destination,
        };
        submit_operation(
            store,
            namespace_id,
            CommitId::generate(),
            operation,
            context,
        )
        .await
        .expect_err("the restore must fail")
    };
    let in_place = restore(loonfs_types::options::RestoreDeletedDestination::Recorded).await;
    let by_name = restore(loonfs_types::options::RestoreDeletedDestination::Name {
        parent_inode_id,
        display_name: display_name(name),
    })
    .await;
    assert_eq!(
        (in_place.code(), in_place.details(), in_place.to_string()),
        (by_name.code(), by_name.details(), by_name.to_string())
    );
    in_place
}

#[tokio::test]
async fn an_in_place_restore_checks_its_destination_as_a_restore_by_name_does() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    create_directory_path(&store, &namespace_id, "/docs/a", &context, None)
        .await
        .expect("create /docs/a");
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/a/f.txt", b"old", None)
        .await
        .expect("put file");
    let (directory, _) = read_entry(&store, &namespace_id, "/docs/a").await;
    let (file, _) = read_entry(&store, &namespace_id, "/docs/a/f.txt").await;
    let file_deletion = delete_recursively(&store, &namespace_id, &context, "/docs/a/f.txt").await;
    let restore_both_ways = || {
        restore_in_place_and_by_name_err(
            &store,
            &namespace_id,
            &context,
            (file, file_deletion),
            (directory, "f.txt"),
        )
    };

    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/a/F.TXT", b"new", None)
        .await
        .expect("take the name");
    let taken = restore_both_ways().await;
    assert_eq!(taken.code(), ErrorCode::PathConflict);

    let directory_deletion = delete_recursively(&store, &namespace_id, &context, "/docs/a").await;
    let parent_deleted = restore_both_ways().await;
    assert_eq!(parent_deleted.code(), ErrorCode::InodeNotFound);

    submit_operation(
        &store,
        &namespace_id,
        CommitId::generate(),
        FilesystemOperation::RestoreDeleted {
            inode_id: directory,
            deletion_seq: directory_deletion,
            destination: loonfs_types::options::RestoreDeletedDestination::Recorded,
        },
        &context,
    )
    .await
    .expect("restore /docs/a");
    delete_recursively(&store, &namespace_id, &context, "/docs").await;
    let ancestor_deleted = restore_both_ways().await;
    assert_eq!(ancestor_deleted.code(), ErrorCode::InodeNotFound);
}

#[tokio::test]
async fn inode_binding_precondition_requires_the_current_binding() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (report_inode_id, stale_version, fresh_version) =
        rebind_report(&store, &namespace_id, &context).await;
    let inode_binding =
        |expected_binding_version: BindingVersion| CommitPrecondition::InodeBinding {
            inode_id: report_inode_id,
            expected_binding_version,
        };

    let error = guarded_mkdir(
        &store,
        &namespace_id,
        &context,
        "/stale",
        inode_binding(stale_version.clone()),
    )
    .await
    .expect_err("a stale binding version must fail");
    assert_eq!(error.code(), ErrorCode::BindingVersionMismatch);
    let details = error.details().expect("precondition details");
    assert_eq!(details.precondition_index, Some(0));
    assert_eq!(details.inode_id, Some(report_inode_id));
    assert_eq!(details.expected_binding_version, Some(stale_version));
    assert_eq!(details.actual_binding_version, Some(fresh_version.clone()));

    let malformed = guarded_mkdir(
        &store,
        &namespace_id,
        &context,
        "/malformed",
        inode_binding(BindingVersion::parse("aaaa").expect("token")),
    )
    .await
    .expect_err("a malformed binding version is invalid");
    assert_eq!(malformed.code(), ErrorCode::InvalidRequest);

    guarded_mkdir(
        &store,
        &namespace_id,
        &context,
        "/fresh",
        inode_binding(fresh_version.clone()),
    )
    .await
    .expect("the current binding version passes");

    submit_operation(
        &store,
        &namespace_id,
        commit_id("delete-renamed"),
        FilesystemOperation::DeletePath {
            path: AbsolutePath::parse("/docs/renamed.txt").expect("path"),
            behavior: DeleteDirectoryBehavior::NonRecursive,
            expected_inode_id: None,
        },
        &context,
    )
    .await
    .expect("delete file");
    let deleted = guarded_mkdir(
        &store,
        &namespace_id,
        &context,
        "/deleted",
        inode_binding(fresh_version.clone()),
    )
    .await
    .expect_err("a deleted inode has no binding");
    assert_eq!(deleted.code(), ErrorCode::BindingVersionMismatch);
    let details = deleted.details().expect("precondition details");
    assert_eq!(details.expected_binding_version, Some(fresh_version));
    assert_eq!(details.actual_binding_version, None);
}

#[tokio::test]
async fn name_absence_precondition_checks_the_folded_name_under_the_parent() {
    let (_temp_dir, store, namespace_id, context) = namespace_with_docs().await;
    let (docs_inode_id, _) = read_entry(&store, &namespace_id, "/docs").await;
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/report.txt", b"body", Some(&commit_id("put-report")))
        .await
        .expect("put file");
    let (report_inode_id, _) = read_entry(&store, &namespace_id, "/docs/report.txt").await;
    let name_absence = |parent_inode_id, name: &str| CommitPrecondition::NameAbsence {
        parent_inode_id,
        display_name: display_name(name),
    };

    let error = guarded_mkdir(
        &store,
        &namespace_id,
        &context,
        "/bound",
        name_absence(docs_inode_id, "REPORT.txt"),
    )
    .await
    .expect_err("a bound name must fail");
    assert_eq!(error.code(), ErrorCode::PathConflict);
    let details = error.details().expect("precondition details");
    assert_eq!(details.precondition_index, Some(0));
    assert_eq!(details.expected_inode_id, None);
    assert_eq!(details.actual_inode_id, Some(report_inode_id));

    for (path, precondition) in [
        ("/free", name_absence(docs_inode_id, "free.txt")),
        ("/under-file", name_absence(report_inode_id, "child")),
        ("/under-missing", name_absence(InodeId(999), "child")),
    ] {
        guarded_mkdir(&store, &namespace_id, &context, path, precondition)
            .await
            .expect("an unbound name passes");
    }
}
