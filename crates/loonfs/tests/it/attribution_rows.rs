//! Embedded integration tests for actor and timestamp fields.

use crate::common::*;
use loonfs::publish::{parse_mutation_path, CommitIntent, FilesystemOperation};
use loonfs::AttributeChanges;
use loonfs::{
    ActorId, CommitId, DeleteDirectoryBehavior, DeleteOptions, DestinationBehavior, ErrorCode,
    LoonFs, PutFileOptions, RevisionNo,
};
use loonfs_test_support::ids::{attribute_key, attribute_text, namespace_id, page_limit};
use std::collections::BTreeMap;
use tempfile::tempdir;

fn actor(id: &str) -> ActorId {
    ActorId::parse(id).expect("actor id")
}

/// A commit request that creates the directory `path` and names
/// `request_actor` as its actor.
fn create_directory_request(path: &str, request_actor: &str) -> CommitIntent {
    CommitIntent::single(
        CommitId::generate(),
        actor(request_actor),
        None,
        FilesystemOperation::CreateDirectory {
            path: parse_mutation_path(path).expect("path"),
            parents: false,
        },
    )
}

/// Checks that a commit request records the actor of the handle that commits
/// it, as a path mutation does, when the request names another actor.
#[test]
fn a_commit_request_records_the_actor_of_its_handle() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = runtime(temp_dir.path(), "attribution-commit");
    let namespace_id = namespace_id("demo");
    fs.create_namespace_blocking(&namespace_id)
        .expect("create namespace");
    let namespace_writer = fs
        .writer
        .open_namespace(&namespace_id)
        .expect("open namespace");

    let handle_actor = actor("handle-actor");
    block_on(
        namespace_writer
            .with_actor(handle_actor.clone())
            .commit(create_directory_request("/direct", "request-actor")),
    )
    .expect("commit the request");
    let created = fs
        .stat_path_blocking(&namespace_id, "/direct")
        .expect("stat the directory");
    assert_eq!(created.created_by, handle_actor);
}

/// Checks that a handle without an actor reads, and refuses a path mutation
/// and a commit request that names an actor.
#[tokio::test]
async fn a_handle_without_an_actor_reads_and_refuses_a_mutation() {
    let temp_dir = tempdir().expect("tempdir");
    let runtime = LoonFs::builder_with_store(store(temp_dir.path()), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("attribution-no-actor"))
        .build()
        .await
        .expect("build writer");
    let namespace_id = namespace_id("demo");
    runtime
        .with_actor(actor("creator"))
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = runtime
        .open_namespace(&namespace_id)
        .expect("open namespace");
    assert_eq!(namespace.actor(), None);

    namespace.stat("/").await.expect("a read needs no actor");
    expect_code(
        namespace.put_file("/a.txt", b"a").await,
        ErrorCode::InvalidRequest,
    );
    expect_code(
        namespace
            .commit(create_directory_request("/direct", "request-actor"))
            .await,
        ErrorCode::InvalidRequest,
    );
    expect_code(namespace.stat("/direct").await, ErrorCode::PathNotFound);
}

#[test]
fn embedded_reads_project_commit_attribution_without_rewriting_inode_creation() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = runtime(temp_dir.path(), "attribution-rows");
    let namespace_id = namespace_id("demo");
    let namespace = fs.reader.namespace(&namespace_id);
    fs.create_namespace_blocking(&namespace_id)
        .expect("create namespace");
    let namespace_writer = fs
        .writer
        .open_namespace(&namespace_id)
        .expect("open namespace");

    let creator = actor("creator");
    let create = block_on(
        namespace_writer
            .with_actor(creator.clone())
            .put_file("/implicit/parent/report.txt", b"v1"),
    )
    .expect("create file and parents");
    let created = fs
        .stat_path_blocking(&namespace_id, "/implicit/parent/report.txt")
        .expect("stat created file");
    assert_eq!(created.created_by, creator);
    assert_eq!(created.kind.revision_committed_by(), Some(&creator));
    for path in ["/implicit", "/implicit/parent"] {
        let parent = fs
            .stat_path_blocking(&namespace_id, path)
            .expect("stat implicit parent");
        assert_eq!(parent.created_by, creator);
        assert_eq!(parent.created_at_ms, created.created_at_ms);
    }
    assert_eq!(created.head_seq, create.committed_seq);

    let replacer = actor("replacer");
    block_on(
        namespace_writer
            .with_actor(replacer.clone())
            .put_file_with_options(
                "/implicit/parent/report.txt",
                b"v2",
                &PutFileOptions {
                    behavior: DestinationBehavior::Replace,
                    ..Default::default()
                },
            ),
    )
    .expect("replace file");
    let replaced = fs
        .stat_path_blocking(&namespace_id, "/implicit/parent/report.txt")
        .expect("stat replacement");
    assert_eq!(replaced.created_by, creator);
    assert_eq!(replaced.created_at_ms, created.created_at_ms);
    assert_eq!(replaced.kind.revision_committed_by(), Some(&replacer));

    let restorer = actor("restorer");
    block_on(
        namespace_writer
            .with_actor(restorer.clone())
            .restore_revision("/implicit/parent/report.txt", RevisionNo(1)),
    )
    .expect("restore first revision");
    let revisions = block_on(
        namespace
            .list_file_revisions("/implicit/parent/report.txt")
            .page_limit(page_limit(10))
            .page(),
    )
    .expect("list revisions");
    assert_eq!(revisions.revisions[0].committed_by, restorer);
    assert_eq!(revisions.revisions[2].committed_by, creator);

    let source_attribute_editor = actor("source-attribute-editor");
    block_on(
        namespace_writer
            .with_actor(source_attribute_editor.clone())
            .update_attributes(
                "/implicit/parent/report.txt",
                AttributeChanges {
                    set: BTreeMap::from([(attribute_key("owner"), attribute_text("source"))]),
                    ..Default::default()
                },
            ),
    )
    .expect("annotate source before copy");

    let copier = actor("copier");
    block_on(
        namespace_writer
            .with_actor(copier.clone())
            .copy_path("/implicit/parent/report.txt", "/copy.txt"),
    )
    .expect("copy file");
    let copied = fs
        .stat_path_blocking(&namespace_id, "/copy.txt")
        .expect("stat copy");
    assert_eq!(copied.created_by, copier);
    assert_eq!(copied.kind.revision_committed_by(), Some(&copier));
    assert_eq!(
        copied
            .attributes
            .as_ref()
            .expect("copied attributes")
            .attributes_updated_by,
        Some(copier.clone()),
        "copy restates inherited attributes under the copy commit"
    );
    assert_eq!(
        fs.stat_path_blocking(&namespace_id, "/implicit/parent/report.txt")
            .expect("stat source after copy")
            .attributes
            .expect("source attributes")
            .attributes_updated_by,
        Some(source_attribute_editor),
        "the source keeps its own attribute attribution"
    );

    let before_move = fs
        .stat_path_blocking(&namespace_id, "/copy.txt")
        .expect("stat before move");
    block_on(
        namespace_writer
            .with_actor(actor("mover"))
            .move_path("/copy.txt", "/moved.txt"),
    )
    .expect("move copy");
    let after_move = fs
        .stat_path_blocking(&namespace_id, "/moved.txt")
        .expect("stat after move");
    assert_eq!(after_move.created_by, before_move.created_by);
    assert_eq!(after_move.created_at_ms, before_move.created_at_ms);
    assert_eq!(after_move.kind, before_move.kind);
}

#[test]
fn attributes_root_forks_and_trash_report_their_row_attribution() {
    let temp_dir = tempdir().expect("tempdir");
    let object_store = store(temp_dir.path());
    let fs = open_runtime(object_store.clone(), "attribution-projections");
    let source_id = namespace_id("source");
    let source_namespace = fs.reader.namespace(&source_id);
    fs.create_namespace_blocking(&source_id)
        .expect("create namespace");
    let namespace = fs
        .writer
        .open_namespace(&source_id)
        .expect("open namespace");
    let root = fs.stat_path_blocking(&source_id, "/").expect("stat root");
    assert_eq!(root.created_by, ActorId::loonfs());
    let root_attributes = root.attributes.expect("root attributes projection");
    assert_eq!(root_attributes.attributes_updated_by, None);
    assert_eq!(root_attributes.attributes_updated_at_ms, None);

    let creator = actor("file-owner");
    block_on(
        namespace
            .with_actor(creator.clone())
            .put_file("/report.txt", b"report"),
    )
    .expect("create report");
    let updater = actor("metadata-editor");
    block_on(namespace.with_actor(updater.clone()).update_attributes(
        "/report.txt",
        AttributeChanges {
            set: BTreeMap::from([(attribute_key("owner"), attribute_text("platform"))]),
            ..Default::default()
        },
    ))
    .expect("update attributes");
    let projected = fs
        .stat_path_blocking(&source_id, "/report.txt")
        .expect("stat attributed attributes")
        .attributes
        .expect("attributes projection");
    assert_eq!(projected.attributes_updated_by, Some(updater));
    assert!(projected.attributes_updated_at_ms.is_some());

    let later_updater = actor("metadata-reviewer");
    block_on(
        namespace
            .with_actor(later_updater.clone())
            .update_attributes(
                "/report.txt",
                AttributeChanges {
                    set: BTreeMap::from([(attribute_key("stage"), attribute_text("reviewed"))]),
                    ..Default::default()
                },
            ),
    )
    .expect("update attributes again");
    let later_projection = fs
        .stat_path_blocking(&source_id, "/report.txt")
        .expect("stat later attributes")
        .attributes
        .expect("later attributes projection");
    assert_eq!(later_projection.attributes_revision_no.0, 2);
    assert_eq!(later_projection.attributes_updated_by, Some(later_updater));
    assert!(later_projection.attributes_updated_at_ms.is_some());
    let source_before_fork = fs
        .stat_path_blocking(&source_id, "/report.txt")
        .expect("stat source before fork");

    fs.fold_wal_blocking(&source_id).expect("fold source");
    let fork_id = namespace_id("forked");
    fs.fork_namespace_blocking(&source_id, &fork_id)
        .expect("fork namespace");
    let forked = fs
        .stat_path_blocking(&fork_id, "/report.txt")
        .expect("stat inherited row");
    assert_eq!(forked.created_by, creator);
    assert_eq!(forked.created_at_ms, source_before_fork.created_at_ms);
    assert_eq!(forked.kind, source_before_fork.kind);
    assert_eq!(forked.attributes, source_before_fork.attributes);

    // The floor advances before the deletion below, so the deletion stays
    // in the trash after the advance. The advance takes the writer
    // epoch, so the writes after it open a new writer session.
    drop(namespace);
    fs.advance_retention_floor_blocking(&source_id)
        .expect("advance retention");
    let trash_creator = actor("trash-creator");
    let namespace = fs.namespace_writer(&source_id).expect("open namespace");
    block_on(
        namespace
            .with_actor(trash_creator.clone())
            .put_file("/trash/subtree/file.txt", b"trash"),
    )
    .expect("create subtree to delete");
    let deleter = actor("deleter");
    let deletion = block_on(
        namespace
            .with_actor(deleter.clone())
            .delete_path_with_options(
                "/trash",
                &DeleteOptions {
                    behavior: DeleteDirectoryBehavior::Recursive,
                    ..Default::default()
                },
            ),
    )
    .expect("delete subtree");
    let trash = block_on(
        source_namespace
            .list_trash()
            .page_limit(page_limit(10))
            .page(),
    )
    .expect("list trash before snapshot");
    assert_eq!(trash.entries.len(), 1);
    assert_eq!(trash.entries[0].deleted_by, deleter);
    assert_eq!(trash.entries[0].deletion_seq, deletion.committed_seq);

    fs.create_snapshot_blocking(&source_id)
        .expect("snapshot deletion rows");
    drop(namespace);
    drop(fs);

    let reopened = open_runtime(object_store, "attribution-projections-reopened");
    let reopened_namespace = reopened.reader.namespace(&source_id);
    let trash = block_on(
        reopened_namespace
            .list_trash()
            .page_limit(page_limit(10))
            .page(),
    )
    .expect("list trash after snapshot, retention, and restart");
    assert_eq!(trash.entries.len(), 1);
    assert_eq!(trash.entries[0].deleted_by, deleter);
    assert_eq!(trash.entries[0].deletion_seq, deletion.committed_seq);
}
