//! A fork of a head with an unfolded WAL tail starts from a snapshot of the
//! head that the source's writer session folds for, and keeps the source's
//! state at the fork point in its fork point snapshot.

use crate::common::*;
use loonfs_test_support::ids::namespace_id;
use loonfs_types::{CommitSeq, ManifestNo, NamespaceDiagnostics, NamespaceId, RevisionNo};
use tempfile::tempdir;

/// A source whose current manifest folds `/kept.txt`, and whose WAL tail
/// replaces `/file.txt` and appends to `/log.txt`, and a fork of its head.
struct ForkedTail {
    temp_dir: tempfile::TempDir,
    fs: TestRuntime,
    source: NamespaceId,
    fork: NamespaceId,
    /// The source's diagnostics before the fork.
    before: NamespaceDiagnostics,
}

async fn forked_tail() -> ForkedTail {
    let temp_dir = tempdir().expect("tempdir");
    let fs = open_runtime_async(store(temp_dir.path()), "fork-tail").await;
    let [source, fork] = ["source", "fork"].map(namespace_id);
    fs.create_namespace(&source)
        .await
        .expect("create the source");
    for (path, bytes) in [("/kept.txt", "kept"), ("/log.txt", "a")] {
        fs.put_file(&source, path, bytes.as_bytes())
            .await
            .expect("put a folded file");
    }
    fs.namespace_writer(&source)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold");
    fs.put_file(&source, "/file.txt", b"first")
        .await
        .expect("put the first revision");
    let replace = loonfs::PutFileOptions {
        behavior: loonfs::DestinationBehavior::Replace,
        ..Default::default()
    };
    fs.put_file_with_options(&source, "/file.txt", b"second", &replace)
        .await
        .expect("replace the first revision in the tail");
    fs.namespace_writer(&source)
        .await
        .expect("the source's handle")
        .append_file("/log.txt", b"b")
        .await
        .expect("append in the tail");
    let before = fs.maintenance.diagnostics(&source).await.expect("source");
    assert!(before.wal_tail_objects > 0);
    fs.writer
        .fork_namespace(&source, &fork)
        .await
        .expect("fork the head");
    ForkedTail {
        temp_dir,
        fs,
        source,
        fork,
        before,
    }
}

/// Checks that a fork of a head with a WAL tail folds the source's tail
/// first, reads the same files as the source, and is active at the fork
/// point with its fork point snapshot on manifest 1, and that its first own
/// commit and fold work.
#[tokio::test]
async fn a_fork_of_a_head_with_a_tail_folds_the_source_and_starts_at_the_fork_point() {
    let forked = forked_tail().await;
    let fs = &forked.fs;
    let source = fs
        .maintenance
        .diagnostics(&forked.source)
        .await
        .expect("source");
    assert_eq!(source.head_seq, forked.before.head_seq);
    assert_eq!(source.wal_tail_objects, 0, "the source folds its tail");
    assert!(source.current_manifest_no > forked.before.current_manifest_no);
    let fork = fs
        .maintenance
        .diagnostics(&forked.fork)
        .await
        .expect("fork");
    let basis = fork.fork_basis.clone().expect("a fork basis");
    assert_eq!(basis.fork_point_seq, source.head_seq);
    assert_eq!(fork.head_seq, source.head_seq);
    assert_eq!(fork.retention_floor_seq, source.head_seq);
    assert_eq!(fork.wal_tail_objects, 0);
    assert_eq!(fork.current_manifest_no, Some(ManifestNo(2)));
    assert_eq!(basis.fork_point_snapshot_id.manifest_no(), ManifestNo(1));
    for path in ["/kept.txt", "/file.txt", "/log.txt"] {
        let read = |namespace_id: &NamespaceId| {
            let namespace = fs.reader.namespace(namespace_id);
            async move { namespace.read_file(path).await.expect(path).bytes }
        };
        assert_eq!(
            read(&forked.fork).await,
            read(&forked.source).await,
            "{path}"
        );
    }

    let own = fs
        .put_file(&forked.fork, "/own.txt", b"own")
        .await
        .expect("the fork's first commit");
    assert_eq!(own.committed_seq.0, source.head_seq.0 + 1);
    fs.namespace_writer(&forked.fork)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("the fork's first fold");
    let reader = loonfs::test_support::fresh_reader(store(forked.temp_dir.path())).await;
    let fork_reader = reader.namespace(&forked.fork);
    assert_eq!(
        fork_reader.read_file("/own.txt").await.expect("own").bytes,
        b"own"
    );
    assert_eq!(
        fork_reader.read_file("/log.txt").await.expect("log").bytes,
        b"ab"
    );
}

/// Checks that a read of the fork through its fork point snapshot returns
/// the source's state at the fork point: the source's change feed up to the
/// fork point, the current revision, and the revision that a later commit in
/// the tail replaced.
#[tokio::test]
async fn a_fork_point_snapshot_reads_the_source_at_the_fork_point() {
    let forked = forked_tail().await;
    let fs = &forked.fs;
    let fork = fs
        .maintenance
        .diagnostics(&forked.fork)
        .await
        .expect("fork");
    let snapshot_id = fork
        .fork_basis
        .expect("a fork basis")
        .fork_point_snapshot_id;
    let source_feed = fs
        .reader
        .namespace(&forked.source)
        .list_changes(CommitSeq(0))
        .collect_up_to(100)
        .await
        .expect("the change feed")
        .into_iter()
        .map(|commit| (commit.commit_id, commit.committed_seq, commit.events.len()))
        .collect::<Vec<_>>();
    let fork_point_feed = fs
        .reader
        .namespace(&forked.fork)
        .read_view_at_snapshot(&snapshot_id)
        .await
        .expect("a view at the fork point")
        .list_changes(CommitSeq(0))
        .collect_up_to(100)
        .await
        .expect("the change feed")
        .into_iter()
        .map(|commit| (commit.commit_id, commit.committed_seq, commit.events.len()))
        .collect::<Vec<_>>();
    assert_eq!(fork_point_feed, source_feed);
    assert_eq!(source_feed.last().expect("a commit").1, fork.head_seq);
    let at_fork_point = fs
        .reader
        .namespace(&forked.fork)
        .read_view_at_snapshot(&snapshot_id)
        .await
        .expect("a view at the fork point");
    let current = at_fork_point.read_file("/file.txt").await.expect("read");
    assert_eq!(current.bytes, b"second");
    assert_eq!(
        at_fork_point
            .read_file_revision_by_inode(current.entry.inode_id, RevisionNo(1), 1024)
            .await
            .expect("the revision that the tail replaced"),
        b"first"
    );
}

/// Checks that a fork of a user snapshot keeps its fork point snapshot on
/// its manifest 1, and that a read through it returns the snapshot's state.
#[tokio::test]
async fn a_fork_of_a_user_snapshot_reads_the_snapshot_at_its_fork_point() {
    let forked = forked_tail().await;
    let fs = &forked.fs;
    let snapshot = fs
        .create_snapshot(&forked.source)
        .await
        .expect("a user snapshot of the source");
    let target = namespace_id("snapshot-fork");
    let created = fs
        .writer
        .fork_namespace_with_options(
            &forked.source,
            &target,
            &loonfs::ForkNamespaceOptions {
                snapshot_id: Some(snapshot.snapshot_id.clone()),
            },
        )
        .await
        .expect("fork the snapshot");
    let basis = created.fork_basis.expect("a fork basis");
    assert_eq!(basis.fork_point_seq, snapshot.captured_seq);
    assert_eq!(basis.fork_point_snapshot_id.manifest_no(), ManifestNo(1));
    let view = fs
        .reader
        .namespace(&target)
        .read_view_at_snapshot(&basis.fork_point_snapshot_id)
        .await
        .expect("a view at the fork point");
    assert_eq!(
        view.read_file("/file.txt").await.expect("read").bytes,
        b"second"
    );
}
