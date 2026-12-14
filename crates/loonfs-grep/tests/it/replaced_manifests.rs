//! Tests a query whose cached head includes a manifest that a compaction or
//! a reorganization replaced, after a collection removed that manifest's
//! segments, and a query whose current manifest lists a missing segment, and
//! build and reorganize steps whose basis has one of those two histories.

use crate::common::{
    control, drive_worker_to_current, page_request, request, writable_namespace, GrepHost,
};
use loonfs::publish::{CommitCandidate, CommitIntent, FilesystemOperation, PreparedContent};
use loonfs::{
    CommitId, CoreError, DestinationBehavior, LoonFs, Namespace, NamespaceId, SharedObjectStore,
    Writable,
};
use loonfs_grep::entry::grep_extension_name;
use loonfs_grep::{
    GramIndexBuildPolicy, GrepBuildOutcome, GrepError, GrepReorganizeOutcome, NamespaceReads,
};
use loonfs_objectstore::keys::extension_segment_object_key;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStore;
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::ids::nonzero_usize;
use loonfs_types::{AbsolutePath, CommitSeq, ErrorCode, FileContent};
use std::assert_matches;
use std::sync::Arc;

/// Checks that an eventual query runs again from
/// a reloaded head and finds a file from the newest manifest. Before the
/// query, folds and a compaction replace the manifest that the reader's
/// cached head includes, and a collection removes that manifest's segments.
///
/// The reader's clock doesn't move, so neither the staleness bound nor the
/// revalidation bound passes, and the cached head stays confirmed.
#[tokio::test]
async fn a_query_at_a_collected_cached_head_reads_the_newest_manifest() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = NamespaceId::parse("grep-collected-head").expect("namespace");
    let (writer, namespace) = writable_namespace(&store, &namespace_id).await;
    namespace
        .put_file("/first.txt", b"needle one")
        .await
        .expect("commit the first file");
    writer.drain().await.expect("drain");
    let maintenance = writer.clone();
    maintenance
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the first file");
    let host = GrepHost::new(&store).await;
    host.enable_grep_index(&namespace_id)
        .await
        .expect("enable grep");

    // The service reads through a reader whose first read is the first
    // query, so the reader's cached head includes grep's published entry.
    // The first query's pattern matches no file, so the query reads none of
    // the segments that the collection removes, and the reader caches none
    // of those segments.
    let reader = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .read_only()
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("build reader");
    let (service, reader, store, namespace_id) = (&host.service, &reader, &store, &namespace_id);
    let query = |pattern: &str| {
        let request = request(pattern);
        async move {
            let reads = NamespaceReads::new(reader.clone(), namespace_id);
            service
                .query(&request, page_request(None, 10), &reads, store)
                .await
        }
    };
    query("absent")
        .await
        .expect("the first query caches the head");
    let manifest_no = crate::common::control::metadata_manifest(store, namespace_id)
        .await
        .manifest()
        .manifest_no;

    // Two folds and a compaction publish manifests above the cached head's
    // manifest, and a collection that runs one grace window later deletes
    // the older manifests and the segments that the compaction rewrote.
    let mut head_seq = None;
    for (path, bytes) in [
        ("/second.txt", b"needle two"),
        ("/third.txt", b"needle six"),
    ] {
        let commit = namespace.put_file(path, bytes).await.expect(path);
        head_seq = Some(commit.committed_seq);
        writer.drain().await.expect("drain");
        maintenance
            .open_namespace(namespace_id)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the WAL");
    }
    loonfs_core::test_support::NamespaceFixture::new(
        store.as_ref(),
        namespace_id,
        &loonfs_core::test_support::writer_at("test-writer", 0),
    )
    .compact_every_group()
    .await;
    let gc = loonfs::test_support::maintenance_past_the_grace_window(store.clone())
        .await
        .gc(namespace_id)
        .await
        .expect("collect");
    assert!(gc.deleted.metadata_segments > 0, "{gc:?}");
    let successor = loonfs_objectstore::keys::metadata_manifest_object(
        namespace_id,
        &manifest_no.successor().expect("next manifest number"),
    );
    assert!(store.head(&successor).await.expect("head").is_none());

    let response = query("needle")
        .await
        .expect("the query runs again from a reloaded head");
    assert_eq!(Some(response.head_seq), head_seq);
    assert!(
        response
            .matches
            .iter()
            .any(|found| found.path.as_str() == "/third.txt"),
        "{response:?}"
    );
}

/// Returns the keys of the index segments that grep's entry in the
/// namespace's current manifest lists.
async fn current_index_segment_keys(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
) -> Vec<String> {
    control::grep_entry(store, namespace_id)
        .await
        .expect("grep is enabled")
        .segments()
        .map(|segment| extension_segment_object_key(&grep_extension_name(), segment))
        .collect()
}

/// Checks that a query whose cached head lists a grep index segment that a
/// reorganization replaced, and that is then deleted, runs again from a
/// reloaded head and finds the files the newest manifest's index lists.
///
/// The test deletes the old segment from the store directly, as a namespace
/// collection does once the segment is older than the grace window. The
/// reader's clock doesn't move, so its cached head stays confirmed.
#[tokio::test]
async fn a_query_at_a_cached_head_whose_index_segment_was_deleted_reads_the_newest_manifest() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = NamespaceId::parse("grep-replaced-segment").expect("namespace");
    let (writer, namespace) = writable_namespace(&store, &namespace_id).await;
    namespace
        .put_file("/first.txt", b"needle one")
        .await
        .expect("commit the first file");
    writer.drain().await.expect("drain");
    let host = GrepHost::new(&store).await;
    host.enable_grep_index(&namespace_id)
        .await
        .expect("enable grep");
    let replaced_keys = current_index_segment_keys(&store, &namespace_id).await;
    assert!(!replaced_keys.is_empty(), "the index lists a segment");

    // The reader's first read caches a head whose manifest lists the
    // segments above. The read is a stat, so no query caches their blocks.
    let reader = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .read_only()
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("build reader");
    reader
        .namespace(&namespace_id)
        .stat("/first.txt")
        .await
        .expect("the stat caches the head");

    // A second file adds a delta run, and a reorganization at one delta run
    // merges both runs into new segments, which a newer manifest lists.
    let commit = namespace
        .put_file("/second.txt", b"needle two")
        .await
        .expect("commit the second file");
    writer.drain().await.expect("drain");
    let policy = GramIndexBuildPolicy {
        max_runs: nonzero_usize(1),
        ..GramIndexBuildPolicy::default()
    };
    drive_worker_to_current(&host, &namespace_id, policy).await;
    let current_keys = current_index_segment_keys(&store, &namespace_id).await;
    for key in &replaced_keys {
        assert!(!current_keys.contains(key), "{key} was replaced");
        store
            .delete(key)
            .await
            .expect("delete the replaced segment");
    }

    let response = host
        .service
        .query(
            &request("needle"),
            page_request(None, 10),
            &NamespaceReads::new(reader.clone(), &namespace_id),
            &store,
        )
        .await
        .expect("the query runs again from a reloaded head");
    assert_eq!(response.head_seq, commit.committed_seq);
    let mut paths: Vec<&str> = response
        .matches
        .iter()
        .map(|found| found.path.as_str())
        .collect();
    paths.sort_unstable();
    assert_eq!(paths, ["/first.txt", "/second.txt"], "{response:?}");
}

/// Checks that a query whose current manifest lists a missing grep index
/// segment returns `index_corrupt`, because no newer manifest replaced the
/// manifest that lists the segment.
#[tokio::test]
async fn a_query_whose_current_manifest_lists_a_missing_index_segment_is_corrupt() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = NamespaceId::parse("grep-missing-segment").expect("namespace");
    let (writer, namespace) = writable_namespace(&store, &namespace_id).await;
    namespace
        .put_file("/first.txt", b"needle one")
        .await
        .expect("commit the file");
    writer.drain().await.expect("drain");
    let host = GrepHost::new(&store).await;
    host.enable_grep_index(&namespace_id)
        .await
        .expect("enable grep");
    let keys = current_index_segment_keys(&store, &namespace_id).await;
    assert!(!keys.is_empty(), "the index lists a segment");
    for key in &keys {
        store.delete(key).await.expect("delete the segment");
    }

    let error = host
        .grep(&namespace_id, &request("needle"), page_request(None, 10))
        .await
        .expect_err("the manifest lists a missing segment");
    assert_eq!(error.code(), ErrorCode::IndexCorrupt);
    let GrepError::IndexSegmentMissing { object_key } = &error else {
        panic!("expected a missing index segment, got {error:?}");
    };
    assert!(
        keys.contains(object_key),
        "the error names a deleted segment: {object_key}"
    );
}

/// A namespace whose files share one uploaded content value, with grep
/// enabled and built through every file, for the tests of a run of index
/// steps.
struct IndexedNamespace {
    _directory: tempfile::TempDir,
    store: SharedObjectStore,
    namespace_id: NamespaceId,
    writer: LoonFs<Writable>,
    namespace: Namespace<Writable>,
    content: PreparedContent,
    host: GrepHost,
}

impl IndexedNamespace {
    /// Commits `/file-0.txt` and enables grep, and then commits each later
    /// file and builds it with a run of its own, so the index has one run
    /// for each of the `files` files.
    async fn new(name: &str, files: usize) -> Self {
        let directory = tempfile::tempdir().expect("tempdir");
        let store: SharedObjectStore =
            Arc::new(LocalFsStore::new(directory.path()).expect("store"));
        let namespace_id = NamespaceId::parse(name).expect("namespace");
        let (writer, namespace) = writable_namespace(&store, &namespace_id).await;
        let content = namespace
            .prepare_content(&uploaded_text())
            .await
            .expect("prepare the content");
        let host = GrepHost::new(&store).await;
        let indexed = Self {
            _directory: directory,
            store,
            namespace_id,
            writer,
            namespace,
            content,
            host,
        };
        for index in 0..files {
            let head_seq = indexed.put(&format!("/file-{index}.txt")).await;
            if index == 0 {
                indexed
                    .host
                    .enable_grep_index(&indexed.namespace_id)
                    .await
                    .expect("enable grep");
            } else {
                indexed
                    .host
                    .catch_up_grep_index(&indexed.namespace_id, head_seq)
                    .await
                    .expect("build the file");
            }
        }
        indexed
    }

    /// Commits a file at `path` with the namespace's one content value, and
    /// returns the commit's sequence.
    async fn put(&self, path: &str) -> CommitSeq {
        let committed_seq = put_prepared(&self.namespace, path, &self.content).await;
        self.writer.drain().await.expect("drain");
        committed_seq
    }

    /// Disables grep through the namespace's writer session, and collects
    /// the namespace one grace window later, which deletes the index
    /// segments that the disable stopped listing.
    async fn disable_and_collect(&self) {
        self.host
            .disable_grep_index(&self.namespace_id)
            .await
            .expect("disable grep");
        let gc = loonfs::test_support::maintenance_past_the_grace_window(self.store.clone())
            .await
            .gc(&self.namespace_id)
            .await
            .expect("collect");
        assert!(gc.deleted.extension_segments > 0, "{gc:?}");
    }
}

/// Checks that a build step whose run started from a manifest that a disable
/// replaced, and whose index segments a collection then deleted, returns
/// `manifest_replaced` and not `index_corrupt`, and that the run's next step
/// plans from the session's position, where grep is disabled.
///
/// The run's first step loads the run's basis and finds the index up to
/// date. The run keeps that basis until it publishes, so its next step reads
/// the segments that the basis lists.
#[tokio::test]
async fn a_build_step_whose_basis_a_disable_replaced_returns_manifest_replaced() {
    let indexed = IndexedNamespace::new("grep-step-replaced-basis", 1).await;
    let mut steps = indexed.host.steps_of(&indexed.namespace_id, u64::MAX).await;
    let first = steps
        .build_step(GramIndexBuildPolicy::default())
        .await
        .expect("the first step loads the basis");
    assert_matches!(first, GrepBuildOutcome::UpToDate { .. });
    indexed.disable_and_collect().await;

    // The new file has the indexed file's content value, so the step looks
    // up a value that the deleted segments list.
    indexed.put("/copy.txt").await;
    let error = steps
        .build_step(GramIndexBuildPolicy::default())
        .await
        .expect_err("the step reads a deleted segment of a replaced basis");
    assert_matches!(
        error,
        GrepError::Runtime(loonfs::Error::Core(CoreError::ManifestReplaced { .. }))
    );
    let next = steps
        .build_step(GramIndexBuildPolicy::default())
        .await
        .expect("the next step plans from the session's position");
    assert_matches!(next, GrepBuildOutcome::NotEnabled);
}

/// Checks that a reorganize step whose run started from a manifest that a
/// disable replaced, and whose index segments a collection then deleted,
/// returns `manifest_replaced` and not `index_corrupt`.
///
/// The index has two runs, and the run's first step loads the basis with
/// the default policy, under which no reorganization is due. The second
/// step's policy sets `max_runs` to one, so a reorganization is due and the
/// step reads the runs that the basis lists.
#[tokio::test]
async fn a_reorganize_step_whose_basis_a_disable_replaced_returns_manifest_replaced() {
    let indexed = IndexedNamespace::new("grep-reorganize-replaced-basis", 2).await;
    let mut steps = indexed.host.steps_of(&indexed.namespace_id, u64::MAX).await;
    let first = steps
        .reorganize_step(GramIndexBuildPolicy::default())
        .await
        .expect("the first step loads the basis");
    assert_matches!(first, GrepReorganizeOutcome::NotNeeded { runs: 2 });
    indexed.disable_and_collect().await;

    let policy = GramIndexBuildPolicy {
        max_runs: nonzero_usize(1),
        ..GramIndexBuildPolicy::default()
    };
    let error = steps
        .reorganize_step(policy)
        .await
        .expect_err("the step reads a deleted segment of a replaced basis");
    assert_matches!(
        error,
        GrepError::Runtime(loonfs::Error::Core(CoreError::ManifestReplaced { .. }))
    );
}

/// Checks that a build step whose basis is the current manifest, and whose
/// entry lists a missing index segment, returns `index_corrupt`.
#[tokio::test]
async fn a_build_step_whose_current_basis_lists_a_missing_index_segment_is_corrupt() {
    let indexed = IndexedNamespace::new("grep-step-missing-segment", 1).await;
    let keys = current_index_segment_keys(&indexed.store, &indexed.namespace_id).await;
    assert!(!keys.is_empty(), "the index lists a segment");
    for key in &keys {
        indexed.store.delete(key).await.expect("delete the segment");
    }

    indexed.put("/copy.txt").await;
    let error = indexed
        .host
        .steps_of(&indexed.namespace_id, 0)
        .await
        .build_step(GramIndexBuildPolicy::default())
        .await
        .expect_err("the current manifest lists a missing segment");
    assert_eq!(error.code(), ErrorCode::IndexCorrupt);
    assert_matches!(error, GrepError::IndexSegmentMissing { .. });
}

/// Returns text over the size up to which a file's bytes are stored inline
/// in the WAL, so the content is uploaded and keeps one content ID in every
/// file that it's committed to.
fn uploaded_text() -> Vec<u8> {
    b"needle ".repeat(16 * 1024)
}

/// Commits a file at `path` that refers to the uploaded `content`, so every
/// file committed with the same `content` has one content value.
async fn put_prepared(
    namespace: &Namespace<Writable>,
    path: &str,
    content: &PreparedContent,
) -> CommitSeq {
    let operation = FilesystemOperation::PutFile {
        path: AbsolutePath::parse(path).expect("path"),
        content: FileContent::Ref(content.content_ref().clone()),
        behavior: DestinationBehavior::NoReplace,
        expected_inode_id: None,
        expected_revision_no: None,
    };
    let intent = CommitIntent::single(
        CommitId::generate(),
        loonfs_test_support::test_actor(),
        None,
        operation,
    );
    namespace
        .commit_candidate(CommitCandidate::prepared(intent, vec![content.clone()]))
        .await
        .expect(path)
        .committed_seq
}
