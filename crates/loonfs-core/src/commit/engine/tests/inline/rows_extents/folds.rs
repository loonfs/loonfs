//! Folds of small files from end to end. A fold writes a chain's new bytes
//! to a bytes row, and writes an object only when the chain's bytes rows
//! would pass the inline threshold. Every test reads rows that a real fold
//! wrote.

use super::*;
use crate::authorize::{Authorizer, ReadAccess};
use crate::storage::content_admission::PreparedContent;
use loonfs_test_support::stores::{write_keys, MetadataMapStore};

/// The inline threshold at which the tests' folds run, the default.
const THRESHOLD: usize = crate::limits::DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES;

const KIB: usize = 1024;

/// A namespace that a test writes through one commit engine and folds.
struct Namespace {
    directory: Arc<tempfile::TempDir>,
    store: Arc<RecordingStore<LocalFsStore>>,
    engine: RecordingEngine,
    context: WriterAt,
}

impl Namespace {
    async fn new() -> Self {
        let (directory, store, engine, context) = setup().await;
        Self {
            directory: Arc::new(directory),
            store,
            engine,
            context,
        }
    }

    fn namespace_id(&self) -> NamespaceId {
        self.engine.namespace.namespace_id.clone()
    }

    /// Commits `operations` as the commit `commit_id`, with `values` as the
    /// commit's inline content.
    async fn commit(
        &mut self,
        commit_id: &str,
        operations: Vec<FilesystemOperation>,
        values: Vec<InlineContent>,
    ) {
        let mut candidate = request(commit_id, operations);
        candidate.inline_content = values;
        publish(&mut self.engine, &self.context, candidate)
            .await
            .expect(commit_id);
    }

    /// Puts each of `files` inline in the one commit `commit_id`.
    async fn put(&mut self, commit_id: &str, files: &[(&str, &[u8])]) {
        let values: Vec<_> = files
            .iter()
            .map(|(_, bytes)| inline(Bytes::copy_from_slice(bytes)))
            .collect();
        let operations = files
            .iter()
            .zip(&values)
            .map(|((path, _), value)| put(path, value.content_ref()))
            .collect();
        self.commit(commit_id, operations, values).await;
    }

    /// Appends `bytes` to `path` in the commit `commit_id`.
    async fn append(&mut self, commit_id: &str, path: &str, bytes: &[u8]) {
        self.commit(commit_id, vec![append(path, bytes)], Vec::new())
            .await;
    }

    /// Uploads `bytes` to a whole object and puts it at `path` in the commit
    /// `commit_id`.
    async fn upload(&mut self, commit_id: &str, path: &str, bytes: &[u8]) {
        let namespace_id = self.namespace_id();
        let stored = crate::test_support::namespace_store(&self.store, &namespace_id)
            .store_bytes_as_content(bytes)
            .await
            .expect("upload");
        let intent = CommitIntent {
            commit_id: CommitId::parse(commit_id).expect("commit"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            preconditions: Vec::new(),
            operations: vec![put(path, stored.content_ref())],
        };
        let prepared = vec![PreparedContent::for_durable_content_write(
            namespace_id,
            stored.content_ref().clone(),
        )];
        publish(
            &mut self.engine,
            &self.context,
            CommitCandidate::prepared(intent, prepared),
        )
        .await
        .expect(commit_id);
    }

    /// Folds the namespace's tail, and returns the keys of the content
    /// objects that the fold wrote. The store records only the fold's
    /// requests afterwards.
    async fn fold(&mut self) -> Vec<String> {
        self.store.reset();
        let folded = self.engine.fold().await.expect("fold");
        assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
        write_keys(&self.store.snapshot(), &KeyPredicate::content_blob())
    }

    /// Returns the file at `path`, at its current revision, whose bytes the
    /// test expects to be `bytes`.
    async fn file(&self, path: &str, bytes: &[u8]) -> RowsFile {
        current_file(
            (&self.directory, &self.store),
            &self.namespace_id(),
            path,
            bytes,
        )
        .await
    }

    /// Replaces the commit engine with one that claims the namespace again,
    /// after a test's compaction claimed it for another writer.
    async fn claim_again(&mut self) {
        self.engine = commit_engine(&self.store, &self.namespace_id()).await;
    }
}

/// Returns the file at `path` in `namespace_id`, at its current revision,
/// whose bytes the test expects to be `bytes`.
async fn current_file(
    (directory, store): (&Arc<tempfile::TempDir>, &Arc<RecordingStore<LocalFsStore>>),
    namespace_id: &NamespaceId,
    path: &str,
    bytes: &[u8],
) -> RowsFile {
    let namespace = crate::test_support::namespace_store(store, namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let entry = view
        .resolve_path(
            path,
            AttributeInclusion::Omit,
            &ReadAccess::live(Authorizer::Service),
        )
        .await
        .expect("entry");
    let PathEntryKind::File {
        revision_no,
        content_ref: Some(content_ref),
        ..
    } = entry.kind
    else {
        panic!("expected a file at {path}, got {:?}", entry.kind);
    };
    RowsFile {
        directory: Arc::clone(directory),
        store: Arc::clone(store),
        namespace_id: namespace_id.clone(),
        path: path.to_owned(),
        inode_id: entry.inode_id,
        content_ref,
        bytes: bytes.to_vec(),
        revision_no,
        folded: None,
        head_seq: view.head().seq,
    }
}

/// Returns `length` bytes that repeat `byte`.
fn filled(byte: u8, length: usize) -> Vec<u8> {
    vec![byte; length]
}

/// Checks that a fold writes a 900-byte file to one bytes row with a layout
/// of one rows extent, sends no content request, and that every way of
/// reading the file reads that row without a content request.
#[tokio::test]
async fn a_fold_writes_a_small_file_to_one_bytes_row() {
    let mut namespace = Namespace::new().await;
    let bytes = filled(b'a', 900);
    namespace.put("put", &[("/small", &bytes)]).await;
    namespace.fold().await;
    assert!(
        !read_content(&namespace.store),
        "{:?}",
        namespace.store.snapshot()
    );
    let file = namespace.file("/small", &bytes).await;
    let layout = file.greatest_layout().await;
    assert_eq!(
        (layout.extents.as_slice(), layout.rows_bytes),
        (&[][..], 900)
    );
    assert_eq!(
        bytes_rows(&file.chain_rows_by_layout_run().await),
        [(0, 900)]
    );
    namespace.store.reset();
    file.assert_reads(&[(0, 900), (100, 200), (899, 900)]).await;
    assert!(!read_content(&namespace.store), "the row serves every read");
}

/// Checks the example of three files over three folds. The first fold
/// covers a put of a 900-byte `a.js`, a put of a 40 KiB `b.js`, an upload of
/// a 200 KiB `c.png`, and an append of 10 bytes to `a.js`. It writes a
/// 910-byte row for `a.js` and a 40 KiB row for `b.js`, and nothing for
/// `c.png`, whose upload wrote its object. The second fold covers an append
/// of 100 bytes to `a.js`, and writes a row at offset 910 with a layout of a
/// 1,010-byte rows extent. The third fold covers an append of 2 KiB to
/// `c.png`, and writes a 2 KiB row after the uploaded object. No fold writes
/// a content object, and every file reads its bytes.
#[tokio::test]
async fn three_folds_write_small_files_and_appends_to_bytes_rows() {
    let mut namespace = Namespace::new().await;
    let mut a = filled(b'a', 900);
    let b = filled(b'b', 40 * KIB);
    let mut c = filled(b'c', 200 * KIB);
    namespace.put("a", &[("/a.js", &a)]).await;
    namespace.put("b", &[("/b.js", &b)]).await;
    namespace.upload("c", "/c.png", &c).await;
    namespace
        .append("append-a", "/a.js", &filled(b'x', 10))
        .await;
    a.extend(filled(b'x', 10));
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let layout_and_rows = async |file: &RowsFile| {
        let layout = file.greatest_layout().await;
        let objects = layout.extents.len();
        (
            objects,
            layout.rows_bytes,
            bytes_rows(&file.chain_rows_by_layout_run().await),
        )
    };
    let file_a = namespace.file("/a.js", &a).await;
    assert_eq!(layout_and_rows(&file_a).await, (0, 910, vec![(0, 910)]));
    let file_b = namespace.file("/b.js", &b).await;
    assert_eq!(
        layout_and_rows(&file_b).await,
        (0, 40 * 1024, vec![(0, 40 * KIB)])
    );
    let file_c = namespace.file("/c.png", &c).await;
    assert_eq!(layout_and_rows(&file_c).await, (1, 0, vec![]));

    namespace
        .append("append-a-again", "/a.js", &filled(b'y', 100))
        .await;
    a.extend(filled(b'y', 100));
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let file_a = namespace.file("/a.js", &a).await;
    assert_eq!(
        layout_and_rows(&file_a).await,
        (0, 1010, vec![(0, 910), (910, 100)])
    );

    namespace
        .append("append-c", "/c.png", &filled(b'z', 2 * KIB))
        .await;
    c.extend(filled(b'z', 2 * KIB));
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let file_c = namespace.file("/c.png", &c).await;
    assert_eq!(
        layout_and_rows(&file_c).await,
        (1, 2048, vec![(200 * 1024, 2 * KIB)])
    );
    assert_eq!(
        file_c.greatest_layout().await.extents[0].object,
        ExtentObject::Whole {}
    );
    for file in [&file_a, &file_b, &file_c] {
        let size = file.bytes.len() as u64;
        file.assert_read_bytes(&[(0, size), (size - 50, size)])
            .await;
    }
}

/// Checks that a file that grows by 1 KiB at each of 130 folds gets a
/// content object each time its bytes rows would pass the threshold: at the
/// 65th fold and at the 130th. Each object stores the chain's bytes rows
/// and the new bytes, and the chain's rows start again after it.
#[tokio::test]
async fn a_file_that_grows_at_each_fold_gets_an_object_each_time_its_rows_reach_the_threshold() {
    let mut namespace = Namespace::new().await;
    let mut bytes = Vec::new();
    let mut objects = Vec::new();
    for fold in 1..=130_usize {
        let piece: Vec<u8> = (0..KIB)
            .map(|index| u8::try_from((index + fold) % 251).expect("below 251"))
            .collect();
        if fold == 1 {
            namespace.put("put", &[("/log", &piece)]).await;
        } else {
            namespace
                .append(&format!("append-{fold}"), "/log", &piece)
                .await;
        }
        bytes.extend_from_slice(&piece);
        let written = namespace.fold().await;
        let rows_kib = fold % (THRESHOLD / KIB + 1);
        assert_eq!(written.len(), usize::from(rows_kib == 0), "fold {fold}");
        objects.extend(written);
        let layout = namespace.file("/log", &bytes).await.greatest_layout().await;
        assert_eq!(layout.rows_bytes, (rows_kib * KIB) as u64, "fold {fold}");
    }
    assert_eq!(objects.len(), 2, "{objects:?}");
    let file = namespace.file("/log", &bytes).await;
    let size = file.bytes.len() as u64;
    file.assert_read_bytes(&[(0, size), (64 * 1024, 66 * 1024), (size - 1, size)])
        .await;
}

/// Checks that a fold writes a file over the threshold in one commit to one
/// span object, with no bytes row.
#[tokio::test]
async fn a_file_over_the_threshold_in_one_commit_gets_an_object() {
    let mut namespace = Namespace::new().await;
    let bytes = filled(b'o', THRESHOLD + 1);
    namespace.put("put", &[("/large", &bytes)]).await;
    assert_eq!(namespace.fold().await.len(), 1);
    let file = namespace.file("/large", &bytes).await;
    let layout = file.greatest_layout().await;
    assert_eq!((layout.extents.len(), layout.rows_bytes), (1, 0));
    assert_matches!(layout.extents[0].object, ExtentObject::Span { .. });
    assert_eq!(bytes_rows(&file.chain_rows_by_layout_run().await), []);
    let size = file.bytes.len() as u64;
    file.assert_read_bytes(&[(0, size)]).await;
}

/// Checks that with a threshold of 0 a fold writes every chain with new
/// bytes to an object and writes no bytes row, for a new file and for an
/// append.
#[tokio::test]
async fn a_threshold_of_zero_writes_every_chain_with_new_bytes_to_an_object() {
    let mut namespace = Namespace::new().await;
    namespace.engine.namespace.inline_content_threshold_bytes = 0;
    let mut bytes = filled(b'a', 900);
    namespace.put("put", &[("/small", &bytes)]).await;
    assert_eq!(namespace.fold().await.len(), 1);
    namespace.append("append", "/small", b"!").await;
    bytes.push(b'!');
    assert_eq!(namespace.fold().await.len(), 1);
    let file = namespace.file("/small", &bytes).await;
    assert_eq!(file.greatest_layout().await.rows_bytes, 0);
    assert_eq!(bytes_rows(&file.chain_rows_by_layout_run().await), []);
    file.assert_read_bytes(&[(0, 901)]).await;
}

/// Checks that a fold writes a zero-byte file as a layout of one empty
/// whole extent, with no object and no bytes row, and that the file reads,
/// copies, and downloads.
#[tokio::test]
async fn a_zero_byte_file_gets_no_object_and_no_row() {
    let mut namespace = Namespace::new().await;
    namespace.put("put", &[("/empty", b"")]).await;
    namespace.fold().await;
    assert!(
        !read_content(&namespace.store),
        "{:?}",
        namespace.store.snapshot()
    );
    let file = namespace.file("/empty", b"").await;
    let layout = file.greatest_layout().await;
    assert_eq!((layout.extents.len(), layout.rows_bytes), (1, 0));
    assert_eq!(
        (&layout.extents[0].object, layout.extents[0].length),
        (&ExtentObject::Whole {}, 0)
    );
    assert_eq!(bytes_rows(&file.chain_rows_by_layout_run().await), []);
    file.assert_read_bytes(&[]).await;

    namespace
        .commit("copy", vec![copy("/empty", "/copy")], Vec::new())
        .await;
    namespace.fold().await;
    namespace
        .file("/copy", b"")
        .await
        .assert_read_bytes(&[])
        .await;
    let download = file
        .engine()
        .direct_download_target(&file.path, None, 0, &file.context().await)
        .await
        .expect("download");
    assert_eq!(
        download
            .ranges
            .iter()
            .map(|range| range.length)
            .sum::<u64>(),
        0
    );
}

/// Checks that a fold writes nothing for a chain when a copy in the fold's
/// tail already wrote the tail's pieces of the chain to an object, and that
/// a fold writes nothing for a copy of a file whose bytes are in a bytes
/// row, whose validation wrote the rows extent to an object.
#[tokio::test]
async fn a_copy_in_the_folds_tail_leaves_the_fold_nothing_to_write() {
    let mut namespace = Namespace::new().await;
    let folded = filled(b'f', 900);
    namespace.put("folded", &[("/folded", &folded)]).await;
    namespace.fold().await;
    let pending = filled(b'p', 700);
    namespace.put("pending", &[("/pending", &pending)]).await;
    namespace
        .commit(
            "copies",
            vec![
                copy("/pending", "/pending-copy"),
                copy("/folded", "/folded-copy"),
            ],
            Vec::new(),
        )
        .await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let file = namespace.file("/pending", &pending).await;
    assert_eq!(file.greatest_layout().await.rows_bytes, 0);
    assert_eq!(bytes_rows(&file.chain_rows_by_layout_run().await), []);
    let file = namespace.file("/folded", &folded).await;
    assert_eq!(file.greatest_layout().await.rows_bytes, 0);
    assert_eq!(
        bytes_rows(&file.chain_rows_by_layout_run().await),
        [(0, 900)],
        "the fold writes no new row"
    );
    for (path, bytes) in [
        ("/pending", &pending),
        ("/pending-copy", &pending),
        ("/folded", &folded),
        ("/folded-copy", &folded),
    ] {
        namespace
            .file(path, bytes)
            .await
            .assert_read_bytes(&[(0, bytes.len() as u64)])
            .await;
    }
}

/// Checks that reads stay correct across base compactions between folds:
/// two folds write two 30 KiB rows, a compaction keeps both, a fold of a
/// 10 KiB append writes the rows and the append to an object, and a
/// compaction then drops the rows.
#[tokio::test]
async fn compactions_between_folds_keep_reads_correct_as_rows_turn_into_an_object() {
    let mut namespace = Namespace::new().await;
    let mut bytes = filled(b'a', 30 * KIB);
    namespace.put("put", &[("/file", &bytes)]).await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    namespace
        .append("append-1", "/file", &filled(b'b', 30 * KIB))
        .await;
    bytes.extend(filled(b'b', 30 * KIB));
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let compact_every_run = async |file: &RowsFile| {
        let (_, runs) = file.layout_group_runs().await;
        file.compact_oldest_layout_runs(runs.len()).await;
    };
    let file = namespace.file("/file", &bytes).await;
    compact_every_run(&file).await;
    namespace.claim_again().await;
    assert_eq!(
        bytes_rows(&file.chain_rows_by_layout_run().await),
        [(0, 30 * KIB), (30 * 1024, 30 * KIB)]
    );
    let ranges = [(0, 60 * 1024), (30 * 1024 - 5, 30 * 1024 + 5)];
    namespace.store.reset();
    file.assert_reads(&ranges).await;
    assert!(!read_content(&namespace.store), "the rows serve every read");

    namespace
        .append("append-2", "/file", &filled(b'c', 10 * KIB))
        .await;
    bytes.extend(filled(b'c', 10 * KIB));
    assert_eq!(namespace.fold().await.len(), 1);
    let file = namespace.file("/file", &bytes).await;
    assert_eq!(file.greatest_layout().await.rows_bytes, 0);
    let ranges = [(0, 70 * 1024), (60 * 1024 - 5, 60 * 1024 + 5)];
    file.assert_read_bytes(&ranges).await;
    compact_every_run(&file).await;
    namespace.claim_again().await;
    assert_eq!(bytes_rows(&file.chain_rows_by_layout_run().await), []);
    file.assert_read_bytes(&ranges).await;
}

/// Checks that a snapshot and a fork read a file from the bytes row that a
/// fold wrote, that the fork's fold of an append writes a row in the fork,
/// and that the snapshot still reads the file's first bytes after the
/// source appends and folds again.
#[tokio::test]
async fn a_snapshot_and_a_fork_read_rows_that_a_fold_wrote() {
    let file = folded_rows_file(b"rows that a snapshot and a fork read").await;
    let snapshot = crate::manifest::tests::create_snapshot(&file.fixture())
        .await
        .expect("snapshot");
    let read_snapshot = || async {
        let namespace =
            crate::test_support::namespace_store(Arc::clone(&file.store), &file.namespace_id);
        let live = namespace
            .load_manifest_context()
            .await
            .expect("live context");
        let basis = namespace
            .load_snapshot_read_basis(live.read_basis().head(), &snapshot.snapshot_id)
            .await
            .expect("snapshot basis");
        file.engine()
            .read_file(
                &file.path,
                &RuntimeReadContext::at_snapshot(basis, live),
                None,
            )
            .await
            .expect("snapshot read")
            .bytes
    };
    assert_eq!(read_snapshot().await, file.bytes);

    let target = NamespaceId::parse("rows-fork").expect("fork id");
    file.fork(&target).await;
    let fork = RowsFile {
        namespace_id: target.clone(),
        ..file.at_revision(file.revision_no.0, &file.bytes)
    };
    let size = fork.bytes.len() as u64;
    fork.store.reset();
    fork.assert_reads(&[(0, size), (2, 12)]).await;
    assert!(
        !read_content(&fork.store),
        "the inherited row serves the fork"
    );
    // The fork's append to a file that it inherited starts a chain of the
    // fork, whose layout lists an object of the inherited rows, and the
    // fork's fold writes the append to a bytes row of that chain.
    let appended = fork
        .append_and_fold("fork-append", b" and the fork's append", FoldTo::Rows)
        .await;
    let appended = current_file(
        (&fork.directory, &fork.store),
        &target,
        &fork.path,
        &appended.bytes,
    )
    .await;
    assert_ne!(appended.content_ref.content_id, file.content_ref.content_id);
    let layout = appended.greatest_layout().await;
    assert_eq!((layout.extents.len(), layout.rows_bytes), (1, 22));
    assert_eq!(
        bytes_rows(&appended.chain_rows_by_layout_run().await),
        [(size, 22)]
    );
    let appended_size = appended.bytes.len() as u64;
    appended
        .assert_reads(&[(0, appended_size), (size - 2, size + 2)])
        .await;

    let longer = file
        .append_and_fold("append", b" and the source's append", FoldTo::Rows)
        .await;
    longer.assert_reads(&[(0, longer.bytes.len() as u64)]).await;
    file.store.reset();
    assert_eq!(read_snapshot().await, file.bytes);
    assert!(!read_content(&file.store), "the snapshot reads the row");
}

/// Checks that a fold of 100 small files in one commit sends no content
/// request, that a collection of everything old enough then deletes no
/// object that a read needs, and that the namespace has no content object.
#[tokio::test]
async fn a_namespace_of_small_files_has_no_content_objects_after_a_fold_and_a_collection() {
    let mut namespace = Namespace::new().await;
    let files: Vec<(String, Vec<u8>)> = (0..100_u8)
        .map(|index| {
            (
                format!("/small-{index}"),
                filled(index, 100 + usize::from(index)),
            )
        })
        .collect();
    let borrowed: Vec<(&str, &[u8])> = files
        .iter()
        .map(|(path, bytes)| (path.as_str(), bytes.as_slice()))
        .collect();
    namespace.put("put", &borrowed).await;
    namespace.fold().await;
    assert!(
        !read_content(&namespace.store),
        "{:?}",
        namespace.store.snapshot()
    );
    let namespace_id = namespace.namespace_id();
    let aged = MetadataMapStore::aged(Arc::clone(&namespace.store), KeyPredicate::any());
    crate::test_support::namespace_store(&aged, &namespace_id)
        .gc(&WriterAt {
            now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
            ..namespace.context.clone()
        }
        .clock())
        .await
        .expect("collect");
    assert!(
        crate::test_support::commit_wal_keys(&namespace.store, &namespace_id)
            .await
            .is_empty()
    );
    let pool_id = pool_id(&namespace.store).await;
    assert_eq!(
        namespace
            .store
            .list_prefix(&loonfs_objectstore::keys::content_prefix(&pool_id))
            .await
            .expect("list the content prefix"),
        Vec::<String>::new()
    );
    for (path, bytes) in &files {
        let file = namespace.file(path, bytes).await;
        assert_eq!(
            file.read_whole().await.swap_remove(0).1.expect("read"),
            *bytes,
            "{path}"
        );
    }
}
