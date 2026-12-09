//! Folds of small files from end to end. A fold writes a chain's new bytes
//! to a bytes row, and writes an object only when the chain's bytes rows
//! would pass the inline threshold. Every test reads rows that a real fold
//! wrote.

use super::*;
use crate::authorize::{Authorizer, ReadAccess};
use crate::storage::content_admission::PreparedContent;
use crate::ObjectRange;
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

    /// Moves the retention floor to the head, compacts every run of the
    /// revisions group, checks that no revision in the basis refers to the
    /// chain of `file` afterwards, and claims the namespace again.
    async fn drop_revisions_of(&mut self, file: &RowsFile) {
        let namespace_id = self.namespace_id();
        crate::test_support::NamespaceFixture::new(
            self.store.as_ref(),
            &namespace_id,
            &crate::test_support::writer_at(
                "test-writer",
                crate::test_support::grace_elapsed_after(1_000),
            ),
        )
        .advance_retention_floor(loonfs_types::RetentionTarget::Head {})
        .await
        .expect("advance the floor");
        compact_every_revision_run(file).await;
        let current = crate::test_support::namespace_store(&self.store, &namespace_id)
            .load_current_manifest()
            .await
            .expect("the current manifest");
        assert!(
            !super::super::layouts::revision_content_ids(&self.store, &current)
                .await
                .contains(&file.content_ref.content_id),
            "no revision in the basis refers to the chain"
        );
        self.claim_again().await;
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
async fn a_file_that_grows_at_each_fold_gets_an_object_each_time_its_rows_would_pass_the_threshold()
{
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

    // A direct download writes the empty whole object, which no fold
    // writes, and signs one empty range of it.
    let whole_key = loonfs_objectstore::keys::content_blob(
        &pool_id(&namespace.store).await,
        &file.content_ref.content_id,
    );
    assert!(namespace
        .store
        .head(&whole_key)
        .await
        .expect("head")
        .is_none());
    let download = file
        .engine()
        .direct_download_target(&file.path, None, 0, &file.context().await)
        .await
        .expect("download");
    assert_eq!(
        download.ranges,
        [ObjectRange {
            object_key: whole_key.clone(),
            object_start: 0,
            length: 0,
        }]
    );
    assert_eq!(
        namespace
            .store
            .head(&whole_key)
            .await
            .expect("head")
            .map(|stored| stored.size_bytes),
        Some(0)
    );

    namespace
        .commit("copy", vec![copy("/empty", "/copy")], Vec::new())
        .await;
    namespace.fold().await;
    namespace
        .file("/copy", b"")
        .await
        .assert_read_bytes(&[])
        .await;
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

/// Runs and installs a base compaction of every run of the revisions group,
/// through the real compaction and install, which drops each file's
/// revisions below its newest at or below the retention floor.
async fn compact_every_revision_run(file: &RowsFile) {
    const REVISIONS: MetadataFamilyGroup = MetadataFamilyGroup::FileRevisions;
    let current = crate::test_support::namespace_store(&file.store, &file.namespace_id)
        .load_current_manifest()
        .await
        .expect("the current manifest");
    let payload = current.payload();
    let all_runs = runs_newest_first(payload);
    let runs = runs_in_compaction_order(
        all_runs
            .iter()
            .filter(|run| group_run_descriptors(run, REVISIONS).next().is_some())
            .collect(),
    );
    let spec = MetadataCompactionSpec::new(
        REVISIONS,
        runs.iter().map(|run| run.run_no).collect(),
        runs.iter()
            .flat_map(|run| group_run_descriptors(run, REVISIONS))
            .map(|segment| segment.row_count)
            .sum(),
        CompactionPlacement::Base {
            output_seq: payload.head_seq,
            window: BaseWindow::EveryRun,
        },
        payload.retention_floor_seq,
    );
    crate::manifest::tests::publish_planned_compaction(
        file.store.as_ref(),
        &file.namespace_id,
        crate::segment::runs::MetadataRunPolicy::default(),
        &spec,
    )
    .await;
}

/// Returns the size and the rows length of each layout row of the file's
/// chain, and the offset and the length of each of its bytes rows, across
/// the runs of the layouts group.
async fn chain_rows(file: &RowsFile) -> (Vec<(u64, u64)>, Vec<(u64, usize)>) {
    let runs = file.chain_rows_by_layout_run().await;
    let layouts = runs
        .iter()
        .flat_map(|(_, rows)| rows)
        .filter_map(|row| match row {
            MetadataRow::ContentLayout(layout) => {
                Some((layout.size_bytes, layout.layout.rows_bytes))
            }
            _ => None,
        })
        .collect();
    (layouts, bytes_rows(&runs))
}

/// Puts `content_ref` at `path`, replacing the file there.
fn replacing(path: &str, content_ref: &ContentRef) -> FilesystemOperation {
    FilesystemOperation::PutFile {
        path: AbsolutePath::parse(path).expect("path"),
        content: loonfs_types::FileContent::Ref(content_ref.clone()),
        behavior: DestinationBehavior::Replace,
        expected_inode_id: None,
        expected_revision_no: None,
    }
}

/// Checks that every read of the file's revision that doesn't read the
/// path's current revision returns the revision's bytes.
async fn assert_revision_reads(file: &RowsFile) {
    for (way, bytes) in file.read_whole().await {
        if matches!(way, "path" | "stream") {
            continue;
        }
        assert_eq!(bytes.expect(way), file.bytes, "{way}");
    }
}

/// Checks the case where a base compaction must keep the bytes rows of a
/// chain that no revision refers to together with the layout that reads
/// them. Two folds write a 100-byte file and a 50-byte append in place to
/// two bytes rows of chain C, with layouts of rows alone. The file is then
/// replaced, and a floor advance and a compaction of the revisions group
/// leave no revision in the basis that refers to C. A commit in the WAL tail
/// then refers to C's first 100 bytes with a layout of one object, as a
/// restore does.
///
/// A base compaction of the layouts group that leaves out the newest run
/// keeps C's 150-byte layout of rows alone and both rows. So after the
/// tail's commit is folded, C's longest layout is still 150 bytes, and an
/// append to the 100-byte file starts a new chain instead of writing a
/// second row at offset 100. Every revision reads its own bytes before and
/// after a base compaction of every run.
///
/// The restore's commit is built directly. A real floor advance folds the
/// tail first, and a real restore needs a revision in the basis that refers
/// to C, so no real restore can be in the tail while no revision in the
/// basis refers to C.
#[tokio::test]
async fn an_unreferenced_chains_rows_stay_with_their_layout_so_an_append_to_a_restore_starts_a_new_chain(
) {
    let mut namespace = Namespace::new().await;
    let bytes: Vec<u8> = (0..150_u8).collect();
    let appended = filled(b'+', 30);

    // a. Two folds write a row at 0 and a row at 100 of chain C.
    namespace.put("put", &[("/f", &bytes[..100])]).await;
    namespace.fold().await;
    namespace.append("append", "/f", &bytes[100..]).await;
    namespace.fold().await;
    let chain = namespace.file("/f", &bytes).await;
    assert_eq!(
        chain_rows(&chain).await,
        (vec![(100, 100), (150, 150)], vec![(0, 100), (100, 50)])
    );

    // b. A replacement leaves no current revision that refers to C.
    let replacement = inline(Bytes::from(filled(b'z', 20)));
    namespace
        .commit(
            "replace",
            vec![replacing("/f", replacement.content_ref())],
            vec![replacement],
        )
        .await;
    namespace.fold().await;

    // d. The floor moves to the head, and a compaction of the revisions
    // group drops every revision that refers to C.
    namespace.drop_revisions_of(&chain).await;

    // c. A commit in the tail refers to C's first 100 bytes with a layout of
    // one object.
    let restored_ref = ContentRef::blob_v1(
        chain.content_ref.content_id.clone(),
        &bytes[..100],
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let namespace_id = namespace.namespace_id();
    let object = ContentLayout {
        creator_namespace_id: namespace_id.clone(),
        extents: vec![chain.span_object_of(&bytes[..100], 0, 100).await],
        rows_bytes: 0,
    };
    publish(
        &mut namespace.engine,
        &namespace.context,
        CommitCandidate::prepared(
            CommitIntent {
                commit_id: CommitId::parse("restore").expect("commit"),
                actor_id: loonfs_test_support::test_actor(),
                subject: None,
                message: None,
                preconditions: Vec::new(),
                operations: vec![replacing("/f", &restored_ref)],
            },
            vec![PreparedContent::for_pool_member(
                namespace_id,
                restored_ref.clone(),
                object,
                u64::MAX,
            )],
        ),
    )
    .await
    .expect("commit the restore");

    // e. A base compaction of the layouts group's oldest runs, which leaves
    // out the newest run, keeps C's 150-byte layout and both rows.
    let (_, runs) = chain.layout_group_runs().await;
    assert!(runs.len() > 2, "{runs:?}");
    chain.compact_oldest_layout_runs(runs.len() - 1).await;
    assert_eq!(
        chain_rows(&chain).await,
        (vec![(150, 150)], vec![(0, 100), (100, 50)])
    );

    // f. The fold of the restore writes nothing for C, and C's longest
    // layout is still 150 bytes, so an append to the 100-byte file starts a
    // new chain.
    namespace.claim_again().await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let restored = namespace.file("/f", &bytes[..100]).await;
    assert_eq!(restored.content_ref, restored_ref);
    assert_eq!(chain.greatest_layout().await.rows_bytes, 150);
    restored.assert_read_bytes(&[(0, 100), (40, 60)]).await;
    namespace.append("append-restored", "/f", &appended).await;
    namespace.fold().await;
    let grown_bytes = [&bytes[..100], &appended[..]].concat();
    let grown = namespace.file("/f", &grown_bytes).await;
    assert_ne!(grown.content_ref.content_id, chain.content_ref.content_id);
    let grown_layout = grown.greatest_layout().await;
    assert_eq!(
        (grown_layout.extents.len(), grown_layout.rows_bytes),
        (1, 30)
    );
    assert_eq!(
        grown_layout.extents[0].content_id,
        chain.content_ref.content_id
    );
    assert_eq!(
        chain_rows(&chain).await,
        (vec![(150, 150), (100, 0)], vec![(0, 100), (100, 50)]),
        "C has no second row at offset 100"
    );
    let ranges = [(0, 130), (0, 1), (95, 105), (100, 130), (129, 130)];
    grown.assert_read_bytes(&ranges).await;
    assert_revision_reads(&restored).await;

    // g. A base compaction of every run keeps C's longest layout and rows,
    // because the restore's revision now refers to C, and every revision
    // still reads its bytes.
    let (_, runs) = chain.layout_group_runs().await;
    chain.compact_oldest_layout_runs(runs.len()).await;
    assert_eq!(
        chain_rows(&chain).await,
        (vec![(150, 150)], vec![(0, 100), (100, 50)])
    );
    grown.assert_read_bytes(&ranges).await;
    assert_revision_reads(&restored).await;
}

/// When a base compaction of every run of the layouts group, built while no
/// revision in the basis referred to a chain, installs, relative to the
/// publication of a fold of the chain's pieces.
#[derive(Debug, Clone, Copy)]
enum CompactionInstall {
    /// After the fold writes its segments and before it publishes.
    BeforeTheFoldPublishes,
    /// After the fold publishes.
    AfterTheFoldPublishes,
}

/// Puts a 900-byte file of chain C, folds it to a bytes row, replaces it,
/// and drops every revision that refers to C, so C's layout row and bytes
/// row stay in the basis with no revision. Then puts the same inline
/// content again in a new commit, so the tail has C's pieces from offset 0
/// and no layout, appends one byte when `append` is set, and folds while a
/// base compaction of every layout run, built before the fold, installs as
/// `install` says. Checks that the fold writes C's pieces to one object
/// with a layout of objects alone, and that every revision of the file reads
/// its bytes afterwards.
async fn assert_a_chain_put_again_folds_to_an_object(install: CompactionInstall, append: bool) {
    let case = format!("{install:?}, append: {append}");
    let mut namespace = Namespace::new().await;
    let bytes: Vec<u8> = (0..900_u32)
        .map(|index| u8::try_from(index % 251).expect("below 251"))
        .collect();
    let value = inline(Bytes::from(bytes.clone()));
    namespace
        .commit(
            "put",
            vec![put("/f", value.content_ref())],
            vec![value.clone()],
        )
        .await;
    namespace.fold().await;
    let chain = namespace.file("/f", &bytes).await;
    assert_eq!(
        chain_rows(&chain).await,
        (vec![(900, 900)], vec![(0, 900)]),
        "{case}"
    );
    let replacement_bytes = filled(b'z', 20);
    let replacement = inline(Bytes::from(replacement_bytes.clone()));
    namespace
        .commit(
            "replace",
            vec![replacing("/f", replacement.content_ref())],
            vec![replacement],
        )
        .await;
    namespace.fold().await;
    let replaced = namespace.file("/f", &replacement_bytes).await;
    namespace.drop_revisions_of(&chain).await;

    // The same inline content again, in a new commit: the tail has C's
    // pieces from offset 0, and no layout of C.
    namespace
        .commit(
            "put-again",
            vec![replacing("/f", value.content_ref())],
            vec![value],
        )
        .await;
    let mut expected = bytes.clone();
    if append {
        namespace.append("append", "/f", b"!").await;
        expected.push(b'!');
    }
    let (_, runs) = chain.layout_group_runs().await;
    let (build, report) = chain.build_oldest_layout_runs(runs.len()).await;
    let namespace_id = namespace.namespace_id();
    let store = crate::test_support::namespace_store(Arc::clone(&namespace.store), &namespace_id);
    let lane = namespace.engine.publication_lane();
    namespace.store.reset();
    match install {
        CompactionInstall::BeforeTheFoldPublishes => {
            let position = namespace
                .engine
                .load_position_alone()
                .await
                .expect("the session's position");
            let clock = store.start_clock();
            let crate::FoldWriteOutcome::Written(writes) = store
                .write_fold_segments(&position, &clock)
                .await
                .expect("the fold's segments")
            else {
                panic!("{case}: the tail has commits to fold");
            };
            let installed = store
                .install_compaction_in_lane(build, report, &lane)
                .await
                .expect("install the compaction");
            std::assert_matches!(
                installed,
                crate::CompactionUnitOutcome::Published { .. },
                "{case}"
            );
            assert_eq!(
                chain_rows(&chain).await,
                (Vec::new(), Vec::new()),
                "{case}: the compaction drops C's rows"
            );
            let mut guard = lane.lock().await;
            let turn = guard.turn().expect("the session has its epoch");
            store
                .publish_fold_in_turn(turn, writes, &clock)
                .await
                .expect("publish the fold");
        }
        CompactionInstall::AfterTheFoldPublishes => {
            namespace.engine.fold().await.expect("fold");
            let installed = store
                .install_compaction_in_lane(build, report, &lane)
                .await
                .expect("install the compaction");
            std::assert_matches!(
                installed,
                crate::CompactionUnitOutcome::Published { .. },
                "{case}"
            );
        }
    }
    let content_puts = write_keys(&namespace.store.snapshot(), &KeyPredicate::content_blob());
    assert_eq!(content_puts.len(), 1, "{case}: {content_puts:?}");
    namespace.claim_again().await;

    let file = namespace.file("/f", &expected).await;
    assert_eq!(
        file.content_ref.content_id, chain.content_ref.content_id,
        "{case}"
    );
    let layout = file.greatest_layout().await;
    let length = u64::try_from(expected.len()).expect("a small file");
    assert_eq!(layout.rows_bytes, 0, "{case}");
    assert_eq!(
        layout
            .extents
            .iter()
            .map(|extent| (extent.offset, extent.length))
            .collect::<Vec<_>>(),
        [(0, length)],
        "{case}"
    );
    file.assert_read_bytes(&[(0, length), (0, 1), (899, length)])
        .await;
    if append {
        assert_revision_reads(&file.at_revision(file.revision_no.0 - 1, &bytes)).await;
    }
    assert_revision_reads(&replaced).await;
}

/// Checks that a fold writes a chain whose pieces in the tail start at
/// offset 0, and whose longest layout is from the basis, to one object, in
/// each order of the fold and a base compaction that drops the basis's
/// layout and bytes row of the chain, with and without an append after the
/// second put (see [`assert_a_chain_put_again_folds_to_an_object`]).
#[tokio::test]
async fn a_fold_writes_a_chain_put_again_to_an_object() {
    for install in [
        CompactionInstall::BeforeTheFoldPublishes,
        CompactionInstall::AfterTheFoldPublishes,
    ] {
        for append in [false, true] {
            assert_a_chain_put_again_folds_to_an_object(install, append).await;
        }
    }
}

/// Returns the object keys of the extents of the greatest layout of
/// `file`'s chain.
async fn layout_object_keys(file: &RowsFile) -> BTreeSet<String> {
    let pool_id = pool_id(&file.store).await;
    file.greatest_layout()
        .await
        .extents
        .iter()
        .map(|extent| crate::storage::content_location::extent_object_key(&pool_id, extent))
        .collect()
}

/// Checks that an aged pool collection keeps every object that a layout
/// lists and deletes a download's object, which no layout lists, and that
/// every file reads its bytes afterwards. A fold writes a file whose two
/// inline writes pass the threshold to an object, a copy of a file in a
/// bytes row writes the row's bytes to an object that the copy's layout
/// lists, and a direct download of another file in a bytes row writes an
/// object of its own.
#[tokio::test]
async fn a_pool_collection_keeps_the_objects_that_layouts_list_and_deletes_a_downloads_object() {
    let mut namespace = Namespace::new().await;
    let half = filled(b'b', 40 * KIB);
    let big_bytes = [half.as_slice(), half.as_slice()].concat();
    let small_bytes = filled(b's', 900);
    let downloaded_bytes = filled(b'd', 500);
    namespace.put("big", &[("/big", &half)]).await;
    namespace.append("big-append", "/big", &half).await;
    namespace
        .put(
            "small",
            &[("/small", &small_bytes), ("/downloaded", &downloaded_bytes)],
        )
        .await;
    assert_eq!(namespace.fold().await.len(), 1, "the object of /big");
    namespace
        .commit("copy", vec![copy("/small", "/copy")], Vec::new())
        .await;
    namespace.fold().await;
    let big = namespace.file("/big", &big_bytes).await;
    let copied = namespace.file("/copy", &small_bytes).await;
    let downloaded = namespace.file("/downloaded", &downloaded_bytes).await;
    let mut listed = layout_object_keys(&big).await;
    listed.extend(layout_object_keys(&copied).await);
    assert_eq!(listed.len(), 2, "{listed:?}");
    let download = downloaded
        .engine()
        .direct_download_target(&downloaded.path, None, 0, &downloaded.context().await)
        .await
        .expect("download");
    let [range] = download.ranges.as_slice() else {
        panic!("expected one range, got {:?}", download.ranges);
    };
    let pool_id = pool_id(&namespace.store).await;
    let content_prefix = loonfs_objectstore::keys::content_prefix(&pool_id);
    let stored = || async {
        namespace
            .store
            .list_prefix(&content_prefix)
            .await
            .expect("list the content prefix")
            .into_iter()
            .collect::<BTreeSet<_>>()
    };
    let mut before = listed.clone();
    before.insert(range.object_key.clone());
    assert_eq!(stored().await, before);

    let aged = MetadataMapStore::aged(Arc::clone(&namespace.store), KeyPredicate::any());
    crate::test_support::pool_store(&aged, &pool_id)
        .gc(
            None,
            &WriterAt {
                now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
                ..namespace.context.clone()
            }
            .clock(),
        )
        .await
        .expect("collect the pool");
    assert_eq!(stored().await, listed);
    big.assert_read_bytes(&[(0, 80 * 1024), (40 * 1024 - 1, 40 * 1024 + 1)])
        .await;
    copied.assert_read_bytes(&[(0, 900)]).await;
    namespace
        .file("/small", &small_bytes)
        .await
        .assert_read_bytes(&[(0, 900)])
        .await;
    downloaded.assert_read_bytes(&[(0, 500)]).await;
}

/// Restores revision `restored` of `/f`, whose chain is the chain of
/// `chain`, and whose revisions' bytes are `revisions` in order, and checks
/// that the restore writes `cut`, the bytes of the chain's bytes rows below
/// the restored revision's end, to one object. Then appends to `/f`, folds,
/// and checks that the append starts a new chain, whose layout lists only
/// the base chain's objects and a row of the append, and that every
/// revision reads its bytes.
async fn assert_a_restore_cuts_a_row_and_an_append_starts_a_new_chain(
    namespace: &mut Namespace,
    chain: &RowsFile,
    revisions: &[Vec<u8>],
    restored: usize,
    cut: &[u8],
) {
    namespace.store.reset();
    namespace
        .commit(
            "restore",
            vec![restore("/f", u64::try_from(restored).expect("a revision"))],
            Vec::new(),
        )
        .await;
    let written = write_keys(&namespace.store.snapshot(), &KeyPredicate::content_blob());
    let [key] = written.as_slice() else {
        panic!("expected one content write, got {written:?}");
    };
    assert_eq!(
        namespace
            .store
            .get(key, None)
            .await
            .expect("get the object")
            .expect("the object")
            .as_ref(),
        cut
    );
    let restored_bytes = &revisions[restored - 1];
    namespace.append("append", "/f", b"?").await;
    namespace.fold().await;
    let grown_bytes = [restored_bytes.as_slice(), b"?"].concat();
    let grown = namespace.file("/f", &grown_bytes).await;
    assert_ne!(grown.content_ref.content_id, chain.content_ref.content_id);
    let layout = grown.greatest_layout().await;
    assert_eq!(layout.rows_bytes, 1);
    assert!(
        layout
            .extents
            .iter()
            .all(|extent| extent.content_id == chain.content_ref.content_id),
        "{layout:?}"
    );
    let size = grown_bytes.len() as u64;
    grown
        .assert_read_bytes(&[(0, size), (size - 2, size)])
        .await;
    let mut revision_bytes = revisions.to_vec();
    revision_bytes.push(restored_bytes.clone());
    for (index, bytes) in revision_bytes.iter().enumerate() {
        let revision_no = u64::try_from(index + 1).expect("a revision");
        assert_revision_reads(&chain.at_revision(revision_no, bytes)).await;
    }
}

/// Checks that a restore of a revision that ends inside a bytes row that a
/// fold wrote writes the row's bytes below that end to one object, and that
/// an append to the restored file starts a new chain, because the chain's
/// longest layout is longer than the restored revision. In the first case
/// the chain is one 150-byte row, which a put of 100 bytes and an append of
/// 50 before one fold make, and the restore cuts it at 100 bytes. In the
/// second case the chain is a 70 KiB object, which a fold writes because the
/// put passes the threshold, and then one 50-byte row of two appends, and
/// the restore cuts the row after its first 30 bytes.
#[tokio::test]
async fn a_restore_that_cuts_a_row_writes_an_object_and_an_append_to_it_starts_a_new_chain() {
    let bytes = |length: usize, byte: u8| filled(byte, length);

    let mut namespace = Namespace::new().await;
    let first = bytes(100, b'a');
    let second = [first.as_slice(), &bytes(50, b'b')].concat();
    namespace.put("put", &[("/f", &first)]).await;
    namespace.append("append-1", "/f", &second[100..]).await;
    namespace.fold().await;
    let chain = namespace.file("/f", &second).await;
    assert_eq!(chain_rows(&chain).await, (vec![(150, 150)], vec![(0, 150)]));
    assert_a_restore_cuts_a_row_and_an_append_starts_a_new_chain(
        &mut namespace,
        &chain,
        &[first.clone(), second],
        1,
        &first,
    )
    .await;

    let mut namespace = Namespace::new().await;
    let first = bytes(70 * KIB, b'o');
    let second = [first.as_slice(), &bytes(30, b'r')].concat();
    let third = [second.as_slice(), &bytes(20, b's')].concat();
    namespace.put("put", &[("/f", &first)]).await;
    assert_eq!(namespace.fold().await.len(), 1, "the 70 KiB object");
    namespace
        .append("append-1", "/f", &second[first.len()..])
        .await;
    namespace
        .append("append-2", "/f", &third[second.len()..])
        .await;
    namespace.fold().await;
    let chain = namespace.file("/f", &third).await;
    let length = u64::try_from(third.len()).expect("a small file");
    let object_length = u64::try_from(first.len()).expect("a small file");
    assert_eq!(
        chain_rows(&chain).await,
        (
            vec![(object_length, 0), (length, 50)],
            vec![(object_length, 50)]
        )
    );
    assert_a_restore_cuts_a_row_and_an_append_starts_a_new_chain(
        &mut namespace,
        &chain,
        &[first, second.clone(), third],
        2,
        &second[70 * KIB..],
    )
    .await;
}

/// Checks that a copy validated while a fold of the copied file's pieces
/// has written its segments, and committed before that fold publishes,
/// writes the pieces to an object whose layout has the size of the fold's
/// layout of rows alone. Once a fold adds the copy's layout to the basis,
/// that newer layout is the chain's greatest, and a base compaction of every
/// run drops the bytes row that the object stores, and both files read
/// their bytes before and after the compaction.
#[tokio::test]
async fn a_copy_committed_while_a_row_fold_publishes_gives_the_chain_its_newer_object_layout() {
    let mut namespace = Namespace::new().await;
    let bytes = filled(b'c', 900);
    namespace.put("put", &[("/f", &bytes)]).await;
    let namespace_id = namespace.namespace_id();
    let store = crate::test_support::namespace_store(Arc::clone(&namespace.store), &namespace_id);
    let position = namespace
        .engine
        .load_position_alone()
        .await
        .expect("the session's position");
    let clock = store.start_clock();
    let crate::FoldWriteOutcome::Written(writes) = store
        .write_fold_segments(&position, &clock)
        .await
        .expect("the fold's segments")
    else {
        panic!("the tail has a commit to fold");
    };
    namespace.store.reset();
    namespace
        .commit("copy", vec![copy("/f", "/copy")], Vec::new())
        .await;
    assert_eq!(
        write_keys(&namespace.store.snapshot(), &KeyPredicate::content_blob()).len(),
        1,
        "the copy's validation writes the pieces to an object"
    );
    {
        let lane = namespace.engine.publication_lane();
        let mut guard = lane.lock().await;
        let turn = guard.turn().expect("the session has its epoch");
        store
            .publish_fold_in_turn(turn, writes, &clock)
            .await
            .expect("publish the fold");
    }
    namespace.claim_again().await;
    let file = namespace.file("/f", &bytes).await;
    assert_eq!(
        bytes_rows(&file.chain_rows_by_layout_run().await),
        [(0, 900)]
    );
    namespace.fold().await;
    let layout = file.greatest_layout().await;
    assert_eq!(
        (
            layout.rows_bytes,
            layout
                .extents
                .iter()
                .map(|extent| extent.length)
                .collect::<Vec<_>>()
        ),
        (0, vec![900]),
        "the copy's layout of the same size is newer"
    );
    let copied = namespace.file("/copy", &bytes).await;
    for file in [&file, &copied] {
        file.assert_read_bytes(&[(0, 900), (899, 900)]).await;
    }
    let (_, runs) = file.layout_group_runs().await;
    file.compact_oldest_layout_runs(runs.len()).await;
    assert_eq!(bytes_rows(&file.chain_rows_by_layout_run().await), []);
    for file in [&file, &copied] {
        file.assert_read_bytes(&[(0, 900), (899, 900)]).await;
    }
}

/// Checks that a fold that fails at its manifest put after it wrote its
/// segments, including the bytes row of a small file, publishes nothing, and
/// that the same writer's retry of the fold publishes the file's one bytes
/// row, which every read then reads.
#[tokio::test]
async fn a_row_fold_that_fails_at_its_manifest_put_is_retried_by_the_same_writer() {
    use loonfs_test_support::stores::{FailStore, InjectedError, OperationSelector};
    let mut namespace = Namespace::new().await;
    let bytes = filled(b'r', 900);
    namespace.put("put", &[("/f", &bytes)]).await;
    let namespace_id = namespace.namespace_id();
    let position = namespace
        .engine
        .load_position_alone()
        .await
        .expect("the session's position");
    let lane = namespace.engine.publication_lane();
    let failing = FailStore::new(
        Arc::clone(&namespace.store),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::Put,
        InjectedError::PermissionDenied("manifest failure".to_owned()),
    );
    failing.fail_all();
    namespace.store.reset();
    let clock = || {
        crate::time::OperationClock::start(0, Arc::new(loonfs_types::StdMonotonicTimer::default()))
    };
    let failed = crate::test_support::namespace_store(&failing, &namespace_id)
        .fold_wal_tail_in_lane(&position, &lane, &clock())
        .await;
    assert!(failed.is_err(), "the manifest put fails");
    let operations = namespace.store.snapshot();
    assert!(!write_keys(&operations, &KeyPredicate::metadata_segment()).is_empty());
    assert_eq!(
        write_keys(&operations, &KeyPredicate::content_blob()),
        Vec::<String>::new()
    );
    assert_eq!(
        crate::test_support::namespace_store(&namespace.store, &namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest")
            .manifest(),
        *position.read_basis().basis.manifest(),
        "the failed fold publishes nothing"
    );
    let folded = crate::test_support::namespace_store(Arc::clone(&namespace.store), &namespace_id)
        .fold_wal_tail_in_lane(&position, &lane, &clock())
        .await
        .expect("retry the fold");
    assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
    namespace.claim_again().await;
    let file = namespace.file("/f", &bytes).await;
    assert_eq!(
        bytes_rows(&file.chain_rows_by_layout_run().await),
        [(0, 900)]
    );
    file.assert_reads(&[(0, 900), (450, 451)]).await;
}

/// Checks that a writer whose inline threshold is lower than the earlier
/// fold's writes a chain that the earlier fold stored in a 900-byte bytes
/// row to one object at its first fold of an append, because the chain's
/// rows and the append pass the lower threshold. The object stores the row's
/// bytes and the append, a base compaction of every run then drops the row,
/// and the file reads its bytes throughout.
#[tokio::test]
async fn a_writer_with_a_lower_threshold_writes_rows_that_an_earlier_fold_wrote_to_an_object() {
    let mut namespace = Namespace::new().await;
    let first = filled(b'l', 900);
    namespace.put("put", &[("/f", &first)]).await;
    namespace.fold().await;
    let chain = namespace.file("/f", &first).await;
    assert_eq!(chain_rows(&chain).await, (vec![(900, 900)], vec![(0, 900)]));

    namespace.claim_again().await;
    namespace.engine.namespace.inline_content_threshold_bytes = 500;
    namespace.append("append", "/f", b"0123456789").await;
    let written = namespace.fold().await;
    assert_eq!(written.len(), 1, "{written:?}");
    let bytes = [first.as_slice(), b"0123456789"].concat();
    let file = namespace.file("/f", &bytes).await;
    let layout = file.greatest_layout().await;
    assert_eq!(
        (
            layout.rows_bytes,
            layout
                .extents
                .iter()
                .map(|extent| extent.length)
                .collect::<Vec<_>>()
        ),
        (0, vec![910])
    );
    file.assert_read_bytes(&[(0, 910), (895, 905)]).await;
    let (_, runs) = file.layout_group_runs().await;
    file.compact_oldest_layout_runs(runs.len()).await;
    assert_eq!(bytes_rows(&file.chain_rows_by_layout_run().await), []);
    file.assert_read_bytes(&[(0, 910), (895, 905)]).await;
    assert_revision_reads(&chain.at_revision(1, &first)).await;
}

/// Checks a fold's row case and then its object case on a layout whose last
/// extent its layout row cuts. The layout row takes the first bytes of a
/// 150-byte span object whose later bytes are stale, as a layout row can
/// after a merge brings a reference shorter than the object, and the test
/// publishes it by hand, because a merge's layout becomes the chain's
/// greatest only after a base compaction drops a longer layout. The creator
/// appends 50 other bytes in place, which a fold at the default threshold
/// writes to a bytes row after the cut extent, and then appends enough bytes
/// to pass the threshold, which the next fold writes with the row's bytes to
/// one object after the cut extent. The cut extent keeps the length that
/// its layout row records, and every revision reads its bytes after each
/// fold.
#[tokio::test]
async fn a_fold_writes_a_row_and_then_an_object_after_a_last_own_extent_that_its_layout_row_cuts() {
    for (case, recorded) in [("pieces alone", 100), ("rows then a piece", 60)] {
        let bytes: Vec<u8> = (0..100_u8).collect();
        let file = rows_file(&bytes).await;
        let recorded_bytes = recorded as u64;
        let stale = vec![0xee; 150 - recorded];
        let object = file
            .span_object_of(&[&bytes[..recorded], &stale].concat(), 0, recorded_bytes)
            .await;
        let rows = if recorded < 100 {
            file.rows(recorded_bytes, &[])
        } else {
            Vec::new()
        };
        file.publish_runs(vec![[
            vec![file.layout(vec![object.clone()], 100 - recorded_bytes)],
            rows,
        ]
        .concat()])
            .await;
        let mut engine = file.commit_engine().await;
        let row_append = vec![0xaa; 50];
        let object_append: Vec<u8> = (0..THRESHOLD)
            .map(|index| u8::try_from(index % 251).expect("below 251"))
            .collect();
        let second = [bytes.as_slice(), &row_append].concat();
        let third = [second.as_slice(), &object_append].concat();
        let revisions = [bytes.clone(), second.clone(), third.clone()];
        let assert_revisions = async |count: usize| {
            for (index, revision_bytes) in revisions[..count].iter().enumerate() {
                let revision_no = u64::try_from(index + 1).expect("a revision");
                assert_revision_reads(&file.at_revision(revision_no, revision_bytes)).await;
            }
            let current = &revisions[count - 1];
            let size = current.len() as u64;
            file.at_revision(u64::try_from(count).expect("a revision"), current)
                .assert_read_bytes(&[
                    (0, size),
                    (recorded_bytes - 1, recorded_bytes + 1),
                    (99, 101),
                    (size - 1, size),
                ])
                .await;
        };

        publish(
            &mut engine,
            &crate::test_support::writer_at("writer", 1_000),
            request("append-1", vec![append(&file.path, &row_append)]),
        )
        .await
        .expect("append-1");
        file.store.reset();
        engine.fold().await.expect("fold the row");
        assert_eq!(
            write_keys(&file.store.snapshot(), &KeyPredicate::content_blob()),
            Vec::<String>::new(),
            "{case}: the fold writes a row"
        );
        let layout = file.greatest_layout().await;
        assert_eq!(
            (layout.extents.as_slice(), layout.rows_bytes),
            (std::slice::from_ref(&object), 150 - recorded_bytes),
            "{case}"
        );
        layout.validate(150).expect(case);
        assert_revisions(2).await;

        publish(
            &mut engine,
            &crate::test_support::writer_at("writer", 1_000),
            request("append-2", vec![append(&file.path, &object_append)]),
        )
        .await
        .expect("append-2");
        file.store.reset();
        engine.fold().await.expect("fold the object");
        let written = write_keys(&file.store.snapshot(), &KeyPredicate::content_blob());
        assert_eq!(written.len(), 1, "{case}: {written:?}");
        let layout = file.greatest_layout().await;
        let size = third.len() as u64;
        assert_eq!(layout.rows_bytes, 0, "{case}");
        assert_eq!(
            layout
                .extents
                .iter()
                .map(|extent| (extent.offset, extent.length, extent.object_bytes))
                .collect::<Vec<_>>(),
            [
                (0, recorded_bytes, 150),
                (0, size - recorded_bytes, size - recorded_bytes)
            ],
            "{case}"
        );
        layout.validate(size).expect(case);
        assert_eq!(
            file.store
                .get(&written[0], None)
                .await
                .expect("get the object")
                .expect("the object")
                .as_ref(),
            &third[recorded..],
            "{case}"
        );
        assert_revisions(3).await;
    }
}
