//! Reads of chains whose layouts end in a rows extent, from bytes rows that
//! the tests write through the segment writer and publish in a manifest.

use super::*;
use crate::storage::content_stream::StreamRange;
use crate::{NamespaceEngine, RuntimeReadContext};
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_types::format::manifest::{
    ChainBytesRecord, ContentLayoutRecord, MetadataRow, MetadataRowFamily, MetadataRunRef,
    MetadataSegmentRef, RunTier,
};
use loonfs_types::options::ReadRange;
use loonfs_types::{usize_from_u64, CommitSeq, ContentExtent, ContentLayout, RunNo};
use std::collections::BTreeSet;
use std::num::NonZeroU64;

mod writes;

/// A namespace whose file `path` a fold stored in one object, after a later
/// commit, so that a layout row of the file's chain at the head's sequence is
/// the chain's greatest layout.
struct RowsFile {
    /// The directory of the store, which every file of the store keeps.
    directory: Arc<tempfile::TempDir>,
    store: Arc<RecordingStore<LocalFsStore>>,
    namespace_id: NamespaceId,
    path: String,
    inode_id: InodeId,
    content_ref: ContentRef,
    bytes: Vec<u8>,
    /// The extent of the object that the fold wrote for the file.
    folded: ContentExtent,
    head_seq: CommitSeq,
}

/// Returns the file `/file-0` of a new namespace, which a fold stored in one
/// object.
async fn rows_file(bytes: &[u8]) -> RowsFile {
    let (directory, store, mut engine, context) = setup().await;
    RowsFile::folded(
        Arc::new(directory),
        store,
        &mut engine,
        &context,
        "file",
        bytes,
    )
    .await
}

impl RowsFile {
    /// Publishes `bytes` at `/{name}-0` and a later file in the namespace of
    /// `engine`, folds them, and returns the file.
    async fn folded(
        directory: Arc<tempfile::TempDir>,
        store: Arc<RecordingStore<LocalFsStore>>,
        engine: &mut RecordingEngine,
        context: &WriterAt,
        name: &str,
        bytes: &[u8],
    ) -> RowsFile {
        let namespace_id = engine.namespace.namespace_id.clone();
        let value = inline(Bytes::copy_from_slice(bytes));
        publish(engine, context, candidate(name, vec![value.clone()]))
            .await
            .expect("publish the file");
        publish(
            engine,
            context,
            candidate(
                &format!("{name}-later"),
                vec![inline(Bytes::from_static(b"later"))],
            ),
        )
        .await
        .expect("publish a later file");
        engine.fold().await.expect("fold");
        let content_ref = value.content_ref().clone();
        let layout =
            crate::test_support::content_layout(&store, &namespace_id, &content_ref.content_id)
                .await
                .expect("the fold writes a layout");
        let [folded] = <[ContentExtent; 1]>::try_from(layout.extents).expect("one folded object");
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let view = namespace.load_current_metadata_view().await.expect("view");
        let path = format!("/{name}-0");
        let inode_id = view
            .resolve_path(
                &path,
                AttributeInclusion::Omit,
                &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
            )
            .await
            .expect("entry")
            .inode_id;
        let head_seq = view.head().seq;
        drop(view);
        RowsFile {
            directory,
            store,
            namespace_id,
            path,
            inode_id,
            content_ref,
            bytes: bytes.to_vec(),
            folded,
            head_seq,
        }
    }

    /// Returns a layout row of the file's chain at the head's sequence.
    fn layout(&self, extents: Vec<ContentExtent>, rows_bytes: u64) -> MetadataRow {
        let layout = ContentLayout {
            creator_namespace_id: self.namespace_id.clone(),
            extents,
            rows_bytes,
        };
        MetadataRow::ContentLayout(ContentLayoutRecord {
            content_id: self.content_ref.content_id.clone(),
            committed_seq: self.head_seq,
            size_bytes: layout.size_bytes(),
            layout,
        })
    }

    /// Returns the folded object's extent cut to its first `length` bytes.
    fn object_prefix(&self, length: u64) -> ContentExtent {
        ContentExtent {
            length,
            ..self.folded.clone()
        }
    }

    /// Returns the file's bytes from offset `start` to offset `end`.
    fn part(&self, start: u64, end: u64) -> &[u8] {
        &self.bytes[usize_from_u64(start)..usize_from_u64(end)]
    }

    /// Returns a bytes row of the file's chain at `offset`.
    fn row(&self, offset: u64, bytes: &[u8]) -> MetadataRow {
        MetadataRow::ChainBytes(ChainBytesRecord {
            content_id: self.content_ref.content_id.clone(),
            offset,
            committed_seq: self.head_seq,
            bytes: bytes.to_vec(),
        })
    }

    /// Returns the bytes rows that store the file's bytes from `start` to
    /// its end, cut at each offset in `cuts`.
    fn rows(&self, start: u64, cuts: &[u64]) -> Vec<MetadataRow> {
        let mut bounds = vec![start];
        bounds.extend_from_slice(cuts);
        bounds.push(self.bytes.len() as u64);
        bounds
            .windows(2)
            .map(|pair| self.row(pair[0], self.part(pair[0], pair[1])))
            .collect()
    }

    /// Publishes the namespace's next manifest with one more delta run at
    /// the head's sequence for each of `runs`, written through the segment
    /// writer, and returns the bytes row segments that the runs list.
    async fn publish_runs(&self, runs: Vec<Vec<MetadataRow>>) -> Vec<MetadataSegmentRef> {
        let namespace = crate::test_support::namespace_store(&self.store, &self.namespace_id);
        let current = namespace
            .load_current_basis(crate::test_support::observed_now())
            .await
            .expect("the current manifest");
        let mut payload = current.manifest().payload().clone();
        for rows in runs {
            let segments = namespace
                .build_manifest_segments_from_rows(|family| {
                    // The rows are layout rows and bytes rows, and neither
                    // family's key prefix starts the other's.
                    let mut rows: Vec<_> = rows
                        .iter()
                        .filter(|row| row.row_key().starts_with(family.row_key_prefix()))
                        .cloned()
                        .collect();
                    rows.sort_by_key(|row| row.row_key_for_family(family));
                    rows
                })
                .await
                .expect("write the run's segments");
            payload.runs.push(MetadataRunRef {
                run_no: payload.next_run_no,
                run_seq: payload.head_seq,
                tier: RunTier::Delta,
                segments: crate::segment::runs::flatten_manifest_segments(segments),
            });
            payload.next_run_no = RunNo(payload.next_run_no.0 + 1);
        }
        let bytes_segments = payload
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .filter(|segment| segment.family == MetadataRowFamily::ChainBytes)
            .cloned()
            .collect();
        let outcome = namespace
            .publish_manifest_from(
                payload,
                crate::manifest::publish::AddedSegments::WrittenUnderClock,
                &namespace.start_clock(),
                Some(&current),
            )
            .await
            .expect("publish the runs");
        assert_matches!(
            outcome,
            crate::manifest::publish::ManifestPublicationOutcome::Published(_)
        );
        bytes_segments
    }

    fn fixture(&self) -> crate::test_support::NamespaceFixture<Arc<RecordingStore<LocalFsStore>>> {
        crate::test_support::NamespaceFixture::new(
            Arc::clone(&self.store),
            &self.namespace_id,
            &crate::test_support::writer_at("writer", 1_000),
        )
    }

    /// Forks the file's namespace as `target`, after a fold of its WAL tail.
    async fn fork(&self, target: &NamespaceId) {
        let fixture = self.fixture();
        fixture
            .engine()
            .fork_namespace(
                &crate::test_support::administrator(&fixture.engine()),
                fixture
                    .engine()
                    .find_fork_target(target)
                    .await
                    .expect("find the fork target"),
                &loonfs_test_support::test_actor(),
                fixture
                    .fold_before_fork()
                    .await
                    .expect("fold before the fork"),
            )
            .await
            .expect("fork");
    }

    /// Returns a commit engine of the file's namespace at the namespace's
    /// current manifest and WAL tail.
    async fn commit_engine(&self) -> RecordingEngine {
        commit_engine(&self.store, &self.namespace_id).await
    }

    fn engine(&self) -> crate::NamespaceReaderEngine<Arc<RecordingStore<LocalFsStore>>> {
        NamespaceEngine::reader(crate::test_support::namespace_store(
            Arc::clone(&self.store),
            &self.namespace_id,
        ))
    }

    async fn context(&self) -> RuntimeReadContext {
        crate::test_support::read_context(&self.store, &self.namespace_id).await
    }

    /// Reads the file's first revision whole in each way that returns file
    /// bytes, and returns each way's name and result.
    async fn read_whole(&self) -> Vec<(&'static str, Result<Vec<u8>>)> {
        let engine = self.engine();
        let context = self.context().await;
        let chunk_bytes = NonZeroU64::new(4).expect("chunk size");
        let whole = StreamRange::Whole { start_offset: 0 };
        vec![
            (
                "path",
                engine
                    .read_file(&self.path, &context, None)
                    .await
                    .map(|file| file.bytes),
            ),
            (
                "revision",
                engine
                    .read_file_revision(&self.path, RevisionNo(1), &context, None)
                    .await
                    .map(|file| file.bytes),
            ),
            (
                "inode",
                engine
                    .read_file_revision_by_inode(self.inode_id, RevisionNo(1), &context, None)
                    .await,
            ),
            (
                "stream",
                match engine
                    .read_file_stream(&self.path, &context, None, chunk_bytes, whole)
                    .await
                {
                    Ok(stream) => collect(stream).await,
                    Err(error) => Err(error),
                },
            ),
            (
                "inode_stream",
                match engine
                    .read_file_stream_by_inode(
                        self.inode_id,
                        Some(RevisionNo(1)),
                        &context,
                        chunk_bytes,
                        whole,
                    )
                    .await
                {
                    Ok(stream) => collect(stream).await,
                    Err(error) => Err(error),
                },
            ),
            (
                "reference",
                engine
                    .read_content_ref(&self.content_ref, u64::MAX, &context)
                    .await,
            ),
        ]
    }

    /// Reads `[start, end)` of the file through a ranged stream.
    async fn read_range(&self, start: u64, end: u64) -> Result<Vec<u8>> {
        let range = StreamRange::Range(ReadRange {
            start_offset: start,
            length: Some(NonZeroU64::new(end - start).expect("a nonempty range")),
        });
        let stream = self
            .engine()
            .read_file_stream(
                &self.path,
                &self.context().await,
                None,
                NonZeroU64::new(3).expect("chunk size"),
                range,
            )
            .await?;
        collect(stream).await
    }

    /// Checks that the chain's greatest layout has a rows extent, that every
    /// whole read returns the file's bytes, and that each of `ranges` reads
    /// its part of them.
    async fn assert_reads(&self, ranges: &[(u64, u64)]) {
        let layout = crate::test_support::content_layout(
            &self.store,
            &self.namespace_id,
            &self.content_ref.content_id,
        )
        .await
        .expect("a layout");
        assert!(layout.rows_bytes > 0, "{layout:?}");
        for (way, bytes) in self.read_whole().await {
            assert_eq!(bytes.expect(way), self.bytes, "{way}");
        }
        for &(start, end) in ranges {
            assert_eq!(
                self.read_range(start, end).await.expect("ranged read"),
                self.part(start, end),
                "range {start}..{end}"
            );
        }
    }
}

/// Returns a commit engine of `namespace_id` that has loaded the namespace's
/// current manifest and WAL tail as its writer position.
async fn commit_engine(
    store: &Arc<RecordingStore<LocalFsStore>>,
    namespace_id: &NamespaceId,
) -> RecordingEngine {
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(Arc::clone(store), namespace_id),
        WriterId::parse("writer").expect("writer"),
    );
    engine.load_position_alone().await.expect("acquire writer");
    engine
}

async fn collect(
    mut stream: crate::FileContentStream<Arc<RecordingStore<LocalFsStore>>>,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next_chunk().await? {
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Returns whether any request in `store` read a content object.
fn read_content(store: &RecordingStore<LocalFsStore>) -> bool {
    store
        .snapshot()
        .iter()
        .any(|operation| loonfs_objectstore::layout::content_id_of(operation.key()).is_some())
}

/// Checks that a file whose layout is one rows extent reads whole and by
/// range from its one bytes row, without a content request.
#[tokio::test]
async fn a_layout_of_rows_alone_reads_its_bytes_row() {
    let file = rows_file(b"a small file of rows").await;
    let size = file.bytes.len() as u64;
    file.publish_runs(vec![vec![
        file.layout(vec![], size),
        file.row(0, &file.bytes),
    ]])
    .await;
    file.store.reset();
    file.assert_reads(&[(0, size), (0, 5), (5, size), (size - 1, size)])
        .await;
    assert!(!read_content(&file.store), "{:?}", file.store.snapshot());
}

/// Checks that an object extent followed by a rows extent reads across the
/// boundary when the rows extent is one row, several rows in one run, or
/// rows in two runs.
#[tokio::test]
async fn an_object_extent_then_rows_reads_across_the_boundary() {
    for case in ["one row", "three rows", "two runs"] {
        let file = rows_file(b"object bytes, then rows bytes").await;
        let size = file.bytes.len() as u64;
        let layout = file.layout(vec![file.object_prefix(13)], size - 13);
        let runs = match case {
            "one row" => vec![[vec![layout], file.rows(13, &[])].concat()],
            "three rows" => vec![[vec![layout], file.rows(13, &[15, 22])].concat()],
            _ => {
                let mut rows = file.rows(13, &[15, 22]);
                let newer = rows.split_off(1);
                vec![[vec![layout], newer].concat(), rows]
            }
        };
        file.publish_runs(runs).await;
        file.assert_reads(&[(0, size), (10, 16), (12, 14), (14, 23), (13, size)])
            .await;
    }
}

/// Checks that a reference shorter than its chain's layout reads only the
/// part of the rows extent that it covers, ending inside a row.
#[tokio::test]
async fn a_shorter_reference_reads_part_of_a_row() {
    let file = rows_file(b"the reference ends inside a row").await;
    let size = file.bytes.len() as u64;
    let mut longer = file.bytes.clone();
    longer.extend_from_slice(b" that the layout covers");
    let layout = file.layout(vec![file.object_prefix(4)], longer.len() as u64 - 4);
    let rows = [(4, 20), (20, longer.len())]
        .map(|(start, end)| file.row(start as u64, &longer[start..end]));
    file.publish_runs(vec![[vec![layout], rows.to_vec()].concat()])
        .await;
    file.assert_reads(&[(0, size), (18, size), (size - 1, size)])
        .await;
}

/// Checks that a read never looks at a bytes row below the end of the
/// layout's extents, even one that extends past that end.
#[tokio::test]
async fn rows_below_the_extents_end_are_ignored() {
    let file = rows_file(b"rows below the extents are ignored").await;
    let size = file.bytes.len() as u64;
    let stale = file.row(0, &[b'x'; 20]);
    let mut run = vec![file.layout(vec![file.object_prefix(10)], size - 10), stale];
    run.extend(file.rows(10, &[]));
    file.publish_runs(vec![run]).await;
    file.assert_reads(&[(0, size), (5, 15)]).await;
}

/// Checks that the WAL tail's pieces follow a rows extent, and that a read
/// of the earlier revision stops at that revision's size.
#[tokio::test]
async fn tail_pieces_follow_a_rows_extent() {
    let file = rows_file(b"folded rows").await;
    let size = file.bytes.len() as u64;
    let layout = ContentLayout {
        creator_namespace_id: file.namespace_id.clone(),
        extents: vec![file.object_prefix(6)],
        rows_bytes: size - 6,
    };
    let rows = file.rows(6, &[8]);
    file.publish_runs(vec![[
        vec![file.layout(layout.extents.clone(), size - 6)],
        rows,
    ]
    .concat()])
        .await;
    let whole = [file.bytes.as_slice(), b" and a tail"].concat();
    let appended = commit_piece(
        &file.store,
        &file.namespace_id,
        (file.inode_id, RevisionNo(2)),
        &file.content_ref.content_id,
        &whole,
        file.bytes.len(),
        Some(layout),
    )
    .await;
    let engine = file.engine();
    let context = file.context().await;
    for (revision_no, expected) in [(1, &file.bytes), (2, &whole)] {
        assert_eq!(
            engine
                .read_file_revision_by_inode(file.inode_id, RevisionNo(revision_no), &context, None)
                .await
                .expect("revision read"),
            *expected,
            "revision {revision_no}"
        );
    }
    assert_eq!(
        engine
            .read_content_ref(&appended, u64::MAX, &context)
            .await
            .expect("reference read"),
        whole
    );
}

/// Checks that a ranged read that ends before the rows extent reads no
/// bytes row segment, and that a ranged read inside the rows extent does.
#[tokio::test]
async fn a_ranged_read_before_the_rows_extent_reads_no_bytes_row() {
    let file = rows_file(b"object bytes, then rows bytes").await;
    let size = file.bytes.len() as u64;
    let segments = file
        .publish_runs(vec![[
            vec![file.layout(vec![file.object_prefix(13)], size - 13)],
            file.rows(13, &[]),
        ]
        .concat()])
        .await;
    let bytes_keys: BTreeSet<_> = segments.iter().map(metadata_segment_object_key).collect();
    for (start, end, reads_rows) in [(0, 13, false), (2, 9, false), (12, 14, true)] {
        file.store.reset();
        assert_eq!(
            file.read_range(start, end).await.expect("ranged read"),
            file.part(start, end)
        );
        assert_eq!(
            file.store
                .snapshot()
                .iter()
                .any(|operation| bytes_keys.contains(operation.key())),
            reads_rows,
            "range {start}..{end}: {:?}",
            file.store.snapshot()
        );
    }
}

/// Checks that rows that don't start at the end of the extents, leave a
/// gap, overlap, or end before the reference are corruption that names the
/// chain and the offset, in every read of the file's bytes.
#[tokio::test]
async fn broken_rows_are_corruption_naming_the_content_and_offset() {
    let bytes = b"rows that break off";
    let size = bytes.len() as u64;
    for (case, rows, offset) in [
        ("no first row", vec![(9, size)], 8),
        ("gap", vec![(8, 11), (12, size)], 11),
        ("overlap", vec![(8, 11), (10, size)], 11),
        ("early end", vec![(8, 11), (11, 15)], 15),
        ("no rows", vec![], 8),
    ] {
        let file = rows_file(bytes).await;
        let mut run = vec![file.layout(vec![file.object_prefix(8)], size - 8)];
        run.extend(
            rows.iter()
                .map(|&(start, end)| file.row(start, file.part(start, end))),
        );
        file.publish_runs(vec![run]).await;
        let content_id = file.content_ref.content_id.to_string();
        for (way, result) in file.read_whole().await {
            let Err(CoreError::NamespaceCorrupt(message)) = result else {
                panic!("{case}: {way} should report corruption, got {result:?}");
            };
            assert!(
                message.contains(&content_id) && message.contains(&format!("offset {offset}")),
                "{case}: {way}: {message}"
            );
        }
    }
}

/// Checks that a snapshot and a fork read the rows extent from the runs
/// that they keep or inherited.
#[tokio::test]
async fn a_snapshot_and_a_fork_read_rows_they_keep() {
    let file = rows_file(b"rows that a fork inherits").await;
    let size = file.bytes.len() as u64;
    file.publish_runs(vec![[
        vec![file.layout(vec![file.object_prefix(3)], size - 3)],
        file.rows(3, &[11]),
    ]
    .concat()])
        .await;
    let snapshot = crate::manifest::tests::create_snapshot(&file.fixture())
        .await
        .expect("snapshot");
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
    let snapshot_context = RuntimeReadContext::at_snapshot(basis, live);
    assert_eq!(
        file.engine()
            .read_file(&file.path, &snapshot_context, None)
            .await
            .expect("snapshot read")
            .bytes,
        file.bytes
    );

    let target = NamespaceId::parse("rows-fork").expect("fork id");
    file.fork(&target).await;
    let inherited = crate::test_support::content_layout(
        Arc::clone(&file.store),
        &target,
        &file.content_ref.content_id,
    )
    .await
    .expect("an inherited layout");
    assert_eq!(inherited.rows_bytes, size - 3);
    let fork = NamespaceEngine::reader(crate::test_support::namespace_store(
        Arc::clone(&file.store),
        &target,
    ));
    let context = crate::test_support::read_context(Arc::clone(&file.store), &target).await;
    assert_eq!(
        fork.read_file(&file.path, &context, None)
            .await
            .expect("fork read")
            .bytes,
        file.bytes
    );
    assert_eq!(
        collect(
            fork.read_file_stream(
                &file.path,
                &context,
                None,
                NonZeroU64::new(5).expect("chunk size"),
                StreamRange::Range(ReadRange {
                    start_offset: 2,
                    length: NonZeroU64::new(10),
                }),
            )
            .await
            .expect("fork stream"),
        )
        .await
        .expect("fork range"),
        &file.bytes[2..12]
    );
}
