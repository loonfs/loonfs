//! Reads of chains whose layouts end in a rows extent. Most tests read
//! bytes rows that a real fold wrote. A test that needs a state no fold
//! writes, such as broken rows or an object extent that takes part of its
//! object before a rows extent, writes the rows through the segment writer
//! and publishes them in a manifest.

use super::*;
use crate::compaction::plan::{
    group_run_descriptors, BaseWindow, CompactionPlacement, MetadataCompactionSpec,
};
use crate::segment::runs::{runs_in_compaction_order, runs_newest_first, MetadataFamilyGroup};
use crate::storage::content_location::chain_object_key;
use crate::storage::content_stream::StreamRange;
use crate::{NamespaceEngine, RuntimeReadContext};
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_types::format::manifest::{
    lookup_keys, ChainBytesRecord, ContentLayoutRecord, MetadataRow, MetadataRowFamily,
    MetadataRunRef, MetadataSegmentRef, RunTier,
};
use loonfs_types::options::ReadRange;
use loonfs_types::{
    usize_from_u64, CommitSeq, ContentExtent, ContentLayout, ExtentObject, RunNo, SpanObjectId,
};
use std::collections::BTreeSet;
use std::num::NonZeroU64;

mod folds;
mod writes;

/// A namespace whose file `path` a fold stored in one object or in bytes
/// rows, after at least one later commit, so that a layout row of the file's
/// chain at the head's sequence is the chain's greatest layout.
struct RowsFile {
    /// The directory of the store, which every file of the store keeps.
    directory: Arc<tempfile::TempDir>,
    store: Arc<RecordingStore<LocalFsStore>>,
    namespace_id: NamespaceId,
    path: String,
    inode_id: InodeId,
    content_ref: ContentRef,
    bytes: Vec<u8>,
    /// The revision of the file whose reference is `content_ref`.
    revision_no: RevisionNo,
    /// The extent of the object that the fold wrote for the file, or `None`
    /// when the fold wrote the file to a bytes row.
    folded: Option<ContentExtent>,
    head_seq: CommitSeq,
}

/// Where the fold of a [`RowsFile`] writes the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FoldTo {
    /// One object, which a fold with an inline threshold of 0 writes, and
    /// which the tests' hand-built layouts take bytes from.
    Object,
    /// One bytes row, which a fold at the default inline threshold writes.
    Rows,
}

/// Returns the file `/file-0` of a new namespace, which a fold stored in one
/// object.
async fn rows_file(bytes: &[u8]) -> RowsFile {
    new_file(bytes, FoldTo::Object).await
}

/// Returns the file `/file-0` of a new namespace, which a fold stored in one
/// bytes row with a layout of one rows extent.
async fn folded_rows_file(bytes: &[u8]) -> RowsFile {
    new_file(bytes, FoldTo::Rows).await
}

/// Returns the file `/file-0` of a new namespace, which a fold stored where
/// `fold_to` says.
async fn new_file(bytes: &[u8], fold_to: FoldTo) -> RowsFile {
    let (directory, store, mut engine, context) = setup().await;
    RowsFile::folded(
        Arc::new(directory),
        store,
        &mut engine,
        &context,
        ("file", bytes),
        fold_to,
    )
    .await
}

/// Returns the file `/file-0` of a new namespace whose bytes real folds
/// wrote: for a `split` of 0, one fold of the file to one bytes row, and
/// otherwise a fold of the first `split` bytes to an object and a fold of an
/// append of the rest to one bytes row. Returns the file at its newest
/// revision and the chain's greatest layout.
async fn split_file(bytes: &[u8], split: u64) -> (RowsFile, ContentLayout) {
    let file = if split == 0 {
        folded_rows_file(bytes).await
    } else {
        let start = usize_from_u64(split);
        rows_file(&bytes[..start])
            .await
            .append_and_fold("rest", &bytes[start..], FoldTo::Rows)
            .await
    };
    let layout = file.greatest_layout().await;
    assert_eq!(layout.rows_bytes, bytes.len() as u64 - split, "{layout:?}");
    (file, layout)
}

impl RowsFile {
    /// Publishes `bytes` at `/{name}-0` and one later file in the namespace
    /// of `engine`, folds them to where `fold_to` says, and returns the file.
    /// The later file's commit lets a test write layouts of the file's chain
    /// at the head's sequence, above the file's commit.
    async fn folded(
        directory: Arc<tempfile::TempDir>,
        store: Arc<RecordingStore<LocalFsStore>>,
        engine: &mut RecordingEngine,
        context: &WriterAt,
        (name, bytes): (&str, &[u8]),
        fold_to: FoldTo,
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
        match fold_to {
            FoldTo::Object => drop(fold_to_objects(engine).await),
            FoldTo::Rows => drop(engine.fold().await.expect("fold")),
        }
        let content_ref = value.content_ref().clone();
        let layout =
            crate::test_support::content_layout(&store, &namespace_id, &content_ref.content_id)
                .await
                .expect("the fold writes a layout");
        let folded = match fold_to {
            FoldTo::Object => {
                let [folded] =
                    <[ContentExtent; 1]>::try_from(layout.extents).expect("one folded object");
                Some(folded)
            }
            FoldTo::Rows => {
                assert_eq!(
                    (layout.extents.as_slice(), layout.rows_bytes),
                    (&[][..], bytes.len() as u64),
                    "the fold writes one rows extent"
                );
                None
            }
        };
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
            revision_no: RevisionNo(1),
            folded,
            head_seq,
        }
    }

    /// Returns a layout row of the file's chain at the head's sequence.
    fn layout(&self, extents: Vec<ContentExtent>, rows_bytes: u64) -> MetadataRow {
        self.layout_at(self.head_seq, extents, rows_bytes)
    }

    /// Returns a layout row of the file's chain at `committed_seq`.
    fn layout_at(
        &self,
        committed_seq: CommitSeq,
        extents: Vec<ContentExtent>,
        rows_bytes: u64,
    ) -> MetadataRow {
        let layout = ContentLayout {
            creator_namespace_id: self.namespace_id.clone(),
            extents,
            rows_bytes,
        };
        MetadataRow::ContentLayout(ContentLayoutRecord {
            content_id: self.content_ref.content_id.clone(),
            committed_seq,
            size_bytes: layout.size_bytes(),
            layout,
        })
    }

    /// Returns the extent of the object that the fold wrote for the file.
    fn folded_object(&self) -> &ContentExtent {
        self.folded
            .as_ref()
            .expect("the fold wrote the file to an object")
    }

    /// Returns the folded object's extent cut to its first `length` bytes.
    fn object_prefix(&self, length: u64) -> ContentExtent {
        ContentExtent {
            length,
            ..self.folded_object().clone()
        }
    }

    /// Appends `appended` to the file's revision in a new commit, folds the
    /// namespace's tail to where `fold_to` says, and returns the file at the
    /// new revision.
    async fn append_and_fold(&self, commit_id: &str, appended: &[u8], fold_to: FoldTo) -> RowsFile {
        let mut engine = self.commit_engine().await;
        publish(
            &mut engine,
            &crate::test_support::writer_at("writer", 1_000),
            request(commit_id, vec![append(&self.path, appended)]),
        )
        .await
        .expect(commit_id);
        match fold_to {
            FoldTo::Object => drop(fold_to_objects(&mut engine).await),
            FoldTo::Rows => drop(engine.fold().await.expect("fold")),
        }
        self.at_revision(
            self.revision_no.0 + 1,
            &[self.bytes.as_slice(), appended].concat(),
        )
    }

    /// Returns the same file at revision `revision_no`, whose bytes are
    /// `bytes`, of the same chain.
    fn at_revision(&self, revision_no: u64, bytes: &[u8]) -> RowsFile {
        RowsFile {
            directory: Arc::clone(&self.directory),
            store: Arc::clone(&self.store),
            namespace_id: self.namespace_id.clone(),
            path: self.path.clone(),
            inode_id: self.inode_id,
            content_ref: ContentRef::blob_v1(
                self.content_ref.content_id.clone(),
                bytes,
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            ),
            bytes: bytes.to_vec(),
            revision_no: RevisionNo(revision_no),
            folded: self.folded.clone(),
            head_seq: self.head_seq,
        }
    }

    /// Returns the file's bytes from offset `start` to offset `end`.
    fn part(&self, start: u64, end: u64) -> &[u8] {
        &self.bytes[usize_from_u64(start)..usize_from_u64(end)]
    }

    /// Returns a bytes row of the file's chain at `offset`, at the head's
    /// sequence.
    fn row(&self, offset: u64, bytes: &[u8]) -> MetadataRow {
        self.row_at(self.head_seq, offset, bytes)
    }

    /// Returns a bytes row of the file's chain at `offset`, at
    /// `committed_seq`.
    fn row_at(&self, committed_seq: CommitSeq, offset: u64, bytes: &[u8]) -> MetadataRow {
        MetadataRow::ChainBytes(ChainBytesRecord {
            content_id: self.content_ref.content_id.clone(),
            offset,
            committed_seq,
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

    /// Publishes the namespace's next manifest with one more delta run for
    /// each of `runs`, written through the segment writer, at the newest
    /// sequence of the run's rows. Returns the bytes row segments that the
    /// manifest lists.
    async fn publish_runs(&self, runs: Vec<Vec<MetadataRow>>) -> Vec<MetadataSegmentRef> {
        let mut written = Vec::new();
        for rows in runs {
            let run_seq = rows
                .iter()
                .map(crate::segment::row::manifest_row_commit_seq)
                .max()
                .expect("a run has rows");
            written.push((run_seq, self.write_run(&rows).await));
        }
        self.publish_segment_runs(written, |_| false).await
    }

    /// Writes `rows` through the segment writer and returns the segments of
    /// one run.
    async fn write_run(&self, rows: &[MetadataRow]) -> Vec<MetadataSegmentRef> {
        let segments = crate::test_support::namespace_store(&self.store, &self.namespace_id)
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
        crate::segment::runs::flatten_manifest_segments(segments)
    }

    /// Writes a bytes row segment that stores each of `entries` under its
    /// key, which need not be the row's own key.
    async fn write_bytes_segment(&self, entries: &[(String, MetadataRow)]) -> MetadataSegmentRef {
        let family = MetadataRowFamily::ChainBytes;
        let mut builder = loonfs_types::format::segment_blocks::SegmentBlocksBuilder::new(
            std::num::NonZeroUsize::new(4096).expect("block size"),
        );
        for (key, row) in entries {
            builder
                .push(
                    key,
                    &lookup_keys::chain_bytes_probe(&self.content_ref.content_id),
                    row,
                )
                .expect("encode the row");
        }
        crate::test_support::namespace_store(&self.store, &self.namespace_id)
            .write_manifest_segment(family, builder.build().expect("finish the segment"))
            .await
            .expect("write the segment")
    }

    /// Publishes the namespace's next manifest without the runs for which
    /// `drop_run` returns true, and with one more delta run for each of
    /// `runs`, at the run's sequence. Returns the bytes row segments of the
    /// manifest.
    async fn publish_segment_runs(
        &self,
        runs: Vec<(CommitSeq, Vec<MetadataSegmentRef>)>,
        drop_run: impl Fn(&MetadataRunRef) -> bool,
    ) -> Vec<MetadataSegmentRef> {
        let namespace = crate::test_support::namespace_store(&self.store, &self.namespace_id);
        let current = namespace
            .load_current_basis(crate::test_support::observed_now())
            .await
            .expect("the current manifest");
        let mut payload = current.manifest().payload().clone();
        payload.runs.retain(|run| !drop_run(run));
        for (run_seq, mut segments) in runs {
            segments.sort_by_key(|segment| segment.family);
            payload.runs.push(MetadataRunRef {
                run_no: payload.next_run_no,
                run_seq,
                tier: RunTier::Delta,
                segments,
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

    /// Publishes a file `/{id}-0` through a new writer, folds it to an
    /// object, and returns the head's sequence after the fold.
    async fn commit_and_fold(&self, id: &str) -> CommitSeq {
        let context = crate::test_support::writer_at("writer", 2_000);
        let mut engine = NamespaceCommitEngine::new(
            crate::test_support::namespace_store(Arc::clone(&self.store), &self.namespace_id),
            context.writer_id.clone(),
        );
        engine.load_position_alone().await.expect("acquire writer");
        publish(
            &mut engine,
            &context,
            candidate(id, vec![inline(Bytes::from_static(b"another"))]),
        )
        .await
        .expect("publish another file");
        fold_to_objects(&mut engine).await;
        crate::test_support::namespace_store(&self.store, &self.namespace_id)
            .load_current_metadata_view()
            .await
            .expect("view")
            .head()
            .seq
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

    /// Reads the file's revision whole in each way that returns file bytes,
    /// and returns each way's name and result. The ways that read the path's
    /// current revision expect it to be the file's revision.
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
                    .read_file_revision(&self.path, self.revision_no, &context, None)
                    .await
                    .map(|file| file.bytes),
            ),
            (
                "inode",
                engine
                    .read_file_revision_by_inode(self.inode_id, self.revision_no, &context, None)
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
                        Some(self.revision_no),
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
        let layout = self.greatest_layout().await;
        assert!(layout.rows_bytes > 0, "{layout:?}");
        self.assert_read_bytes(ranges).await;
    }

    /// Returns the chain's greatest layout in the current manifest.
    async fn greatest_layout(&self) -> ContentLayout {
        crate::test_support::content_layout(
            &self.store,
            &self.namespace_id,
            &self.content_ref.content_id,
        )
        .await
        .expect("a layout")
    }

    /// Checks that every whole read returns the file's bytes, and that each
    /// of `ranges` reads its part of them.
    async fn assert_read_bytes(&self, ranges: &[(u64, u64)]) {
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

/// Returns the offset and the length of each bytes row in `runs`, in run
/// order.
fn bytes_rows(runs: &[(RunTier, Vec<MetadataRow>)]) -> Vec<(u64, usize)> {
    runs.iter()
        .flat_map(|(_, rows)| rows)
        .filter_map(|row| match row {
            MetadataRow::ChainBytes(row) => Some((row.offset, row.bytes.len())),
            _ => None,
        })
        .collect()
}

/// Returns whether any request in `store` read a content object.
fn read_content(store: &RecordingStore<LocalFsStore>) -> bool {
    store
        .snapshot()
        .iter()
        .any(|operation| loonfs_objectstore::layout::content_id_of(operation.key()).is_some())
}

/// Checks that a file that a fold wrote to one bytes row, with a layout of
/// one rows extent, reads whole and by range from that row, without a
/// content request.
#[tokio::test]
async fn a_layout_of_rows_alone_reads_its_bytes_row() {
    let file = folded_rows_file(b"a small file of rows").await;
    let size = file.bytes.len() as u64;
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
/// of an earlier revision stops at that revision's size. A fold writes the
/// file to an object, and two later folds each write an append to a bytes
/// row. The pieces are the creator's append to the chain's newest revision,
/// whose commit has no layout, because a commit's layout never has a rows
/// extent.
#[tokio::test]
async fn tail_pieces_follow_a_rows_extent() {
    let first = rows_file(b"folded").await;
    let file = first
        .append_and_fold("first-row", b" r", FoldTo::Rows)
        .await
        .append_and_fold("second-row", b"ows", FoldTo::Rows)
        .await;
    let layout = file.greatest_layout().await;
    assert_eq!(
        (layout.extents.len(), layout.rows_bytes),
        (1, 5),
        "{layout:?}"
    );
    let whole = [file.bytes.as_slice(), b" and a tail"].concat();
    publish(
        &mut file.commit_engine().await,
        &crate::test_support::writer_at("writer", 1_000),
        request("append", vec![append(&file.path, b" and a tail")]),
    )
    .await
    .expect("append");
    let appended = ContentRef::blob_v1(
        file.content_ref.content_id.clone(),
        &whole,
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let engine = file.engine();
    let context = file.context().await;
    for (revision_no, expected) in [(1, &first.bytes), (3, &file.bytes), (4, &whole)] {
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

/// Checks that a fork reads the rows extent from the runs it inherited, and
/// that a snapshot reads it from the runs it keeps after the live manifest
/// stops reading those rows: the live manifest drops the rows' run and its
/// greatest layout stores the file in an object.
#[tokio::test]
async fn a_snapshot_and_a_fork_read_rows_they_keep() {
    let file = rows_file(b"rows that a fork inherits").await;
    let size = file.bytes.len() as u64;
    let snapshot_segments = file
        .publish_runs(vec![[
            vec![file.layout(vec![file.object_prefix(3)], size - 3)],
            file.rows(3, &[11]),
        ]
        .concat()])
        .await;
    let snapshot_keys: BTreeSet<_> = snapshot_segments
        .iter()
        .map(metadata_segment_object_key)
        .collect();
    assert!(!snapshot_keys.is_empty());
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

    // The live manifest drops the run of the rows and gains a newer layout
    // that stores the whole file in the folded object.
    let head_seq = file.commit_and_fold("again").await;
    assert!(head_seq > file.head_seq);
    let object_run = file
        .write_run(&[file.layout_at(head_seq, vec![file.object_prefix(size)], 0)])
        .await;
    let live_segments = file
        .publish_segment_runs(vec![(head_seq, object_run)], |run| {
            run.segments
                .iter()
                .any(|segment| snapshot_keys.contains(&metadata_segment_object_key(segment)))
        })
        .await;
    assert!(
        live_segments.is_empty(),
        "the live manifest has no bytes row segment: {live_segments:?}"
    );
    let live_layout = crate::test_support::content_layout(
        &file.store,
        &file.namespace_id,
        &file.content_ref.content_id,
    )
    .await
    .expect("a live layout");
    assert_eq!(live_layout.rows_bytes, 0, "{live_layout:?}");
    file.store.reset();
    assert_eq!(
        file.engine()
            .read_file(&file.path, &file.context().await, None)
            .await
            .expect("live read")
            .bytes,
        file.bytes
    );
    assert!(
        !file
            .store
            .snapshot()
            .iter()
            .any(|operation| snapshot_keys.contains(operation.key())),
        "the live read reads no bytes row segment"
    );

    file.store.reset();
    assert_eq!(read_snapshot().await, file.bytes);
    let fetched: BTreeSet<_> = file
        .store
        .snapshot()
        .iter()
        .map(|operation| operation.key().to_owned())
        .collect();
    assert!(
        snapshot_keys.is_subset(&fetched),
        "the snapshot read fetches its bytes row segments: {fetched:?}"
    );
}

/// Checks that a cold ranged read of the last byte of a rows extent reads
/// every row before it, from the start of the rows extent, and fetches the
/// segment of each run that holds one of those rows.
#[tokio::test]
async fn a_read_of_the_last_byte_scans_every_row_from_the_extents_end() {
    let file = rows_file(b"rows in three separate runs").await;
    let size = file.bytes.len() as u64;
    let rows = file.rows(4, &[10, 18]);
    let mut runs = vec![vec![file.layout(vec![file.object_prefix(4)], size - 4)]];
    runs.extend(rows.into_iter().map(|row| vec![row]));
    let segments = file.publish_runs(runs).await;
    let bytes_keys: BTreeSet<_> = segments.iter().map(metadata_segment_object_key).collect();
    assert_eq!(bytes_keys.len(), 3, "one bytes row segment per run");

    file.store.reset();
    assert_eq!(
        file.read_range(size - 1, size).await.expect("ranged read"),
        file.part(size - 1, size)
    );
    let fetched: BTreeSet<_> = file
        .store
        .snapshot()
        .iter()
        .map(|operation| operation.key().to_owned())
        .filter(|key| bytes_keys.contains(key))
        .collect();
    assert_eq!(fetched, bytes_keys);
    assert!(!read_content(&file.store), "the range is all in rows");
}

/// Checks that a row whose offset and length end past the largest offset is
/// corruption that names the chain and the row's offset.
#[tokio::test]
async fn a_row_that_ends_past_the_largest_offset_is_corruption() {
    let file = rows_file(b"a row near the largest offset").await;
    let offset = u64::MAX - 2;
    file.publish_runs(vec![vec![file.row(offset, b"five!")]])
        .await;
    let namespace = crate::test_support::namespace_store(&file.store, &file.namespace_id);
    let manifest_no = namespace
        .load_current_manifest()
        .await
        .expect("the current manifest")
        .manifest()
        .manifest_no;
    let segments = crate::manifest::load::load_manifest_segments_for_inspection(
        &*file.store,
        None,
        &file.namespace_id,
        &manifest_no,
    )
    .await
    .expect("the manifest's segments");
    let mut location = crate::storage::content_location::ContentLocation::rows_only(
        file.content_ref.content_id.clone(),
        offset,
        u64::MAX,
    );
    let Err(CoreError::NamespaceCorrupt(message)) =
        location.load_rows(&segments, offset + 1, u64::MAX).await
    else {
        panic!("a row past the largest offset is corruption");
    };
    assert!(
        message.contains(&file.content_ref.content_id.to_string())
            && message.contains(&format!("offset {offset}")),
        "{message}"
    );
}

/// Checks that a bytes row stored under the key of another offset, or a row
/// of another kind stored under a bytes row key, is corruption that names
/// the stored key.
#[tokio::test]
async fn a_row_that_disagrees_with_its_key_is_corruption() {
    let bytes = b"rows stored under the wrong key";
    let size = bytes.len() as u64;
    for (case, detail) in [("offset", "at offset 1"), ("kind", "foreign row")] {
        let file = rows_file(bytes).await;
        let key = lookup_keys::chain_bytes_row_key(&file.content_ref.content_id, 0);
        let stored = match case {
            "offset" => file.row(1, file.part(0, size)),
            _ => file.layout(vec![], size),
        };
        let layout_run = file.write_run(&[file.layout(vec![], size)]).await;
        let bytes_segment = file.write_bytes_segment(&[(key.clone(), stored)]).await;
        file.publish_segment_runs(
            vec![(file.head_seq, [layout_run, vec![bytes_segment]].concat())],
            |_| false,
        )
        .await;
        for (way, result) in file.read_whole().await {
            let Err(CoreError::NamespaceCorrupt(message)) = result else {
                panic!("{case}: {way} should report corruption, got {result:?}");
            };
            assert!(
                message.contains(&key) && message.contains(detail),
                "{case}: {way}: {message}"
            );
        }
    }
}

/// Checks that a whole read, and a stream read to its end, of a rows extent
/// whose row block is valid but whose bytes differ from the reference's
/// fail the reference's checksum.
#[tokio::test]
async fn changed_row_bytes_fail_the_reference_checksum() {
    let file = rows_file(b"one byte of these rows changes").await;
    let size = file.bytes.len() as u64;
    let mut changed = file.part(5, size).to_vec();
    changed[3] ^= 0xff;
    file.publish_runs(vec![vec![
        file.layout(vec![file.object_prefix(5)], size - 5),
        file.row(5, &changed),
    ]])
    .await;
    for (way, result) in file.read_whole().await {
        let error = result.expect_err(way);
        assert!(
            error.to_string().to_lowercase().contains("checksum"),
            "{way}: {error}"
        );
    }
}

impl RowsFile {
    /// Returns the current manifest's runs that store rows of the layouts
    /// group, in compaction order.
    async fn layout_group_runs(
        &self,
    ) -> (
        crate::control::LoadedManifest,
        Vec<crate::segment::runs::MetadataRunManifest>,
    ) {
        let current = crate::test_support::namespace_store(&self.store, &self.namespace_id)
            .load_current_manifest()
            .await
            .expect("the current manifest");
        let all_runs = runs_newest_first(current.payload());
        let runs = runs_in_compaction_order(
            all_runs
                .iter()
                .filter(|run| group_run_descriptors(run, LAYOUTS).next().is_some())
                .collect(),
        )
        .into_iter()
        .cloned()
        .collect();
        (current, runs)
    }

    /// Runs and installs a base compaction of the layouts group's
    /// `window_runs` oldest runs in compaction order, through the real
    /// compaction and install.
    async fn compact_oldest_layout_runs(&self, window_runs: usize) {
        crate::manifest::tests::publish_planned_compaction(
            self.store.as_ref(),
            &self.namespace_id,
            crate::segment::runs::MetadataRunPolicy::default(),
            &self.oldest_layout_runs_spec(window_runs).await,
        )
        .await;
    }

    /// Builds the base compaction of [`Self::compact_oldest_layout_runs`]
    /// from the current manifest, without installing it.
    async fn build_oldest_layout_runs(
        &self,
        window_runs: usize,
    ) -> (crate::CompactionBuild, crate::CompactionBuildReport) {
        crate::manifest::tests::build_planned_compaction(
            self.store.as_ref(),
            &self.namespace_id,
            crate::segment::runs::MetadataRunPolicy::default(),
            &self.oldest_layout_runs_spec(window_runs).await,
        )
        .await
    }

    /// Plans a base compaction of the layouts group's `window_runs` oldest
    /// runs in compaction order, from the current manifest.
    async fn oldest_layout_runs_spec(&self, window_runs: usize) -> MetadataCompactionSpec {
        let (current, runs) = self.layout_group_runs().await;
        let payload = current.payload();
        let window = &runs[..window_runs];
        MetadataCompactionSpec::new(
            LAYOUTS,
            window.iter().map(|run| run.run_no).collect(),
            window
                .iter()
                .flat_map(|run| group_run_descriptors(run, LAYOUTS))
                .map(|segment| segment.row_count)
                .sum(),
            CompactionPlacement::Base {
                output_seq: payload.head_seq,
                window: if window_runs == runs.len() {
                    BaseWindow::EveryRun
                } else {
                    BaseWindow::OldestRuns
                },
            },
            payload.retention_floor_seq,
        )
    }

    /// Returns the tier of each run of the layouts group, in compaction
    /// order, with the rows of the file's chain that the run stores.
    async fn chain_rows_by_layout_run(&self) -> Vec<(RunTier, Vec<MetadataRow>)> {
        let store = self.store.inner();
        let (_, runs) = self.layout_group_runs().await;
        let mut by_run = Vec::new();
        for run in &runs {
            let mut rows = Vec::new();
            for descriptor in group_run_descriptors(run, LAYOUTS) {
                let (index, _) =
                    crate::segment::index_block_load::load_segment_index_for_compaction(
                        store, descriptor,
                    )
                    .await
                    .expect("index");
                let blocks = crate::segment::data_block_load::load_segment_data_block_span(
                    store, None, None, descriptor, &index,
                )
                .await
                .expect("blocks");
                rows.extend(
                    blocks
                        .iter()
                        .flat_map(|block| block.rows.iter())
                        .filter(|row| match row {
                            MetadataRow::ContentLayout(layout) => {
                                layout.content_id == self.content_ref.content_id
                            }
                            MetadataRow::ChainBytes(bytes) => {
                                bytes.content_id == self.content_ref.content_id
                            }
                            _ => false,
                        })
                        .cloned(),
                );
            }
            by_run.push((run.tier, rows));
        }
        by_run
    }

    /// Writes `object_bytes` to a new span object of the file's chain, and
    /// returns an extent that takes `length` bytes of it from `offset`.
    async fn span_object_of(&self, object_bytes: &[u8], offset: u64, length: u64) -> ContentExtent {
        let object = ExtentObject::Span {
            object_id: SpanObjectId::generate(),
        };
        let key = chain_object_key(
            &pool_id(&self.store).await,
            &self.content_ref.content_id,
            &object,
        );
        let written = self
            .store
            .inner()
            .put_immutable_verified(&key, Bytes::copy_from_slice(object_bytes))
            .await
            .expect("write the span object");
        ContentExtent {
            content_id: self.content_ref.content_id.clone(),
            object,
            object_bytes: object_bytes.len() as u64,
            object_checksum: written.checksum.expect("the store records a checksum"),
            offset,
            length,
        }
    }
}

const LAYOUTS: MetadataFamilyGroup = MetadataFamilyGroup::ContentLayouts;

/// Checks that reads of a chain stay correct across the compactions that
/// drop its bytes rows. A fold writes the file's first 9 bytes to a bytes
/// row, and a later fold writes an append of the rest to a second row. A
/// base compaction of every run keeps both rows, because the chain's longest
/// layout is rows alone, and a fresh reader then reads across the row
/// boundary from the compacted run. A copy by a writer with a threshold of
/// 0 then writes the rows extent's bytes to one span object, whose layout
/// becomes the chain's greatest, and
/// after a fold a base compaction of every run drops the rows and keeps
/// that layout. The first revision, a shorter reference to the chain, reads
/// correctly at every step too.
#[tokio::test]
async fn reads_stay_correct_while_compactions_drop_the_rows_an_object_stores() {
    let bytes = b"rows that an object stores later";
    let cut = 9;
    let first = folded_rows_file(&bytes[..9]).await;
    let file = first
        .append_and_fold("rest", &bytes[9..], FoldTo::Rows)
        .await;
    let size = bytes.len() as u64;
    let ranges = [
        (0, size),
        (0, cut),
        (cut - 2, cut + 3),
        (cut, size),
        (size - 1, size),
    ];
    let assert_shorter_reads = async || {
        let read = first
            .engine()
            .read_content_ref(&first.content_ref, u64::MAX, &first.context().await)
            .await
            .expect("read the shorter reference");
        assert_eq!(read, first.bytes);
    };
    let compact_every_run = async || {
        let (_, runs) = file.layout_group_runs().await;
        file.compact_oldest_layout_runs(runs.len()).await;
    };

    let folded = file.chain_rows_by_layout_run().await;
    assert!(folded.len() >= 2, "each fold writes a run: {folded:?}");
    assert_eq!(bytes_rows(&folded), [(0, 9), (cut, bytes.len() - 9)]);
    file.store.reset();
    file.assert_reads(&ranges).await;
    assert_shorter_reads().await;
    assert!(!read_content(&file.store), "the rows serve every read");

    compact_every_run().await;
    let compacted = file.chain_rows_by_layout_run().await;
    assert_eq!(
        compacted.iter().map(|(tier, _)| *tier).collect::<Vec<_>>(),
        [RunTier::Base]
    );
    assert_eq!(
        bytes_rows(&compacted),
        [(0, 9), (cut, bytes.len() - 9)],
        "the longest layout stores every byte in rows"
    );
    // Each read builds a new reader, so it reads the compacted run cold.
    file.store.reset();
    file.assert_reads(&ranges).await;
    assert_shorter_reads().await;
    assert!(!read_content(&file.store), "the rows serve every read");

    let mut engine = file.commit_engine().await;
    // A threshold of 0 makes the copy keep the chain and write the rows'
    // bytes to an object, which the fold then adds to the basis.
    engine.namespace.inline_content_threshold_bytes = 0;
    publish(
        &mut engine,
        &crate::test_support::writer_at("writer", 1_000),
        request("copy", vec![copy(&file.path, "/copy")]),
    )
    .await
    .expect("copy");
    engine.fold().await.expect("fold the copy");
    let check_object_reads = async || {
        assert_eq!(file.greatest_layout().await.rows_bytes, 0);
        file.store.reset();
        file.assert_read_bytes(&ranges).await;
        assert_shorter_reads().await;
        assert!(read_content(&file.store), "the object serves every read");
    };
    check_object_reads().await;

    compact_every_run().await;
    let compacted = file.chain_rows_by_layout_run().await;
    assert_eq!(bytes_rows(&compacted), [], "{compacted:?}");
    check_object_reads().await;
}
