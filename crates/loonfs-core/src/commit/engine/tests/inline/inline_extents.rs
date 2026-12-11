//! Reads of chains whose layouts end in an inline extent, whose bytes the
//! layout row stores. Most tests read layout rows that a real fold wrote. A
//! test that needs a state no fold writes, such as an inline extent of the
//! wrong length or an object extent that takes part of its object before an
//! inline extent, writes the layout row through the segment writer and
//! publishes it in a manifest.

use super::*;
use crate::compaction::plan::{group_run_descriptors, CompactionPlacement, MetadataCompactionSpec};
use crate::error::ErrorCode;
use crate::segment::build::SegmentRowWrite;
use crate::segment::runs::{runs_in_compaction_order, runs_newest_first, MetadataFamilyGroup};
use crate::storage::content_location::chain_object_key;
use crate::storage::content_stream::StreamRange;
use crate::{NamespaceEngine, RuntimeReadContext};
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_types::format::manifest::{
    ContentLayoutRecord, InlineExtentBlock, MetadataRow, MetadataRowFamily, MetadataRunRef,
    MetadataSegmentRef, RunTier,
};
use loonfs_types::format::segment_blocks::{SegmentBlocksBuilder, StoredInlineExtentBlock};
use loonfs_types::options::ReadRange;
use loonfs_types::{
    usize_from_u64, CommitSeq, ContentExtent, ContentLayout, ExtentObject, RunNo, SpanObjectId,
};
use std::collections::BTreeSet;
use std::num::NonZeroU64;

mod folds;
mod writes;

/// A namespace whose file `path` a fold stored in one object or in its layout
/// row's inline extent, after at least one later commit, so that a layout row
/// of the file's chain at the head's sequence is the chain's greatest layout.
struct InlineFile {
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
    /// when the fold wrote the file to its layout row's inline extent.
    folded: Option<ContentExtent>,
    head_seq: CommitSeq,
}

/// Where the fold of a [`InlineFile`] writes the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FoldTo {
    /// One object, which a fold with an inline threshold of 0 writes, and
    /// which the tests' hand-built layouts take bytes from.
    Object,
    /// The layout row's inline extent, which a fold at the default inline
    /// threshold writes.
    InlineExtent,
}

/// Returns the file `/file-0` of a new namespace, which a fold stored in one
/// object.
async fn inline_file(bytes: &[u8]) -> InlineFile {
    new_file(bytes, FoldTo::Object).await
}

/// Returns the file `/file-0` of a new namespace, which a fold stored in a
/// layout of one inline extent.
async fn folded_inline_file(bytes: &[u8]) -> InlineFile {
    new_file(bytes, FoldTo::InlineExtent).await
}

/// Returns the file `/file-0` of a new namespace, which a fold stored where
/// `fold_to` says.
async fn new_file(bytes: &[u8], fold_to: FoldTo) -> InlineFile {
    let (directory, store, mut engine, context) = setup().await;
    InlineFile::folded(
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
/// wrote: for a `split` of 0, one fold of the file to an inline extent, and
/// otherwise a fold of the first `split` bytes to an object and a fold of an
/// append of the rest to an inline extent. Returns the file at its newest
/// revision and the chain's greatest layout.
async fn split_file(bytes: &[u8], split: u64) -> (InlineFile, ContentLayout) {
    let file = if split == 0 {
        folded_inline_file(bytes).await
    } else {
        let start = usize_from_u64(split);
        inline_file(&bytes[..start])
            .await
            .append_and_fold("rest", &bytes[start..], FoldTo::InlineExtent)
            .await
    };
    let layout = file.greatest_layout().await;
    assert_eq!(
        layout.inline_extent_bytes,
        bytes.len() as u64 - split,
        "{layout:?}"
    );
    (file, layout)
}

impl InlineFile {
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
    ) -> InlineFile {
        let namespace_id = engine.namespace.namespace_id.clone();
        let content_ref = publish_values(
            engine,
            context,
            candidate(name, vec![inline(Bytes::copy_from_slice(bytes))]),
        )
        .await
        .remove(0)
        .content_ref()
        .clone();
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
            FoldTo::InlineExtent => drop(engine.fold().await.expect("fold")),
        }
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
            FoldTo::InlineExtent => {
                assert_eq!(
                    (layout.extents.as_slice(), layout.inline_extent_bytes),
                    (&[][..], bytes.len() as u64),
                    "the fold writes one inline extent"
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
        InlineFile {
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

    /// Returns a layout row of the file's chain at the head's sequence, whose
    /// inline extent is the `inline_extent_bytes` bytes of the file after `extents`.
    fn layout(&self, extents: Vec<ContentExtent>, inline_extent_bytes: u64) -> SegmentRowWrite {
        let start: u64 = extents.iter().map(|extent| extent.length).sum();
        let tail = self.part(start, start + inline_extent_bytes).to_vec();
        self.layout_with_inline_extent(extents, &tail)
    }

    /// Returns a layout row of the file's chain at the head's sequence, whose
    /// inline extent stores `bytes`.
    fn layout_with_inline_extent(
        &self,
        extents: Vec<ContentExtent>,
        bytes: &[u8],
    ) -> SegmentRowWrite {
        self.layout_at(self.head_seq, extents, bytes)
    }

    /// Returns a layout row of the file's chain at `committed_seq`, whose
    /// inline extent stores `bytes`.
    fn layout_at(
        &self,
        committed_seq: CommitSeq,
        extents: Vec<ContentExtent>,
        bytes: &[u8],
    ) -> SegmentRowWrite {
        let layout = ContentLayout {
            creator_namespace_id: self.namespace_id.clone(),
            extents,
            inline_extent_bytes: bytes.len() as u64,
        };
        SegmentRowWrite::layout(
            ContentLayoutRecord {
                content_id: self.content_ref.content_id.clone(),
                committed_seq,
                size_bytes: layout.size_bytes(),
                layout,
                inline_extent_block: None,
            },
            bytes,
        )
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
    async fn append_and_fold(
        &self,
        commit_id: &str,
        appended: &[u8],
        fold_to: FoldTo,
    ) -> InlineFile {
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
            FoldTo::InlineExtent => drop(engine.fold().await.expect("fold")),
        }
        self.at_revision(
            self.revision_no.0 + 1,
            &[self.bytes.as_slice(), appended].concat(),
        )
    }

    /// Returns the same file at revision `revision_no`, whose bytes are
    /// `bytes`, of the same chain.
    fn at_revision(&self, revision_no: u64, bytes: &[u8]) -> InlineFile {
        InlineFile {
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

    /// Publishes the namespace's next manifest with one more delta run for
    /// each of `runs`, written through the segment writer, at the newest
    /// sequence of the run's rows. Returns the layout segments of the runs
    /// that it adds.
    async fn publish_runs(&self, runs: Vec<Vec<SegmentRowWrite>>) -> Vec<MetadataSegmentRef> {
        let mut written = Vec::new();
        for rows in runs {
            let run_seq = rows
                .iter()
                .map(|write| crate::segment::row::manifest_row_commit_seq(write.row()))
                .max()
                .expect("a run has rows");
            written.push((run_seq, self.write_run(&rows).await));
        }
        self.publish_segment_runs(written, |_| false).await
    }

    /// Writes `rows` through the segment writer and returns the segments of
    /// one run.
    async fn write_run(&self, rows: &[SegmentRowWrite]) -> Vec<MetadataSegmentRef> {
        let segments = crate::test_support::namespace_store(&self.store, &self.namespace_id)
            .build_manifest_segments_from_rows(|family| {
                let mut rows: Vec<_> = rows
                    .iter()
                    .filter(|write| write.row().row_key().starts_with(family.row_key_prefix()))
                    .cloned()
                    .collect();
                rows.sort_by_key(|write| write.row().row_key_for_family(family));
                rows
            })
            .await
            .expect("write the run's segments");
        crate::segment::runs::flatten_manifest_segments(segments)
    }

    /// Publishes the namespace's next manifest without the runs for which
    /// `drop_run` returns true, and with one more delta run for each of
    /// `runs`, at the run's sequence. Returns the layout segments of the runs
    /// that it adds.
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
        let layout_segments = runs
            .iter()
            .flat_map(|(_, segments)| segments)
            .filter(|segment| segment.family == MetadataRowFamily::ContentLayouts)
            .cloned()
            .collect();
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
        layout_segments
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

    /// Checks that the chain's greatest layout has an inline extent, that every
    /// whole read returns the file's bytes, and that each of `ranges` reads
    /// its part of them.
    async fn assert_reads(&self, ranges: &[(u64, u64)]) {
        let layout = self.greatest_layout().await;
        assert!(layout.inline_extent_bytes > 0, "{layout:?}");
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

/// Returns where the inline extent of each layout row in `runs` starts in the
/// chain and how many bytes the row's inline extent block stores, in run
/// order, for the layout rows that have an inline extent.
fn inline_extents_of(runs: &[(RunTier, Vec<(MetadataRow, Bytes)>)]) -> Vec<(u64, usize)> {
    runs.iter()
        .flat_map(|(_, rows)| rows)
        .filter_map(|(row, inline_extent)| match row {
            MetadataRow::ContentLayout(row) if row.layout.inline_extent_bytes > 0 => Some((
                row.size_bytes - row.layout.inline_extent_bytes,
                inline_extent.len(),
            )),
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

/// Checks that a file that a fold wrote to a layout of one inline extent
/// reads whole and by range from the layout row, without a content request.
#[tokio::test]
async fn a_layout_of_an_inline_extent_alone_reads_it_from_the_layout_row() {
    let file = folded_inline_file(b"a small file of rows").await;
    let size = file.bytes.len() as u64;
    file.store.reset();
    file.assert_reads(&[(0, size), (0, 5), (5, size), (size - 1, size)])
        .await;
    assert!(!read_content(&file.store), "{:?}", file.store.snapshot());
}

/// Checks that an object extent followed by an inline extent reads across the
/// boundary.
#[tokio::test]
async fn an_object_extent_then_an_inline_extent_reads_across_the_boundary() {
    let file = inline_file(b"object bytes, then rows bytes").await;
    let size = file.bytes.len() as u64;
    file.publish_runs(vec![vec![
        file.layout(vec![file.object_prefix(13)], size - 13)
    ]])
    .await;
    file.assert_reads(&[(0, size), (10, 16), (12, 14), (14, 23), (13, size)])
        .await;
}

/// Checks that a reference shorter than its chain's layout reads only the
/// part of the inline extent that it covers.
#[tokio::test]
async fn a_shorter_reference_reads_part_of_an_inline_extent() {
    let file = inline_file(b"the reference ends inside a row").await;
    let size = file.bytes.len() as u64;
    let mut longer = file.bytes.clone();
    longer.extend_from_slice(b" that the layout covers");
    file.publish_runs(vec![vec![
        file.layout_with_inline_extent(vec![file.object_prefix(4)], &longer[4..])
    ]])
    .await;
    file.assert_reads(&[(0, size), (18, size), (size - 1, size)])
        .await;
}

/// Checks that the WAL tail's pieces follow an inline extent, and that a read
/// of an earlier revision stops at that revision's size. A fold writes the
/// file to an object, and two later folds each write an append to an inline
/// extent. The pieces are the creator's append to the chain's newest revision,
/// whose commit has no layout, because a commit's layout never has an inline
/// extent.
#[tokio::test]
async fn tail_pieces_follow_an_inline_extent() {
    let first = inline_file(b"folded").await;
    let file = first
        .append_and_fold("first-row", b" r", FoldTo::InlineExtent)
        .await
        .append_and_fold("second-row", b"ows", FoldTo::InlineExtent)
        .await;
    let layout = file.greatest_layout().await;
    assert_eq!(
        (layout.extents.len(), layout.inline_extent_bytes),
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

/// Checks that an inline extent block that fails one of the three checks of
/// every section (its stored bytes' checksum, or its decoded length against
/// the row's `inline_extent_bytes`) is corruption in every read of the
/// file's bytes, and so is a row whose block's stored length doesn't fill
/// its data block's interval, because a reader takes the block's offset
/// from the interval and its length and checksum from the row.
#[tokio::test]
async fn an_inline_extent_block_that_fails_its_checks_is_corruption() {
    let bytes = b"an inline extent block that fails its checks";
    let size = bytes.len() as u64;
    let inline_extent = &bytes[8..];
    type Damage = fn(&mut InlineExtentBlock);
    let cases: [(&str, Vec<u8>, Damage); 3] = [
        ("checksum", inline_extent.to_vec(), |block| {
            block.crc32c ^= 1
        }),
        ("decoded length", inline_extent[1..].to_vec(), |_| {}),
        ("stored length", inline_extent.to_vec(), |block| {
            block.stored_bytes += 1;
        }),
    ];
    for (case, stored, damage) in cases {
        let file = inline_file(bytes).await;
        let block = StoredInlineExtentBlock::compress(&stored).expect("compress");
        let mut recorded = block.block();
        damage(&mut recorded);
        let MetadataRow::ContentLayout(mut row) = file
            .layout(vec![file.object_prefix(8)], size - 8)
            .row()
            .clone()
        else {
            panic!("a layout row");
        };
        row.inline_extent_block = Some(recorded);
        let row = MetadataRow::ContentLayout(row);
        let family = MetadataRowFamily::ContentLayouts;
        let mut builder = SegmentBlocksBuilder::default()
            .with_inline_extent_blocks()
            .with_extent_filter();
        let key = row.row_key_for_family(family);
        builder
            .push_with_inline_extent_block(&key, &row.filter_key_for_family(family), &row, &block)
            .expect("push the row");
        let namespace = crate::test_support::namespace_store(&file.store, &file.namespace_id);
        let descriptor = namespace
            .write_manifest_segment(family, builder.build().expect("build the segment"))
            .await
            .expect("write the segment");
        file.publish_segment_runs(vec![(file.head_seq, vec![descriptor])], |_| false)
            .await;
        for (way, result) in file.read_whole().await {
            let Err(error) = result else {
                panic!("{case}: {way} should report corruption, got {result:?}");
            };
            assert_eq!(
                error.code(),
                ErrorCode::NamespaceCorrupt,
                "{case}: {way}: {error}"
            );
        }
    }
}

/// Checks that a layout row whose inline extent block has a stored length
/// of 0 is corruption in every read of the file, which the lookup finds
/// when it decodes the row's data block, before it reads any inline extent
/// block. The other row of the data block records the length that the first
/// row's block takes, so the blocks still fill the data block's interval,
/// and the two blocks would start at one offset.
#[tokio::test]
async fn an_inline_extent_block_with_a_stored_length_of_0_is_corruption() {
    let bytes = b"an inline extent block of no bytes";
    let size = bytes.len() as u64;
    let file = inline_file(bytes).await;
    let MetadataRow::ContentLayout(record) = file
        .layout(vec![file.object_prefix(8)], size - 8)
        .row()
        .clone()
    else {
        panic!("a layout row");
    };
    let block = StoredInlineExtentBlock::compress(&bytes[8..]).expect("compress");
    let other = ContentLayoutRecord {
        content_id: ContentId::generate(),
        ..record.clone()
    };
    let mut rows: Vec<_> = [record, other]
        .into_iter()
        .map(MetadataRow::ContentLayout)
        .collect();
    let family = MetadataRowFamily::ContentLayouts;
    rows.sort_by_key(|row| row.row_key_for_family(family));
    let stored_lengths = [0, 2 * block.block().stored_bytes];
    let mut builder = SegmentBlocksBuilder::default()
        .with_inline_extent_blocks()
        .with_extent_filter();
    for (row, stored_bytes) in rows.iter_mut().zip(stored_lengths) {
        let MetadataRow::ContentLayout(record) = row else {
            panic!("a layout row");
        };
        record.inline_extent_block = Some(InlineExtentBlock {
            stored_bytes,
            ..block.block()
        });
        let key = row.row_key_for_family(family);
        builder
            .push_with_inline_extent_block(&key, &row.filter_key_for_family(family), row, &block)
            .expect("push the row");
    }
    let namespace = crate::test_support::namespace_store(&file.store, &file.namespace_id);
    let descriptor = namespace
        .write_manifest_segment(family, builder.build().expect("build the segment"))
        .await
        .expect("write the segment");
    file.publish_segment_runs(vec![(file.head_seq, vec![descriptor])], |_| false)
        .await;
    for (way, result) in file.read_whole().await {
        let Err(error) = result else {
            panic!("{way} should report corruption, got {result:?}");
        };
        assert_eq!(error.code(), ErrorCode::NamespaceCorrupt, "{way}: {error}");
        assert!(
            error.to_string().contains("a stored length of 0"),
            "{way}: {error}"
        );
    }
}

/// Checks that a fork reads the inline extent from the layout row it
/// inherited, and that a snapshot reads it from the run it keeps after the
/// live manifest drops that run and its greatest layout stores the file in
/// an object.
#[tokio::test]
async fn a_snapshot_and_a_fork_read_an_inline_extent_they_keep() {
    let file = inline_file(b"rows that a fork inherits").await;
    let size = file.bytes.len() as u64;
    let snapshot_segments = file
        .publish_runs(vec![vec![
            file.layout(vec![file.object_prefix(3)], size - 3)
        ]])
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

    let target = NamespaceId::parse("inline-fork").expect("fork id");
    file.fork(&target).await;
    let inherited = crate::test_support::content_layout(
        Arc::clone(&file.store),
        &target,
        &file.content_ref.content_id,
    )
    .await
    .expect("an inherited layout");
    assert_eq!(inherited.inline_extent_bytes, size - 3);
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

    // The live manifest drops the run of the layout row with the inline extent
    // and gains a newer layout that stores the whole file in the folded
    // object.
    let head_seq = file.commit_and_fold("again").await;
    assert!(head_seq > file.head_seq);
    let object_run = file
        .write_run(&[file.layout_at(head_seq, vec![file.object_prefix(size)], &[])])
        .await;
    file.publish_segment_runs(vec![(head_seq, object_run)], |run| {
        run.segments
            .iter()
            .any(|segment| snapshot_keys.contains(&metadata_segment_object_key(segment)))
    })
    .await;
    let live_layout = crate::test_support::content_layout(
        &file.store,
        &file.namespace_id,
        &file.content_ref.content_id,
    )
    .await
    .expect("a live layout");
    assert_eq!(live_layout.inline_extent_bytes, 0, "{live_layout:?}");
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
        "the live read reads no segment of the dropped run"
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
        "the snapshot read fetches the layout segment of its run: {fetched:?}"
    );
}

/// Checks that a whole read, and a stream read to its end, of an inline extent
/// whose layout row is valid but whose bytes differ from the reference's
/// fail the reference's checksum.
#[tokio::test]
async fn changed_inline_extent_bytes_fail_the_reference_checksum() {
    let file = inline_file(b"one byte of these rows changes").await;
    let size = file.bytes.len() as u64;
    let mut changed = file.part(5, size).to_vec();
    changed[3] ^= 0xff;
    file.publish_runs(vec![vec![
        file.layout_with_inline_extent(vec![file.object_prefix(5)], &changed)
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

impl InlineFile {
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
            },
            payload.retention_floor_seq,
        )
    }

    /// Returns the tier of each run of the layouts group, in compaction
    /// order, with the layout rows of the file's chain that the run stores,
    /// each with the bytes of its inline extent block. Checks that each row
    /// is valid, and that a row no longer than the file stores the file's
    /// bytes in its inline extent.
    async fn chain_layouts_by_run(&self) -> Vec<(RunTier, Vec<(MetadataRow, Bytes)>)> {
        let store = self.store.inner();
        let (_, runs) = self.layout_group_runs().await;
        let mut by_run = Vec::new();
        for run in &runs {
            let mut rows = Vec::new();
            for descriptor in group_run_descriptors(run, LAYOUTS) {
                rows.extend(
                    crate::test_support::segment_rows_with_inline_extents(store, descriptor)
                        .await
                        .into_iter()
                        .map(|read| (read.row, read.inline_extent))
                        .filter(|(row, _)| match row {
                            MetadataRow::ContentLayout(layout) => {
                                layout.content_id == self.content_ref.content_id
                            }
                            _ => false,
                        }),
                );
            }
            for (layout, inline_extent) in rows.iter().filter_map(|(row, bytes)| match row {
                MetadataRow::ContentLayout(layout) => Some((layout, bytes)),
                _ => None,
            }) {
                layout.validate().expect("a valid layout row");
                assert_eq!(
                    inline_extent.len() as u64,
                    layout.layout.inline_extent_bytes,
                    "{layout:?}"
                );
                if layout.size_bytes <= self.bytes.len() as u64 {
                    assert_eq!(
                        inline_extent,
                        self.part(
                            layout.size_bytes - layout.layout.inline_extent_bytes,
                            layout.size_bytes
                        ),
                        "{layout:?}"
                    );
                }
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

/// Checks that an ordinary compaction drops a chain's older layout rows
/// with their inline extents, and that reads of the chain stay correct
/// across it. A fold writes the file's first 9 bytes to a layout of an
/// inline extent alone, and a later fold writes an append of the rest to a layout whose
/// inline extent is all 33 bytes. A base compaction of every run keeps only
/// the longest layout row, by the rule that keeps each chain's first layout
/// row, and a fresh reader reads the whole file and the first revision from
/// that row. A copy by a writer with a threshold of 0 then writes the inline
/// extent's bytes to one span object, whose layout becomes the chain's
/// greatest, and after a fold a base compaction of every run drops the
/// layout row with the inline extent and keeps that layout.
#[tokio::test]
async fn a_compaction_drops_a_chains_older_layout_rows_with_their_inline_extents() {
    let bytes = b"rows that an object stores later";
    let cut = 9;
    let first = folded_inline_file(&bytes[..9]).await;
    let file = first
        .append_and_fold("rest", &bytes[9..], FoldTo::InlineExtent)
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

    let folded = file.chain_layouts_by_run().await;
    assert!(folded.len() >= 2, "each fold writes a run: {folded:?}");
    assert_eq!(inline_extents_of(&folded), [(0, 9), (0, bytes.len())]);
    file.store.reset();
    file.assert_reads(&ranges).await;
    assert_shorter_reads().await;
    assert!(
        !read_content(&file.store),
        "the layout row serves every read"
    );

    compact_every_run().await;
    let compacted = file.chain_layouts_by_run().await;
    assert_eq!(
        compacted.iter().map(|(tier, _)| *tier).collect::<Vec<_>>(),
        [RunTier::Base]
    );
    assert_eq!(
        inline_extents_of(&compacted),
        [(0, bytes.len())],
        "the compaction keeps only the longest layout row"
    );
    // Each read builds a new reader, so it reads the compacted run cold.
    file.store.reset();
    file.assert_reads(&ranges).await;
    assert_shorter_reads().await;
    assert!(
        !read_content(&file.store),
        "the layout row serves every read"
    );

    let mut engine = file.commit_engine().await;
    // A threshold of 0 makes the copy keep the chain and write the inline
    // extent's bytes to an object, which the fold then adds to the basis.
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
        assert_eq!(file.greatest_layout().await.inline_extent_bytes, 0);
        file.store.reset();
        file.assert_read_bytes(&ranges).await;
        assert_shorter_reads().await;
        assert!(read_content(&file.store), "the object serves every read");
    };
    check_object_reads().await;

    compact_every_run().await;
    let compacted = file.chain_layouts_by_run().await;
    assert_eq!(inline_extents_of(&compacted), [], "{compacted:?}");
    check_object_reads().await;
}
