//! The kept inode filter, which tells a base compaction which inodes keep
//! their rows.
//!
//! A deletion has expired in a compaction's basis when its latest tombstone
//! event is a `set` and its deletion sequence is at or below the basis
//! manifest's retention floor. The deletion hides its subtree at every
//! sequence that a compaction preserves, and no restore of it can be
//! committed, so a base compaction of a group that stores rows by inode
//! removes every row of the inodes that an expired deletion hides
//! ([format section 10.3](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#103-row-retention-during-a-base-compaction)).
//! The filter contains every inode that's visible at the basis's head or
//! under a deletion in the trash, which is a deletion above the retention floor.
//! A walk of the basis's directory tree finds those inodes.

use super::plan::{group_run_descriptors, MetadataCompactionSpec};
use super::step::{CompactionUnitOutcome, MaintenanceCancellation};
use crate::bloom_filter::BloomFilter;
use crate::error::{CoreError, Result};
use crate::limits::{DIRECTORY_PAGE_RAW_SCAN_LIMIT, MAX_KEPT_INODE_WALK_DEPTH};
use crate::metadata::manifest_index::{direntry_bindings_page, slot_edge_end, trash_rows_page};
use crate::metadata::{DirentryBindingRecord, TrashRecord};
use crate::segment::runs::MetadataFamilyGroup;
use crate::segment::scan::VerifiedMetadataSegments;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::{lookup_keys, MetadataRow, TrashRowAction};
use loonfs_types::format::segment_blocks::string_prefix_upper_bound;
use loonfs_types::{CommitSeq, InodeId, InodeKind, NamespaceId, ROOT_INODE_ID};
use std::collections::VecDeque;
use std::ops::ControlFlow;

/// Rows one scan of the walk reads, from a directory's slot index or from
/// the `trash` family.
const KEPT_INODE_SCAN_ROWS: usize = DIRECTORY_PAGE_RAW_SCAN_LIMIT;

/// The inodes whose rows a base compaction keeps.
pub(crate) enum KeptInodeFilter {
    /// The compaction keeps every row, because it isn't a base compaction of a group
    /// that stores rows by inode, or because the basis manifest's retention
    /// floor is 0.
    EveryInode,
    /// The compaction keeps every row, because the walk would keep more than
    /// `MAX_KEPT_INODE_WALK_DEPTH` directories at once. The compaction reports
    /// that it skipped removing hidden rows.
    EveryInodeAtWalkLimit,
    /// The inodes that the walk reached. The filter can also match an inode
    /// that the walk didn't reach, which keeps that inode's rows for one
    /// compaction.
    Reached(BloomFilter),
}

impl KeptInodeFilter {
    /// Whether the compaction keeps `row` and judges it under its family's
    /// retention rule, rather than removing it because an expired deletion
    /// hides its inode.
    pub(crate) fn keeps(&self, row: &MetadataRow) -> bool {
        let Self::Reached(filter) = self else {
            return true;
        };
        let inode_id = match row {
            MetadataRow::Inode(record) => record.inode_id,
            MetadataRow::FileRevision(record) => record.inode_id,
            MetadataRow::AttributesRevision(record) => record.inode_id,
            MetadataRow::AccessRevision(record) => record.inode_id,
            MetadataRow::Tombstone(record) => record.root_inode_id,
            // A hidden directory's edges are hidden with it. Both binding
            // indexes test an edge by its parent, so they keep or remove each
            // binding event together.
            MetadataRow::DirentryBinding(record) => record.parent_inode_id,
            MetadataRow::Trash(_)
            | MetadataRow::CommitReceipt(_)
            | MetadataRow::Commit(_)
            | MetadataRow::Merge(_)
            | MetadataRow::ContentLayout(_)
            | MetadataRow::ChainBytes(_) => return true,
        };
        filter.may_contain(&filter_key(inode_id))
    }
}

fn filter_key(inode_id: InodeId) -> [u8; 16] {
    inode_id.to_be_bytes()
}

/// Whether a base compaction of `group` removes the rows of hidden inodes.
fn removes_hidden_rows(group: MetadataFamilyGroup) -> bool {
    match group {
        MetadataFamilyGroup::Inodes
        | MetadataFamilyGroup::FileRevisions
        | MetadataFamilyGroup::AttributesRevisions
        | MetadataFamilyGroup::AccessRevisions
        | MetadataFamilyGroup::Tombstones
        | MetadataFamilyGroup::Bindings => true,
        MetadataFamilyGroup::Trash
        | MetadataFamilyGroup::Commits
        | MetadataFamilyGroup::ContentLayouts => false,
    }
}

/// Builds the kept inode filter for the compaction that `spec` plans over `basis`,
/// or returns the outcome that stopped the walk.
///
/// A basis whose manifest has a retention floor of 0 keeps every row
/// without building the filter. Every deletion's sequence is at least 1, so
/// no deletion in that basis is at or below the floor, and the floor never
/// decreases, so no earlier compaction treated a deletion in it as expired
/// either. Any other basis builds the filter, because a base compaction of
/// the `trash` family removes an expired deletion's `listed` row on its own
/// schedule, so the other groups can't tell from that family whether they
/// still store rows that the deletion hides.
///
/// The filter uses ten bits per expected inode, with at least 4,096 bits and
/// at most `MAX_BLOOM_FILTER_BYTES`. Its seed is the output run number. A
/// walk that would keep more than `MAX_KEPT_INODE_WALK_DEPTH` directories at
/// once keeps every row and returns `KeptInodeFilter::EveryInodeAtWalkLimit`.
pub(crate) async fn load_kept_inode_filter<S: ObjectStore + ?Sized>(
    basis: &VerifiedMetadataSegments<'_, S>,
    namespace_id: &NamespaceId,
    spec: &MetadataCompactionSpec,
    cancellation: &MaintenanceCancellation,
) -> Result<std::result::Result<KeptInodeFilter, CompactionUnitOutcome>> {
    let group = spec.group();
    if !spec.placement().may_drop_rows_below_the_retention_floor() || !removes_hidden_rows(group) {
        return Ok(Ok(KeptInodeFilter::EveryInode));
    }
    let manifest = basis.manifest().payload();
    let retention_floor_seq = manifest.retention_floor_seq;
    if retention_floor_seq == CommitSeq(0) {
        return Ok(Ok(KeptInodeFilter::EveryInode));
    }
    let expected_inodes = basis
        .scan_runs
        .iter()
        .flat_map(|run| group_run_descriptors(run, MetadataFamilyGroup::Inodes))
        .fold(0_u64, |count, segment| {
            count.saturating_add(segment.row_count)
        });
    let filter = BloomFilter::new(expected_inodes, manifest.next_run_no.0);
    let mut walk = KeptInodeWalk {
        segments: basis.with_empty_block_memo(),
        filter,
        retention_floor_seq,
        cancellation,
    };
    match walk.reach_kept_inodes().await? {
        ControlFlow::Continue(()) => Ok(Ok(KeptInodeFilter::Reached(walk.filter))),
        ControlFlow::Break(WalkStop::Cancelled) => Ok(Err(CompactionUnitOutcome::Cancelled)),
        ControlFlow::Break(WalkStop::TooDeep) => {
            tracing::error!(namespace_id = %namespace_id, job_id = spec.job_id().as_str(),
                families = ?spec.families(), max_depth = MAX_KEPT_INODE_WALK_DEPTH,
                "kept inode walk exceeded its depth limit; kept every row");
            Ok(Ok(KeptInodeFilter::EveryInodeAtWalkLimit))
        }
    }
}

/// Why a walk stopped before it reached every inode it keeps.
enum WalkStop {
    Cancelled,
    /// The walk would keep more than `MAX_KEPT_INODE_WALK_DEPTH` directories.
    TooDeep,
}

/// One directory on the walk's stack.
struct WalkFrame {
    directory: InodeId,
    /// Where the next scan of the directory's slot index starts, or `None`
    /// once a scan reached the directory's last row.
    resume_at: Option<String>,
}

impl WalkFrame {
    fn new(directory: InodeId) -> Self {
        Self {
            directory,
            resume_at: Some(lookup_keys::direntry_parent_prefix(directory)),
        }
    }
}

/// Reads the deletions in a range of the basis's `trash` family that
/// have a `listed` row and no `removed` row, a page at a time.
struct TrashScan {
    lower_bound: String,
    upper_bound: String,
    /// The rows of the last page that the reader hasn't returned yet.
    unread: VecDeque<TrashRecord>,
    /// Whether the last page reached the end of the range.
    scanned_to_end: bool,
    /// The last removal read. A removal sorts just before the listed row it
    /// cancels, so a listed row can only match the last removal read.
    removed: Option<(CommitSeq, InodeId)>,
}

impl TrashScan {
    /// The deletions above `after_seq`.
    fn above(after_seq: CommitSeq) -> Self {
        Self {
            lower_bound: lookup_keys::trash_key_after_seq(after_seq),
            upper_bound: string_prefix_upper_bound(lookup_keys::TRASH_ROW_PREFIX)
                .expect("the trash prefix should have an upper bound"),
            unread: VecDeque::new(),
            scanned_to_end: false,
            removed: None,
        }
    }

    /// Returns the next deletion's root and kind, or `None` at the end of the
    /// range. Checks `cancellation` before it reads each page.
    async fn next<S: ObjectStore + ?Sized>(
        &mut self,
        segments: &VerifiedMetadataSegments<'_, S>,
        cancellation: &MaintenanceCancellation,
    ) -> Result<ControlFlow<WalkStop, Option<(InodeId, InodeKind)>>> {
        loop {
            while let Some(deletion) = self.unread.pop_front() {
                let identity = (deletion.deletion_seq, deletion.root_inode_id);
                match deletion.action {
                    TrashRowAction::Removed { .. } => self.removed = Some(identity),
                    TrashRowAction::Listed {
                        root_kind: inode_kind,
                        ..
                    } if self.removed != Some(identity) => {
                        return Ok(ControlFlow::Continue(Some((
                            deletion.root_inode_id,
                            inode_kind,
                        ))));
                    }
                    TrashRowAction::Listed { .. } => {}
                }
            }
            if self.scanned_to_end {
                return Ok(ControlFlow::Continue(None));
            }
            if cancellation.is_cancelled() {
                return Ok(ControlFlow::Break(WalkStop::Cancelled));
            }
            let rows = trash_rows_page(
                segments,
                &self.lower_bound,
                Some(self.upper_bound.as_str()),
                KEPT_INODE_SCAN_ROWS,
            )
            .await?;
            self.scanned_to_end = rows.len() < KEPT_INODE_SCAN_ROWS;
            if let Some((row_key, _)) = rows.last() {
                self.lower_bound = lookup_keys::after_row_key(row_key);
            }
            self.unread
                .extend(rows.into_iter().map(|(_, deletion)| deletion));
        }
    }
}

struct KeptInodeWalk<'a, 'c, S: ObjectStore + ?Sized> {
    /// The basis, with a block memo that the walk drops before the compaction
    /// reads its input.
    segments: VerifiedMetadataSegments<'a, S>,
    filter: BloomFilter,
    /// The basis manifest's retention floor. A deletion at or below it that
    /// no restore cancelled has expired.
    retention_floor_seq: CommitSeq,
    cancellation: &'c MaintenanceCancellation,
}

impl<S: ObjectStore + ?Sized> KeptInodeWalk<'_, '_, S> {
    /// Inserts every inode that's visible at the basis's head, and then every
    /// inode under a deletion in the trash.
    ///
    /// Deleting an item unbinds it, so the walk from the root inode doesn't
    /// reach a deleted subtree. An expired deletion isn't a starting point,
    /// and its root is unbound, so no walk reaches the inodes it hides. An
    /// inner deletion is older than the deletion around it, so no deletion
    /// in the trash is inside an expired one, and the two walks reach every
    /// ancestor through which the rights on an item under a deletion in the
    /// trash are evaluated.
    async fn reach_kept_inodes(&mut self) -> Result<ControlFlow<WalkStop>> {
        if let ControlFlow::Break(stop) = self.reach(ROOT_INODE_ID, InodeKind::Directory).await? {
            return Ok(ControlFlow::Break(stop));
        }
        self.reach_trash().await
    }

    /// Reaches every deletion above the retention floor that has a
    /// `listed` row and no `removed` row in the basis's `trash` family.
    async fn reach_trash(&mut self) -> Result<ControlFlow<WalkStop>> {
        let mut kept = TrashScan::above(self.retention_floor_seq);
        loop {
            let (root_inode_id, inode_kind) =
                match kept.next(&self.segments, self.cancellation).await? {
                    ControlFlow::Break(stop) => return Ok(ControlFlow::Break(stop)),
                    ControlFlow::Continue(None) => return Ok(ControlFlow::Continue(())),
                    ControlFlow::Continue(Some(deletion)) => deletion,
                };
            if let ControlFlow::Break(stop) = self.reach(root_inode_id, inode_kind).await? {
                return Ok(ControlFlow::Break(stop));
            }
        }
    }

    /// Inserts `inode_id` unless the filter already matches it, because
    /// inserting a key that the filter matches only grows the filter.
    ///
    /// The filter is sized for the basis's `inodes` rows, and every inode the
    /// walk reaches has such a row, so a filter that refuses the insert has
    /// found a basis with more reachable inodes than inode rows, which is
    /// corruption.
    fn insert(&mut self, inode_id: InodeId) -> Result<()> {
        let key = filter_key(inode_id);
        if self.filter.may_contain(&key) || self.filter.insert(&key).is_some() {
            return Ok(());
        }
        Err(CoreError::NamespaceCorrupt(format!(
            "the kept inode walk reached inode {inode_id} beyond the basis's `inodes` row count"
        )))
    }

    /// Inserts `inode_id`, and every inode below it when it's a directory.
    async fn reach(
        &mut self,
        inode_id: InodeId,
        inode_kind: InodeKind,
    ) -> Result<ControlFlow<WalkStop>> {
        self.insert(inode_id)?;
        if inode_kind != InodeKind::Directory {
            return Ok(ControlFlow::Continue(()));
        }
        self.reach_descendants(inode_id).await
    }

    /// Inserts every inode below `directory`, depth first, with one frame for
    /// each directory from `directory` down to the one the walk is reading,
    /// the way a recursive listing walks a tree.
    ///
    /// The walk reads a directory's slot index in key order, one edge (a name
    /// and a child) at a time. An edge's rows run newest first, so its first
    /// row is its value at the basis's head, and the walk reaches the child
    /// of an edge whose first row is bound. The walk then skips the edge's
    /// older rows, and starts the directory's next scan past the edge when
    /// the scanned page ends inside it. Before the walk descends into a child
    /// directory, it drops the rows it scanned past that child's edge and
    /// scans them again when it returns, so only the directory it's reading
    /// keeps a page of rows. A directory whose last edge leads to the child
    /// leaves the stack before the child joins it.
    async fn reach_descendants(&mut self, directory: InodeId) -> Result<ControlFlow<WalkStop>> {
        let mut stack = vec![WalkFrame::new(directory)];
        // The scanned rows of the directory on top of the stack that the walk
        // hasn't read yet.
        let mut unread: VecDeque<(String, DirentryBindingRecord)> = VecDeque::new();
        loop {
            if self.cancellation.is_cancelled() {
                return Ok(ControlFlow::Break(WalkStop::Cancelled));
            }
            let Some(frame) = stack.last_mut() else {
                return Ok(ControlFlow::Continue(()));
            };
            let Some((_, value)) = unread.pop_front() else {
                match frame.resume_at.take() {
                    Some(lower_bound) => {
                        let (rows, resume_at) =
                            self.scan_slot_index(frame.directory, &lower_bound).await?;
                        frame.resume_at = resume_at;
                        unread = rows;
                    }
                    None => {
                        stack.pop();
                    }
                }
                continue;
            };
            let edge_end = slot_edge_end(&value);
            while unread
                .front()
                .is_some_and(|(row_key, _)| row_key.as_str() < edge_end.as_str())
            {
                unread.pop_front();
            }
            if unread.is_empty() {
                if let Some(resume_at) = &mut frame.resume_at {
                    if resume_at.as_str() < edge_end.as_str() {
                        resume_at.clone_from(&edge_end);
                    }
                }
            }
            if !value.is_bound() {
                continue;
            }
            self.insert(value.child_inode_id)?;
            if value.child_kind != InodeKind::Directory {
                continue;
            }
            if !unread.is_empty() {
                frame.resume_at = Some(edge_end);
                unread.clear();
            } else if frame.resume_at.is_none() {
                // A directory whose last edge leads to the child leaves the
                // stack before the child joins it.
                stack.pop();
            }
            if stack.len() == MAX_KEPT_INODE_WALK_DEPTH {
                return Ok(ControlFlow::Break(WalkStop::TooDeep));
            }
            stack.push(WalkFrame::new(value.child_inode_id));
        }
    }

    /// Scans up to a page of `directory`'s slot-index rows from
    /// `lower_bound`, and returns them with the bound that the next scan
    /// starts at, which is `None` when the page reached the directory's last
    /// row.
    async fn scan_slot_index(
        &self,
        directory: InodeId,
        lower_bound: &str,
    ) -> Result<(VecDeque<(String, DirentryBindingRecord)>, Option<String>)> {
        let rows =
            direntry_bindings_page(&self.segments, directory, lower_bound, KEPT_INODE_SCAN_ROWS)
                .await?;
        let resume_at = rows
            .last()
            .filter(|_| rows.len() == KEPT_INODE_SCAN_ROWS)
            .map(|(row_key, _)| lookup_keys::after_row_key(row_key));
        Ok((rows.into(), resume_at))
    }
}
