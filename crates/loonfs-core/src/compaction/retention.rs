//! Applies retention rules while rows are streamed in key order.

use super::plan::{BaseWindow, CompactionPlacement};
use super::run_iterator::LocalityGrouping;
use crate::bloom_filter::BloomFilter;
use crate::error::{CoreError, Result};
use crate::metadata::row_decode::chain_bytes_row_end;
use crate::metadata::DirentryBindingRecord;
use loonfs_types::format::manifest::{
    ContentLayoutRecord, DeltaPosition, MetadataRow, MetadataRowFamily, TrashRowAction,
};
use loonfs_types::MetadataFamilyGroup;
use loonfs_types::{CommitSeq, ContentId, InodeId, NameKey};

/// One row a retention operator kept, and the family it belongs to.
pub(super) type KeptRow = (MetadataRowFamily, MetadataRow);

/// Retention rule assigned to a row cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetentionRule {
    /// Retain every row in the group.
    KeepEveryRow,
    /// Keeps each chain's first layout row, where layout keys sort the
    /// longest layout first, then the newest. A base compaction also drops
    /// the chain's bytes rows that the extents of that layout cover, and the
    /// rows of chains that no revision refers to (see [`LayoutRetention`]).
    Layouts,
    /// A commit row, its receipt, or its merge index row is judged by its own
    /// commit sequence against the floor. The writer refuses a merge whose
    /// fork point is below the floor, and every merge from a fork has a
    /// sequence above the fork point, so this rule keeps every merge index row
    /// that a merge's range check can read.
    CommitHistory,
    /// Every revision or tombstone event above the floor, plus the newest at
    /// or below it, per inode. The writer refuses a restore of a revision at
    /// or below its basis's retention floor unless the revision is the newest
    /// at or below that floor.
    WholeState,
    /// Remove cancelled deletion pairs and the listed rows of expired
    /// deletions.
    Trash,
    /// Per edge and per kind of row, retains the values above the floor and
    /// the newest value at or below it, unless the edge is unbound at the
    /// floor.
    Bindings,
}

impl RetentionRule {
    /// Returns the operator that applies the rule in a compaction whose output
    /// stands at `placement`. A compaction whose output isn't the base drops
    /// only superseded layout rows, so every other rule keeps every row there.
    /// Only the layout rule reads `revised_chains`.
    pub(crate) fn operator(
        self,
        placement: CompactionPlacement,
        revised_chains: RevisedChains,
    ) -> RetentionOperator {
        if self != Self::Layouts && !placement.may_drop_rows_below_the_retention_floor() {
            return RetentionOperator::KeepEveryRow;
        }
        match self {
            Self::KeepEveryRow => RetentionOperator::KeepEveryRow,
            Self::Layouts => RetentionOperator::Layouts(LayoutRetention {
                placement,
                revised_chains,
                chain: None,
            }),
            Self::CommitHistory => RetentionOperator::CommitHistory,
            Self::WholeState => RetentionOperator::WholeState(WholeStateRetention {
                previous_at_floor: None,
            }),
            Self::Trash => RetentionOperator::Trash(TrashRetention { revoked: false }),
            Self::Bindings => RetentionOperator::Bindings(BindingRetention::default()),
        }
    }
}

/// The state one cluster's rule keeps while a compaction streams through it.
#[derive(Debug)]
pub(crate) enum RetentionOperator {
    KeepEveryRow,
    Layouts(LayoutRetention),
    CommitHistory,
    WholeState(WholeStateRetention),
    Trash(TrashRetention),
    Bindings(BindingRetention),
}

impl RetentionOperator {
    /// Returns the retained row, or `None` when the row is dropped.
    pub(crate) fn push(
        &mut self,
        family: MetadataRowFamily,
        row: MetadataRow,
        floor_seq: CommitSeq,
    ) -> Result<Option<KeptRow>> {
        let kept = match self {
            Self::KeepEveryRow => Some(row),
            Self::Layouts(state) => state.push(row)?,
            Self::CommitHistory => keep_commit_history_row(row, floor_seq),
            Self::WholeState(state) => state.push(family, row, floor_seq)?,
            Self::Trash(state) => state.push(row, floor_seq),
            Self::Bindings(state) => state.push(family, row, floor_seq)?,
        };
        Ok(kept.map(|row| (family, row)))
    }

    /// Finishes the current key group. Every rule decides each row as it
    /// arrives, so no row waits for the end of its group.
    pub(crate) fn close_group(&mut self) {
        match self {
            Self::KeepEveryRow | Self::CommitHistory => {}
            Self::Layouts(state) => state.close_group(),
            Self::WholeState(state) => state.close_group(),
            Self::Trash(state) => state.close_group(),
            Self::Bindings(state) => state.close_group(),
        }
    }
}

fn keep_commit_history_row(row: MetadataRow, floor_seq: CommitSeq) -> Option<MetadataRow> {
    match &row {
        MetadataRow::CommitReceipt(crate::metadata::CommitReceiptRecord {
            committed_seq, ..
        }) if *committed_seq < floor_seq => None,
        MetadataRow::Commit(record) if record.committed_seq < floor_seq => None,
        MetadataRow::Merge(record) if record.committed_seq < floor_seq => None,
        _ => Some(row),
    }
}

/// The chains that the revisions in a compaction's basis refer to.
#[derive(Default)]
pub(crate) enum RevisedChains {
    /// Every chain counts as referenced. A compaction that drops no chain
    /// for lack of a revision doesn't read the revisions.
    #[default]
    All,
    /// The content IDs of the basis's revisions. A false match only keeps
    /// rows for a later compaction to drop.
    Filter(BloomFilter),
}

impl RevisedChains {
    fn refer_to(&self, content_id: &ContentId) -> bool {
        match self {
            Self::All => true,
            Self::Filter(filter) => filter.may_contain(content_id.as_str().as_bytes()),
        }
    }
}

impl std::fmt::Debug for RevisedChains {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::All => "All",
            Self::Filter(_) => "Filter",
        })
    }
}

/// Keeps each chain's first layout row in the window, and the chain's bytes
/// rows that no object stores yet.
///
/// The cluster streams one chain's layout rows before its bytes rows, and
/// layout keys sort the longest layout first, then the newest, so the first
/// layout row is the chain's longest layout in the window. A base compaction
/// drops a bytes row that ends at or before the end of that layout's extents,
/// because an object stores those bytes. A base compaction's window is the
/// group's oldest runs in compaction order, so the window has every layout
/// of the chain that precedes its newest run in that order, and the window's
/// longest layout was once the chain's longest layout. Every later layout of
/// the chain is built from the longest one, so the end of the longest
/// layout's extents never moves back. A window that starts above the oldest
/// run can leave out a longer layout whose rows extent still reads those
/// rows, so any other compaction keeps every bytes row.
///
/// A base compaction of every run of the group drops every row of a chain
/// that no revision refers to. A base compaction whose window leaves out
/// newer runs keeps a chain's bytes rows together with the layout that reads
/// them. It drops the layout rows of such a chain only when the chain's
/// first layout row in the window has no rows extent, and then drops the
/// bytes rows that this layout's objects store. When that layout has a rows
/// extent, the compaction treats the chain as referenced. If it dropped that
/// layout and kept the rows, the chain's longest layout could shrink to a
/// shorter one that a commit in the tail has. The chain's creator could then
/// append in place at an offset where a row still exists, and the fold would
/// write a second row with the same key
/// ([format section 10.3](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#103-row-retention-during-a-base-compaction)).
#[derive(Debug)]
pub(crate) struct LayoutRetention {
    /// Where the compaction's output stands, which decides whether bytes rows
    /// can be dropped.
    placement: CompactionPlacement,
    revised_chains: RevisedChains,
    /// What the compaction knows about the current chain, once its first row
    /// has arrived.
    chain: Option<ChainRetention>,
}

#[derive(Debug)]
struct ChainRetention {
    /// Whether a revision in the basis refers to the chain.
    referenced: bool,
    /// The length of the extents of the chain's first layout row, once that
    /// row has arrived.
    first_layout_extents_bytes: Option<u64>,
}

impl LayoutRetention {
    fn push(&mut self, row: MetadataRow) -> Result<Option<MetadataRow>> {
        let content_id = match &row {
            MetadataRow::ContentLayout(layout) => &layout.content_id,
            MetadataRow::ChainBytes(bytes) => &bytes.content_id,
            _ => return Ok(Some(row)),
        };
        let chain = self.chain.get_or_insert_with(|| ChainRetention {
            referenced: self.revised_chains.refer_to(content_id),
            first_layout_extents_bytes: None,
        });
        let window = match self.placement {
            CompactionPlacement::Base { window, .. } => Some(window),
            CompactionPlacement::Delta { .. } => None,
        };
        // Every compaction checks a bytes row's bounds, including a row
        // that it drops.
        let bytes_end = match &row {
            MetadataRow::ChainBytes(bytes) => Some(chain_bytes_row_end(bytes)?),
            _ => None,
        };
        if !chain.referenced && window == Some(BaseWindow::EveryRun) {
            return Ok(None);
        }
        match &row {
            MetadataRow::ContentLayout(layout) => {
                if chain.first_layout_extents_bytes.is_some() {
                    return Ok(None);
                }
                chain.first_layout_extents_bytes = Some(extents_bytes(self.placement, layout)?);
                Ok((chain.referenced || layout.layout.rows_bytes > 0).then_some(row))
            }
            MetadataRow::ChainBytes(_) => {
                if window.is_none() {
                    return Ok(Some(row));
                }
                let end = bytes_end.expect("a bytes row has an end");
                let kept = chain
                    .first_layout_extents_bytes
                    .is_none_or(|extents_bytes| end > extents_bytes);
                Ok(kept.then_some(row))
            }
            _ => Ok(Some(row)),
        }
    }

    fn close_group(&mut self) {
        self.chain = None;
    }
}

/// Returns the length of the extents of a chain's first layout row. A base
/// compaction drops bytes rows by that length, so it refuses a layout that a
/// reader would refuse.
fn extents_bytes(placement: CompactionPlacement, layout: &ContentLayoutRecord) -> Result<u64> {
    if let CompactionPlacement::Base { .. } = placement {
        layout.layout.validate(layout.size_bytes).map_err(|error| {
            CoreError::NamespaceCorrupt(format!(
                "the longest layout of content `{}` in a compaction's window is \
                 invalid ({error}); refusing to drop its bytes rows",
                layout.content_id
            ))
        })?;
    }
    Ok(layout.layout.extents_bytes())
}

/// Keeps every file, attribute, and access revision and every tombstone
/// event above the retention floor, and the newest at or below it, for each
/// inode.
///
/// Whole-state row keys sort each inode's rows newest first. The first row
/// at or below the floor is the inode's state at that floor, including a
/// cleared state, and the floor keeps no older history. The operator keeps the
/// rows of an inode in the trash like any other inode's, so a restore
/// restores the prior state, and a base compaction removes the rows of an
/// inode that an expired deletion hides before they reach the operator. The
/// operator processes this order without retaining the complete history.
///
/// Only an advance's manifest and a fork's active manifest raise a
/// manifest's floor, and every other publication copies its predecessor's
/// floor. An
/// advance's manifest includes the fold of what arrived, which the writer
/// publishes with its commits paused, so it folds every WAL object written
/// before it, and the writer validates every restore after it against the
/// new floor. So every restore that copied a revision the advance passed is
/// already folded into the basis
/// ([format section 10.3](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#103-row-retention-during-a-base-compaction)).
#[derive(Debug)]
pub(crate) struct WholeStateRetention {
    /// The version of the previous row at or below the floor. The inode has
    /// kept its newest row at or below the floor once this is set. It also
    /// catches two rows sharing one revision number: descending revision
    /// order puts any such pair next to each other, so one field sees them.
    previous_at_floor: Option<StateVersion>,
}

/// What orders one inode's whole-state rows newest first: a revision
/// number, or a tombstone event's position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StateVersion {
    Revision(u64),
    Event(DeltaPosition),
}

impl WholeStateRetention {
    fn push(
        &mut self,
        family: MetadataRowFamily,
        row: MetadataRow,
        floor_seq: CommitSeq,
    ) -> Result<Option<MetadataRow>> {
        let Some((inode_id, version, committed_seq)) = whole_state_version(&row) else {
            return Ok(Some(row));
        };
        if committed_seq > floor_seq {
            return Ok(Some(row));
        }
        // Writer invariant: one inode's whole-state rows are numbered
        // without gaps or repeats, so "the newest at or below the floor"
        // names exactly one row. Two rows sharing a number would make the
        // choice arbitrary and the drop unsafe; refuse to compact state that
        // violates it. A tombstone event's position is in its row key, so no
        // two events have the same position.
        if let Some(StateVersion::Revision(revision)) = self
            .previous_at_floor
            .filter(|previous| *previous == version)
        {
            let family = family.as_str();
            return Err(CoreError::NamespaceCorrupt(format!(
                "inode `{inode_id}` has two {family} rows at revision \
                 `{revision}` at or below the retention floor; refusing to drop rows"
            )));
        }
        if self.previous_at_floor.replace(version).is_some() {
            return Ok(None);
        }
        Ok(Some(row))
    }

    fn close_group(&mut self) {
        self.previous_at_floor = None;
    }
}

fn whole_state_version(row: &MetadataRow) -> Option<(InodeId, StateVersion, CommitSeq)> {
    match row {
        MetadataRow::FileRevision(record) => Some((
            record.inode_id,
            StateVersion::Revision(record.revision_no.0),
            record.committed_seq,
        )),
        MetadataRow::AttributesRevision(record) => Some((
            record.inode_id,
            StateVersion::Revision(record.attributes_revision_no.0),
            record.committed_seq,
        )),
        MetadataRow::AccessRevision(record) => Some((
            record.inode_id,
            StateVersion::Revision(record.access_revision_no.0),
            record.committed_seq,
        )),
        MetadataRow::Tombstone(record) => Some((
            record.root_inode_id,
            StateVersion::Event(record.position()),
            record.committed_seq,
        )),
        _ => None,
    }
}

/// Processes trash rows one deletion identity at a time.
///
/// The operator removes a listed row paired with its removal marker, and the
/// listed row of a deletion at or below the retention floor, which has
/// expired
/// ([format section 10.3](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#103-row-retention-during-a-base-compaction)).
/// Row-key order places the marker first, allowing one flag to determine
/// whether the listed row is retained.
#[derive(Debug)]
pub(crate) struct TrashRetention {
    /// Whether this deletion's removal marker has already arrived.
    revoked: bool,
}

impl TrashRetention {
    fn push(&mut self, row: MetadataRow, floor_seq: CommitSeq) -> Option<MetadataRow> {
        let MetadataRow::Trash(crate::metadata::TrashRecord {
            action,
            deletion_seq,
            ..
        }) = &row
        else {
            return Some(row);
        };
        match action {
            // Every removal marker goes; what this code determines is whether
            // the listed row goes with it.
            TrashRowAction::Removed { .. } => {
                self.revoked = true;
                None
            }
            TrashRowAction::Listed { .. } if self.revoked || *deletion_seq <= floor_seq => None,
            TrashRowAction::Listed { .. } => Some(row),
        }
    }

    fn close_group(&mut self) {
        self.revoked = false;
    }
}

/// Applies the binding rule to one binding index, whose keys sort each
/// edge's rows newest first.
///
/// An edge's rows in the slot index are of two kinds: binding events, which
/// both indexes store, and summary rows, which the slot index alone stores.
/// For each edge and each kind, the operator keeps every row above the floor
/// and the kind's first row at or below it, which is the newest at or below
/// the floor, and drops the kind's later rows. When the edge's first binding
/// event at or below the floor is unbound, the edge was unbound at the
/// floor, so the operator drops the edge's rows of both kinds at or below
/// it. The child index stores binding events alone, so the rule reads the
/// same there with one kind. Both indexes keep or drop each binding event
/// the same way
/// ([format section 10.3](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#103-row-retention-during-a-base-compaction)).
///
/// A summary row exists only while its edge is bound, so a summary row that
/// arrives before the edge's first binding event at or below the floor
/// belongs to a binding that is still in place at the floor.
#[derive(Debug, Default)]
pub(crate) struct BindingRetention {
    /// The state of the edge at the floor, once the edge's first binding
    /// event at or below the floor has arrived.
    floor_event: Option<FloorEvent>,
    /// Whether the edge's first summary row at or below the floor has
    /// arrived.
    floor_summary_seen: bool,
    /// The parent, name, and child of the last edge bound at the floor in
    /// this index. The slot index keeps one slot's edges adjacent and the
    /// child index keeps one child's edges adjacent, so a second edge bound
    /// in the same slot, or for the same child, is always compared with this
    /// one.
    last_bound_edge: Option<(InodeId, NameKey, InodeId)>,
}

/// An edge's binding event at the floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FloorEvent {
    Bound,
    Unbound,
}

impl BindingRetention {
    fn push(
        &mut self,
        family: MetadataRowFamily,
        row: MetadataRow,
        floor_seq: CommitSeq,
    ) -> Result<Option<MetadataRow>> {
        let MetadataRow::DirentryBinding(binding) = &row else {
            return Ok(Some(row));
        };
        if binding.committed_seq > floor_seq {
            return Ok(Some(row));
        }
        if !binding.is_binding_event() {
            let keep = self.floor_event != Some(FloorEvent::Unbound) && !self.floor_summary_seen;
            self.floor_summary_seen = true;
            return Ok(keep.then_some(row));
        }
        if self.floor_event.is_some() {
            return Ok(None);
        }
        if !binding.is_bound() {
            self.floor_event = Some(FloorEvent::Unbound);
            return Ok(None);
        }
        self.floor_event = Some(FloorEvent::Bound);
        self.refuse_a_second_bound_edge(family, binding)?;
        Ok(Some(row))
    }

    /// Refuses a second edge bound at the floor in the slot of the last
    /// bound edge, in the slot index, or for its child, in the child index.
    /// Commit validation allows one child per slot and one parent per child.
    fn refuse_a_second_bound_edge(
        &mut self,
        family: MetadataRowFamily,
        binding: &DirentryBindingRecord,
    ) -> Result<()> {
        if let Some((parent_inode_id, name_key, child_inode_id)) = &self.last_bound_edge {
            let same_slot =
                *parent_inode_id == binding.parent_inode_id && *name_key == binding.name_key;
            let same_child = *child_inode_id == binding.child_inode_id;
            if family == MetadataRowFamily::DirentryBindings && same_slot {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "parent `{parent_inode_id}` binds name `{name_key}` to children \
                     `{child_inode_id}` and `{}` at or below the retention floor; refusing to \
                     drop rows",
                    binding.child_inode_id
                )));
            }
            if family == MetadataRowFamily::DirentryBindingsByChild && same_child {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "child `{child_inode_id}` is bound as `{name_key}` under parent \
                     `{parent_inode_id}` and as `{}` under parent `{}` at or below the retention \
                     floor; refusing to drop rows",
                    binding.name_key, binding.parent_inode_id
                )));
            }
        }
        self.last_bound_edge = Some((
            binding.parent_inode_id,
            binding.name_key.clone(),
            binding.child_inode_id,
        ));
        Ok(())
    }

    fn close_group(&mut self) {
        self.floor_event = None;
        self.floor_summary_seen = false;
    }
}

/// One set of families the engine compacts and judges together, and how it
/// groups their rows while doing it.
pub(crate) struct RetentionCluster {
    pub(crate) families: &'static [MetadataRowFamily],
    pub(crate) locality: LocalityGrouping,
    pub(crate) rule: RetentionRule,
}

// Both indexes put an edge's parent, name, and child ahead of its position, so
// positions run newest first within one edge.
const BINDINGS_CLUSTERS: [RetentionCluster; 2] = [
    RetentionCluster {
        families: &[MetadataRowFamily::DirentryBindings],
        locality: LocalityGrouping::LeadingKeyComponents(3),
        rule: RetentionRule::Bindings,
    },
    RetentionCluster {
        families: &[MetadataRowFamily::DirentryBindingsByChild],
        locality: LocalityGrouping::LeadingKeyComponents(3),
        rule: RetentionRule::Bindings,
    },
];

/// A family no rule ever drops a row from, rewritten in key order.
const fn row_cluster(families: &'static [MetadataRowFamily]) -> RetentionCluster {
    RetentionCluster {
        families,
        locality: LocalityGrouping::Row,
        rule: RetentionRule::KeepEveryRow,
    }
}

// A layout row and a bytes row of one chain both put the chain's content ID
// first, and `ContentLayouts` sorts before `ChainBytes`, so a chain's layout
// rows arrive before its bytes rows.
const LAYOUT_CLUSTERS: [RetentionCluster; 1] = [RetentionCluster {
    families: &[
        MetadataRowFamily::ContentLayouts,
        MetadataRowFamily::ChainBytes,
    ],
    locality: LocalityGrouping::LeadingKeyComponents(1),
    rule: RetentionRule::Layouts,
}];
const INODE_CLUSTERS: [RetentionCluster; 1] = [row_cluster(&[MetadataRowFamily::Inodes])];
const TOMBSTONE_CLUSTERS: [RetentionCluster; 1] = [RetentionCluster {
    families: &[MetadataRowFamily::Tombstones],
    locality: LocalityGrouping::LeadingKeyComponents(1),
    rule: RetentionRule::WholeState,
}];
const COMMIT_CLUSTERS: [RetentionCluster; 3] = [
    RetentionCluster {
        families: &[MetadataRowFamily::Commits],
        locality: LocalityGrouping::Row,
        rule: RetentionRule::CommitHistory,
    },
    RetentionCluster {
        families: &[MetadataRowFamily::CommitReceipts],
        locality: LocalityGrouping::Row,
        rule: RetentionRule::CommitHistory,
    },
    RetentionCluster {
        families: &[MetadataRowFamily::Merges],
        locality: LocalityGrouping::Row,
        rule: RetentionRule::CommitHistory,
    },
];
const TRASH_CLUSTERS: [RetentionCluster; 1] = [RetentionCluster {
    families: &[MetadataRowFamily::Trash],
    locality: LocalityGrouping::LeadingKeyComponents(2),
    rule: RetentionRule::Trash,
}];
const REVISION_CLUSTERS: [RetentionCluster; 1] = [RetentionCluster {
    families: &[MetadataRowFamily::FileRevisions],
    locality: LocalityGrouping::LeadingKeyComponents(1),
    rule: RetentionRule::WholeState,
}];
const ATTRIBUTE_CLUSTERS: [RetentionCluster; 1] = [RetentionCluster {
    families: &[MetadataRowFamily::AttributesRevisions],
    locality: LocalityGrouping::LeadingKeyComponents(1),
    rule: RetentionRule::WholeState,
}];
const ACCESS_CLUSTERS: [RetentionCluster; 1] = [RetentionCluster {
    families: &[MetadataRowFamily::AccessRevisions],
    locality: LocalityGrouping::LeadingKeyComponents(1),
    rule: RetentionRule::WholeState,
}];

pub(crate) fn retention_clusters(group: MetadataFamilyGroup) -> &'static [RetentionCluster] {
    match group {
        MetadataFamilyGroup::Bindings => &BINDINGS_CLUSTERS,
        MetadataFamilyGroup::FileRevisions => &REVISION_CLUSTERS,
        MetadataFamilyGroup::Inodes => &INODE_CLUSTERS,
        MetadataFamilyGroup::Tombstones => &TOMBSTONE_CLUSTERS,
        MetadataFamilyGroup::Trash => &TRASH_CLUSTERS,
        MetadataFamilyGroup::Commits => &COMMIT_CLUSTERS,
        MetadataFamilyGroup::ContentLayouts => &LAYOUT_CLUSTERS,
        MetadataFamilyGroup::AttributesRevisions => &ATTRIBUTE_CLUSTERS,
        MetadataFamilyGroup::AccessRevisions => &ACCESS_CLUSTERS,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use loonfs_types::format::manifest::ChainBytesRecord;
    use loonfs_types::ROOT_INODE_ID;
    use loonfs_types::{
        AccessRevisionNo, AttributesRevisionNo, DisplayName, InodeId, NameKey, RevisionNo,
    };
    use std::assert_matches;

    fn base() -> CompactionPlacement {
        CompactionPlacement::Base {
            output_seq: floor(),
            window: super::super::plan::BaseWindow::EveryRun,
        }
    }

    /// A layout row of `size_bytes` whose one whole extent stores the first
    /// `extents_bytes` bytes, and whose rows extent is the rest.
    fn layout_row(
        content_id: &loonfs_types::ContentId,
        size_bytes: u64,
        extents_bytes: u64,
        committed_seq: u64,
    ) -> MetadataRow {
        use loonfs_types::{ContentExtent, ContentLayout, ExtentObject};
        let extents = (extents_bytes > 0)
            .then(|| ContentExtent {
                content_id: content_id.clone(),
                object: ExtentObject::Whole {},
                object_bytes: extents_bytes,
                object_checksum: loonfs_types::Checksum::crc64nvme(b"x"),
                offset: 0,
                length: extents_bytes,
            })
            .into_iter()
            .collect();
        MetadataRow::ContentLayout(ContentLayoutRecord {
            content_id: content_id.clone(),
            committed_seq: CommitSeq(committed_seq),
            size_bytes,
            layout: ContentLayout {
                creator_namespace_id: loonfs_types::NamespaceId::parse("creator")
                    .expect("namespace"),
                extents,
                rows_bytes: size_bytes - extents_bytes,
            },
        })
    }

    fn bytes_row(content_id: &loonfs_types::ContentId, offset: u64, length: usize) -> MetadataRow {
        MetadataRow::ChainBytes(ChainBytesRecord {
            content_id: content_id.clone(),
            offset,
            committed_seq: CommitSeq(1),
            bytes: vec![7; length],
        })
    }

    /// Pushes each of `chains` through a layout operator for `placement` and
    /// `revised_chains`, one chain at a time with its rows in stream order
    /// (layout rows, longest first, then bytes rows by offset), and returns
    /// the rows it keeps.
    fn retained_layouts(
        placement: CompactionPlacement,
        revised_chains: RevisedChains,
        chains: &[&[MetadataRow]],
    ) -> Vec<MetadataRow> {
        let mut operator = RetentionRule::Layouts.operator(placement, revised_chains);
        let mut kept = Vec::new();
        for rows in chains {
            operator.close_group();
            for row in rows.iter() {
                let family = match row {
                    MetadataRow::ContentLayout(_) => MetadataRowFamily::ContentLayouts,
                    _ => MetadataRowFamily::ChainBytes,
                };
                if let Some((_, row)) = operator.push(family, row.clone(), floor()).expect("push") {
                    kept.push(row);
                }
            }
        }
        kept
    }

    /// Checks that every compaction keeps each chain's first layout row, that
    /// a base compaction drops the bytes rows that end at or before the end of
    /// that layout's extents, and that any other compaction, or a chain with
    /// no layout row, keeps every bytes row.
    #[test]
    fn the_layout_rule_keeps_first_layouts_and_the_bytes_rows_no_object_stores() {
        let folded =
            loonfs_types::ContentId::parse("con_00000000000000000000000001").expect("content");
        let unfolded =
            loonfs_types::ContentId::parse("con_00000000000000000000000002").expect("content");
        // The longest layout stores 4 bytes in an object and 2 in rows.
        let longest = layout_row(&folded, 6, 4, 3);
        let stored = bytes_row(&folded, 0, 3);
        let ends_at_the_extents = bytes_row(&folded, 1, 3);
        let crosses_the_extents = bytes_row(&folded, 3, 3);
        let starts_at_the_extents = bytes_row(&folded, 4, 2);
        let without_layout = bytes_row(&unfolded, 0, 2);
        let folded_rows = [
            longest.clone(),
            layout_row(&folded, 3, 0, 1),
            stored.clone(),
            ends_at_the_extents.clone(),
            crosses_the_extents.clone(),
            starts_at_the_extents.clone(),
        ];
        // The chain without a layout follows the other chain, so its row
        // shows that the operator forgets a chain's layout at its group's end.
        let chains: [&[MetadataRow]; 2] = [&folded_rows, std::slice::from_ref(&without_layout)];
        assert_eq!(
            retained_layouts(base(), RevisedChains::All, &chains),
            [
                longest.clone(),
                crosses_the_extents.clone(),
                starts_at_the_extents.clone(),
                without_layout.clone(),
            ]
        );
        assert_eq!(
            retained_layouts(
                CompactionPlacement::Delta {
                    output_seq: floor()
                },
                RevisedChains::All,
                &chains
            ),
            [
                longest,
                stored,
                ends_at_the_extents,
                crosses_the_extents,
                starts_at_the_extents,
                without_layout,
            ]
        );
    }

    /// Checks that a base compaction of every run drops every row of a chain
    /// that no revision refers to. Also checks that a base compaction whose
    /// window leaves out newer runs keeps such a chain's longest layout and
    /// its rows when that layout has a rows extent, and drops the layout rows
    /// and the rows that the objects store when it doesn't. A chain with no
    /// layout row keeps its rows there, and a referenced chain keeps its
    /// longest layout and the rows past its objects.
    #[test]
    fn an_unreferenced_chain_keeps_its_rows_only_with_a_layout_that_reads_them() {
        let content_id = |number: u8| {
            loonfs_types::ContentId::parse(format!("con_{number:026}")).expect("content")
        };
        let (in_rows, in_objects, unlaid, referenced) =
            (content_id(1), content_id(2), content_id(3), content_id(4));
        let revised_chains = || {
            let mut filter = BloomFilter::new(1, 0);
            filter
                .insert(referenced.as_str().as_bytes())
                .expect("the filter has room");
            RevisedChains::Filter(filter)
        };
        // `in_rows` has a 3-byte row, then a 2-byte row, each with a layout of
        // rows alone.
        let rows_layout = layout_row(&in_rows, 5, 0, 2);
        let rows = [bytes_row(&in_rows, 0, 3), bytes_row(&in_rows, 3, 2)];
        // `in_objects` has a layout of 6 bytes in an object, a stale row
        // below that, and a row that ends past it.
        let objects_layout = layout_row(&in_objects, 6, 6, 3);
        let stale = bytes_row(&in_objects, 0, 3);
        let ends_past = bytes_row(&in_objects, 5, 3);
        let unlaid_row = bytes_row(&unlaid, 0, 2);
        let referenced_layout = layout_row(&referenced, 4, 2, 1);
        let referenced_rows = [bytes_row(&referenced, 0, 2), bytes_row(&referenced, 2, 2)];
        let in_rows_chain = [
            rows_layout.clone(),
            layout_row(&in_rows, 3, 0, 1),
            rows[0].clone(),
            rows[1].clone(),
        ];
        let in_objects_chain = [
            objects_layout,
            layout_row(&in_objects, 3, 0, 1),
            stale,
            ends_past.clone(),
        ];
        let referenced_chain = [
            referenced_layout.clone(),
            referenced_rows[0].clone(),
            referenced_rows[1].clone(),
        ];
        let chains: [&[MetadataRow]; 4] = [
            &in_rows_chain,
            &in_objects_chain,
            std::slice::from_ref(&unlaid_row),
            &referenced_chain,
        ];
        let oldest_runs = CompactionPlacement::Base {
            output_seq: floor(),
            window: BaseWindow::OldestRuns,
        };

        assert_eq!(
            retained_layouts(oldest_runs, revised_chains(), &chains),
            [
                rows_layout,
                rows[0].clone(),
                rows[1].clone(),
                ends_past,
                unlaid_row.clone(),
                referenced_layout.clone(),
                referenced_rows[1].clone(),
            ]
        );
        assert_eq!(
            retained_layouts(base(), revised_chains(), &chains),
            [referenced_layout, referenced_rows[1].clone()]
        );
    }

    /// Checks that a base compaction refuses a bytes row whose end overflows,
    /// whether or not its chain has a layout row in the window, and a longest
    /// layout that a reader would refuse, as corruption.
    #[test]
    fn a_base_compaction_refuses_a_bytes_row_or_a_layout_it_cannot_measure() {
        let content_id = loonfs_types::ContentId::generate();
        let mut operator = RetentionRule::Layouts.operator(base(), RevisedChains::All);
        operator
            .push(
                MetadataRowFamily::ContentLayouts,
                layout_row(&content_id, 6, 4, 3),
                floor(),
            )
            .expect("a valid layout is kept");
        let overflowing = bytes_row(&content_id, u64::MAX, 1);
        let error = operator
            .push(MetadataRowFamily::ChainBytes, overflowing.clone(), floor())
            .expect_err("a bytes row past the largest offset is refused");
        assert_matches!(error, CoreError::NamespaceCorrupt(_));

        operator.close_group();
        let error = operator
            .push(MetadataRowFamily::ChainBytes, overflowing, floor())
            .expect_err("a bytes row past the largest offset without a layout is refused");
        assert_matches!(error, CoreError::NamespaceCorrupt(_));

        operator.close_group();
        let mut short = layout_row(&content_id, 6, 4, 3);
        if let MetadataRow::ContentLayout(layout) = &mut short {
            layout.size_bytes = 7;
        }
        let error = operator
            .push(MetadataRowFamily::ContentLayouts, short, floor())
            .expect_err("a layout whose lengths don't add up is refused");
        assert_matches!(error, CoreError::NamespaceCorrupt(_));
    }

    /// Checks that a base compaction of every run refuses an empty bytes row,
    /// a row longer than `MAX_WAL_INLINE_CONTENT_BYTES`, and a row whose end
    /// overflows, as corruption, even for a chain that no revision refers
    /// to, whose rows it drops. A row of exactly the largest length is
    /// dropped without an error.
    #[test]
    fn a_base_compaction_checks_the_rows_of_a_chain_it_drops() {
        use loonfs_types::format::wal::MAX_WAL_INLINE_CONTENT_BYTES;
        let content_id = loonfs_types::ContentId::generate();
        let unreferenced = || RevisedChains::Filter(BloomFilter::new(1, 0));
        let push = |row: MetadataRow| {
            let mut operator = RetentionRule::Layouts.operator(base(), unreferenced());
            let layout = operator
                .push(
                    MetadataRowFamily::ContentLayouts,
                    layout_row(&content_id, 6, 0, 3),
                    floor(),
                )
                .expect("a valid layout");
            assert_eq!(layout, None, "the unreferenced chain's layout is dropped");
            operator.push(MetadataRowFamily::ChainBytes, row, floor())
        };
        for (case, row) in [
            ("empty", bytes_row(&content_id, 0, 0)),
            (
                "too long",
                bytes_row(&content_id, 0, MAX_WAL_INLINE_CONTENT_BYTES + 1),
            ),
            ("overflowing", bytes_row(&content_id, u64::MAX, 1)),
        ] {
            let error = push(row).expect_err(case);
            assert_matches!(error, CoreError::NamespaceCorrupt(_), "{case}");
        }
        assert_eq!(
            push(bytes_row(&content_id, 0, MAX_WAL_INLINE_CONTENT_BYTES)).expect("the largest row"),
            None
        );
    }

    const WHOLE_STATE_FAMILIES: [MetadataRowFamily; 3] = [
        MetadataRowFamily::FileRevisions,
        MetadataRowFamily::AttributesRevisions,
        MetadataRowFamily::AccessRevisions,
    ];

    fn floor() -> CommitSeq {
        CommitSeq(100)
    }

    fn whole_state_row(
        family: MetadataRowFamily,
        inode: u64,
        revision: u64,
        committed_seq: u64,
    ) -> MetadataRow {
        let commit_id =
            loonfs_types::CommitId::parse(format!("c_row_{committed_seq}")).expect("commit id");
        match family {
            MetadataRowFamily::AccessRevisions => {
                MetadataRow::AccessRevision(crate::metadata::AccessRevisionRecord {
                    inode_id: InodeId(u128::from(inode)),
                    access_revision_no: AccessRevisionNo(revision),
                    committed_seq: CommitSeq(committed_seq),
                    commit_id,
                    delta_index: 0,
                    committed_by: loonfs_types::ActorId::loonfs(),
                    committed_at_ms: 1_000 + committed_seq,
                    boundary: false,
                    grants: Default::default(),
                })
            }
            MetadataRowFamily::FileRevisions => {
                MetadataRow::FileRevision(crate::metadata::RevisionRecord {
                    inode_id: InodeId(u128::from(inode)),
                    revision_no: RevisionNo(revision),
                    committed_seq: CommitSeq(committed_seq),
                    commit_id,
                    committed_by: loonfs_types::ActorId::loonfs(),
                    committed_at_ms: 1_000 + committed_seq,
                    delta_index: 0,
                    content_ref: loonfs_types::ContentRef::blob_v1(
                        loonfs_types::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                            .expect("content id"),
                        b"body",
                        loonfs_types::ChecksumAlgorithm::Crc64nvme,
                    ),
                })
            }
            _ => MetadataRow::AttributesRevision(crate::metadata::AttributesRevisionRecord {
                inode_id: InodeId(u128::from(inode)),
                attributes_revision_no: AttributesRevisionNo(revision),
                committed_seq: CommitSeq(committed_seq),
                commit_id,
                delta_index: 0,
                committed_by: loonfs_types::ActorId::loonfs(),
                committed_at_ms: 1_000 + committed_seq,
                attributes: Default::default(),
            }),
        }
    }

    /// A binding row of the file `child` named `name` under `parent`, at
    /// `seq`, of the binding that the bind at `bind_seq` established.
    fn binding_row(
        parent: u64,
        name: &str,
        child: u64,
        seq: u64,
        bind_seq: u64,
        bound: bool,
    ) -> MetadataRow {
        let mut record = crate::test_support::binding_row(parent, name, child, seq);
        record.bind_position.committed_seq = CommitSeq(bind_seq);
        if !bound {
            record.state = loonfs_types::format::manifest::DirentryBindingState::Unbound {};
        }
        MetadataRow::DirentryBinding(record)
    }

    fn bind_row(parent: u64, name: &str, child: u64, bind_seq: u64) -> MetadataRow {
        binding_row(parent, name, child, bind_seq, bind_seq, true)
    }

    fn summary_row(child: u64, seq: u64, bind_seq: u64) -> MetadataRow {
        binding_row(7, "a.txt", child, seq, bind_seq, true)
    }

    fn unbind_row(child: u64, seq: u64, bind_seq: u64) -> MetadataRow {
        binding_row(7, "a.txt", child, seq, bind_seq, false)
    }

    /// Runs `rows` through the retention rule of `family`'s cluster in key
    /// order, as a base compaction does, and returns the rows it keeps.
    fn retained(
        group: MetadataFamilyGroup,
        family: MetadataRowFamily,
        mut rows: Vec<MetadataRow>,
    ) -> Vec<MetadataRow> {
        use super::super::run_iterator::locality_of;
        if family == MetadataRowFamily::DirentryBindingsByChild {
            rows.retain(|row| {
                matches!(row, MetadataRow::DirentryBinding(binding) if binding.is_binding_event())
            });
        }
        rows.sort_by_key(|row| row.row_key_for_family(family));
        let cluster = retention_clusters(group)
            .iter()
            .find(|cluster| cluster.families.contains(&family))
            .expect("a cluster compacts the family");
        let mut operator = cluster.rule.operator(base(), RevisedChains::All);
        let mut locality: Option<String> = None;
        let mut kept = Vec::new();
        for row in rows {
            let key = row.row_key_for_family(family);
            let row_locality = locality_of(family, &key, cluster.locality);
            if locality.as_deref() != Some(row_locality) {
                operator.close_group();
                locality = Some(row_locality.to_owned());
            }
            if let Some((_, row)) = operator.push(family, row, floor()).expect("push") {
                kept.push(row);
            }
        }
        kept
    }

    /// Checks that a whole-state row above the floor stays, and that the row
    /// kept at the floor is the newest at or below it.
    #[test]
    fn a_whole_state_row_leaves_only_at_or_below_the_floor() {
        let floor = CommitSeq(40);
        for family in WHOLE_STATE_FAMILIES {
            let mut operator = RetentionRule::WholeState.operator(base(), RevisedChains::All);
            let mut kept = Vec::new();
            // Newest first: three above the floor, then two at or below it.
            for (revision, committed_seq) in [(5u64, 99u64), (4, 50), (3, 41), (2, 40), (1, 39)] {
                if let Some((_, row)) = operator
                    .push(
                        family,
                        whole_state_row(family, 7, revision, committed_seq),
                        floor,
                    )
                    .expect("push")
                {
                    kept.push(row);
                }
            }
            assert_eq!(
                kept,
                vec![
                    whole_state_row(family, 7, 5, 99),
                    whole_state_row(family, 7, 4, 50),
                    whole_state_row(family, 7, 3, 41),
                    whole_state_row(family, 7, 2, 40),
                ],
                "{family:?}"
            );
        }
    }

    #[test]
    fn two_whole_state_rows_at_one_revision_below_the_floor_are_refused() {
        for family in WHOLE_STATE_FAMILIES {
            let mut operator = RetentionRule::WholeState.operator(base(), RevisedChains::All);
            operator
                .push(family, whole_state_row(family, 7, 5, 50), floor())
                .expect("the first row at the floor is kept");
            let error = operator
                .push(family, whole_state_row(family, 7, 5, 49), floor())
                .expect_err("a repeated revision at the floor is refused");
            assert!(error
                .to_string()
                .contains(&format!("two {} rows at revision", family.as_str())));
        }
    }

    fn trash_row(deletion_seq: u64, action: TrashRowAction) -> MetadataRow {
        MetadataRow::Trash(crate::metadata::TrashRecord {
            root_inode_id: InodeId(9),
            deletion_seq: CommitSeq(deletion_seq),
            action,
        })
    }

    fn listed(deletion_seq: u64) -> MetadataRow {
        trash_row(
            deletion_seq,
            TrashRowAction::Listed {
                root_kind: loonfs_types::InodeKind::Directory,
                deleted_at_ms: 1_000,
                deleted_by: loonfs_types::ActorId::loonfs(),
                deleted_binding: loonfs_types::format::manifest::DeletedBinding {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: loonfs_types::NameKey::parse("deleted").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("deleted")
                        .expect("valid display name"),
                },
            },
        )
    }

    #[test]
    fn a_cancelled_deletion_leaves_and_a_live_one_stays() {
        // The floor is below the deletion, so only a removal marker removes
        // its listed row.
        let mut operator = RetentionRule::Trash.operator(base(), RevisedChains::All);
        let removed = trash_row(
            3,
            TrashRowAction::Removed {
                removed_seq: CommitSeq(4),
            },
        );
        assert!(operator
            .push(MetadataRowFamily::Trash, removed, CommitSeq(0))
            .expect("push")
            .is_none());
        assert!(operator
            .push(MetadataRowFamily::Trash, listed(3), CommitSeq(0))
            .expect("push")
            .is_none());

        operator.close_group();
        assert!(
            operator
                .push(MetadataRowFamily::Trash, listed(3), CommitSeq(0))
                .expect("push")
                .is_some(),
            "the next deletion is decided on its own markers, not the previous one's"
        );
    }

    /// Checks that a listed row at or below the floor leaves, and that one
    /// above it stays.
    #[test]
    fn a_listed_row_leaves_at_or_below_the_floor() {
        let mut operator = RetentionRule::Trash.operator(base(), RevisedChains::All);
        let mut kept = Vec::new();
        for deletion_seq in [39, 40, 41, 99] {
            operator.close_group();
            if let Some((_, row)) = operator
                .push(
                    MetadataRowFamily::Trash,
                    listed(deletion_seq),
                    CommitSeq(40),
                )
                .expect("push")
            {
                kept.push(row);
            }
        }
        assert_eq!(kept, vec![listed(41), listed(99)]);
    }

    /// Checks that both binding indexes keep an edge's rows above the floor
    /// and its newest bound row at or below it, reading the edge newest
    /// first, and that a root's tombstone events follow the same rule.
    #[test]
    fn binding_and_tombstone_histories_keep_their_floor_rows_newest_first() {
        // An edge bound at 50, unbound at 60, bound again at 70 and 120.
        let edge = vec![
            bind_row(7, "a.txt", 42, 50),
            unbind_row(42, 60, 50),
            bind_row(7, "a.txt", 42, 70),
            unbind_row(42, 110, 70),
            bind_row(7, "a.txt", 42, 120),
        ];
        for family in [
            MetadataRowFamily::DirentryBindings,
            MetadataRowFamily::DirentryBindingsByChild,
        ] {
            assert_eq!(
                retained(MetadataFamilyGroup::Bindings, family, edge.clone()),
                vec![
                    bind_row(7, "a.txt", 42, 120),
                    unbind_row(42, 110, 70),
                    bind_row(7, "a.txt", 42, 70),
                ],
                "{family:?}"
            );
        }
        let event = |seq: u64, delta_index: u32, set: bool| {
            MetadataRow::Tombstone(crate::metadata::SubtreeTombstoneRecord {
                root_inode_id: InodeId(42),
                committed_seq: CommitSeq(seq),
                delta_index,
                commit_id: crate::test_support::binding_commit_id(),
                action: if set {
                    crate::metadata::TombstoneRowAction::Set {
                        root_kind: loonfs_types::InodeKind::File,
                        deleted_binding: loonfs_types::format::manifest::DeletedBinding {
                            parent_inode_id: InodeId(7),
                            name_key: NameKey::parse("a.txt").expect("name key"),
                            display_name: DisplayName::parse("a.txt").expect("display name"),
                        },
                    }
                } else {
                    crate::metadata::TombstoneRowAction::Revoke {
                        target: loonfs_types::format::manifest::DeltaPosition {
                            committed_seq: CommitSeq(seq - 1),
                            delta_index: 0,
                        },
                    }
                },
                committed_by: loonfs_types::ActorId::loonfs(),
                committed_at_ms: 0,
            })
        };
        let tombstone = |seq: u64, set: bool| event(seq, 0, set);
        let events = vec![
            tombstone(40, true),
            tombstone(41, false),
            tombstone(90, true),
            tombstone(91, false),
            tombstone(130, true),
        ];
        assert_eq!(
            retained(
                MetadataFamilyGroup::Tombstones,
                MetadataRowFamily::Tombstones,
                events
            ),
            vec![tombstone(130, true), tombstone(91, false)]
        );
        // If a restore and a new deletion of the root are in one commit at or
        // below the floor, the later event is the root's state at the floor.
        assert_eq!(
            retained(
                MetadataFamilyGroup::Tombstones,
                MetadataRowFamily::Tombstones,
                vec![event(50, 0, false), event(50, 2, true)]
            ),
            vec![event(50, 2, true)]
        );
    }

    /// Checks that an edge with summary rows above, at, and below the floor
    /// keeps its rows above the floor and the floor row of each kind, so the
    /// child index and the slot index keep the same binding events.
    #[test]
    fn an_edge_keeps_the_floor_row_of_each_kind() {
        // Bound at 20, written at 30, 40, 90, and 130, with the floor at 100.
        let edge = vec![
            bind_row(7, "a.txt", 42, 20),
            summary_row(42, 30, 20),
            summary_row(42, 40, 20),
            summary_row(42, 90, 20),
            summary_row(42, 130, 20),
        ];
        assert_eq!(
            retained(
                MetadataFamilyGroup::Bindings,
                MetadataRowFamily::DirentryBindings,
                edge.clone()
            ),
            vec![
                summary_row(42, 130, 20),
                summary_row(42, 90, 20),
                bind_row(7, "a.txt", 42, 20),
            ]
        );
        assert_eq!(
            retained(
                MetadataFamilyGroup::Bindings,
                MetadataRowFamily::DirentryBindingsByChild,
                edge
            ),
            vec![bind_row(7, "a.txt", 42, 20)]
        );
    }

    /// Checks that an edge whose binding event at the floor is unbound loses
    /// its rows of both kinds at or below the floor, and keeps the rows above
    /// it.
    #[test]
    fn an_unbound_floor_row_drops_the_edges_history() {
        let edge = vec![
            bind_row(7, "a.txt", 42, 20),
            summary_row(42, 30, 20),
            unbind_row(42, 50, 20),
            bind_row(7, "a.txt", 42, 110),
            summary_row(42, 120, 110),
        ];
        for family in [
            MetadataRowFamily::DirentryBindings,
            MetadataRowFamily::DirentryBindingsByChild,
        ] {
            let mut expected = vec![summary_row(42, 120, 110), bind_row(7, "a.txt", 42, 110)];
            if family == MetadataRowFamily::DirentryBindingsByChild {
                expected.remove(0);
            }
            assert_eq!(
                retained(MetadataFamilyGroup::Bindings, family, edge.clone()),
                expected,
                "{family:?}"
            );
        }
    }

    #[test]
    fn two_children_bound_in_one_slot_at_the_floor_are_refused() {
        let mut operator = RetentionRule::Bindings.operator(base(), RevisedChains::All);
        assert!(operator
            .push(
                MetadataRowFamily::DirentryBindings,
                bind_row(7, "a.txt", 2, 20),
                floor(),
            )
            .expect("push")
            .is_some());
        operator.close_group();
        let error = operator
            .push(
                MetadataRowFamily::DirentryBindings,
                bind_row(7, "a.txt", 3, 10),
                floor(),
            )
            .expect_err("a second child bound in the slot at the floor is refused");
        assert_matches!(error, CoreError::NamespaceCorrupt(_));
        assert!(
            error
                .to_string()
                .contains(&format!("children `{}` and `{}`", InodeId(2), InodeId(3))),
            "the error must name both children, got: {error}"
        );
    }

    #[test]
    fn two_edges_bound_for_one_child_at_the_floor_are_refused() {
        let mut operator = RetentionRule::Bindings.operator(base(), RevisedChains::All);
        for (parent, name, child) in [(9, "z.txt", 41), (7, "a.txt", 42)] {
            assert!(
                operator
                    .push(
                        MetadataRowFamily::DirentryBindingsByChild,
                        bind_row(parent, name, child, 20),
                        floor(),
                    )
                    .expect("push")
                    .is_some(),
                "one bound edge per child is kept"
            );
            operator.close_group();
        }
        let error = operator
            .push(
                MetadataRowFamily::DirentryBindingsByChild,
                bind_row(8, "b.txt", 42, 10),
                floor(),
            )
            .expect_err("a second edge bound for the child at the floor is refused");
        assert_matches!(error, CoreError::NamespaceCorrupt(_));
        assert!(
            error.to_string().contains(&format!(
                "as `a.txt` under parent `{}` and as `b.txt` under parent `{}`",
                InodeId(7),
                InodeId(8)
            )),
            "the error must name both edges, got: {error}"
        );
    }
}
