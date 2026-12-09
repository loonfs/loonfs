//! Metadata row families, the row union, and the record that each family
//! stores ([metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys)).

use crate::wal::WalCommitPayload;
use crate::{
    AccessGrants, AccessRevisionNo, Attributes, AttributesRevisionNo, CommitId, CommitSeq,
    ContentId, ContentRef, DisplayName, InodeId, InodeKind, NameKey, NamespaceId, RevisionNo,
};
use serde::{Deserialize, Serialize};

/// Selects a metadata row family and its durable lookup ordering.
///
/// See [metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum MetadataRowFamily {
    /// Stores inode identity, kind, and creation position.
    Inodes,
    /// Orders directory bindings by parent, name, and child, newest first
    /// within each edge, for path resolution and directory listings. Besides
    /// the binding events, each bound file edge has a summary row for every
    /// revision of the file.
    DirentryBindings,
    /// Re-indexes the binding events by child, newest first within each
    /// edge, for parent discovery.
    DirentryBindingsByChild,
    /// Stores file revisions newest-first within each inode.
    FileRevisions,
    /// Stores set and revoke events used to determine active subtree
    /// tombstones, newest first within each root.
    Tombstones,
    /// Lists the deletions that no restore has cancelled, derived from the
    /// tombstone family and ordered by deletion sequence. The trash listing
    /// reads the rows above the retention floor.
    Trash,
    /// Preserves commit idempotency evidence independently of retained WAL history.
    CommitReceipts,
    /// Stores each retained commit's record in sequence order.
    Commits,
    /// Lists the objects that store each chain, and the bytes of each
    /// layout's inline extent.
    ContentLayouts,
    /// Stores inode attribute revisions newest-first.
    ///
    /// Attributes are read only in this order, so the family has no secondary
    /// index and requires no cross-family parity check.
    AttributesRevisions,
    /// Stores inode access revisions newest-first.
    ///
    /// Access rows are read only in this order, so the family has no
    /// secondary index and requires no cross-family parity check.
    AccessRevisions,
    /// Indexes the namespace's merges by the fork that each one applied,
    /// newest first within each fork, derived from the commits' merge
    /// records.
    Merges,
}

impl MetadataRowFamily {
    /// Every row family in serialized declaration order.
    pub const ALL: [Self; 12] = [
        Self::Inodes,
        Self::DirentryBindings,
        Self::DirentryBindingsByChild,
        Self::FileRevisions,
        Self::Tombstones,
        Self::Trash,
        Self::CommitReceipts,
        Self::Commits,
        Self::ContentLayouts,
        Self::AttributesRevisions,
        Self::AccessRevisions,
        Self::Merges,
    ];

    /// Returns the snake-case name used in durable keys and serialized values.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Inodes => "inodes",
            Self::DirentryBindings => "direntry_bindings",
            Self::DirentryBindingsByChild => "direntry_bindings_by_child",
            Self::FileRevisions => "file_revisions",
            Self::Tombstones => "tombstones",
            Self::Trash => "trash",
            Self::CommitReceipts => "commit_receipts",
            Self::Commits => "commits",
            Self::ContentLayouts => "content_layouts",
            Self::AttributesRevisions => "attributes_revisions",
            Self::AccessRevisions => "access_revisions",
            Self::Merges => "merges",
        }
    }
}

/// Metadata families compacted together as one consistency unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum MetadataFamilyGroup {
    /// Directory bindings, their child index, and unbinds.
    Bindings,
    /// File revisions.
    FileRevisions,
    /// Inodes.
    Inodes,
    /// Tombstones.
    Tombstones,
    /// The trash.
    Trash,
    /// Commit records and their idempotency receipts, one row each per
    /// commit, and the merge index, one row per merge.
    Commits,
    /// Lists the objects that store each chain.
    ContentLayouts,
    /// Attributes.
    AttributesRevisions,
    /// Access rows.
    AccessRevisions,
}

impl MetadataFamilyGroup {
    /// Every family group in serialized declaration order.
    pub const ALL: [Self; 9] = [
        Self::Bindings,
        Self::FileRevisions,
        Self::Inodes,
        Self::Tombstones,
        Self::Trash,
        Self::Commits,
        Self::ContentLayouts,
        Self::AttributesRevisions,
        Self::AccessRevisions,
    ];

    /// Returns the snake-case name used in durable keys and serialized values.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bindings => "bindings",
            Self::FileRevisions => "file_revisions",
            Self::Inodes => "inodes",
            Self::Tombstones => "tombstones",
            Self::Trash => "trash",
            Self::Commits => "commits",
            Self::ContentLayouts => "content_layouts",
            Self::AttributesRevisions => "attributes_revisions",
            Self::AccessRevisions => "access_revisions",
        }
    }

    /// Returns the families this group compacts together.
    pub const fn families(self) -> &'static [MetadataRowFamily] {
        match self {
            Self::Bindings => &[
                MetadataRowFamily::DirentryBindings,
                MetadataRowFamily::DirentryBindingsByChild,
            ],
            Self::FileRevisions => &[MetadataRowFamily::FileRevisions],
            Self::Inodes => &[MetadataRowFamily::Inodes],
            Self::Tombstones => &[MetadataRowFamily::Tombstones],
            Self::Trash => &[MetadataRowFamily::Trash],
            Self::Commits => &[
                MetadataRowFamily::Commits,
                MetadataRowFamily::CommitReceipts,
                MetadataRowFamily::Merges,
            ],
            Self::ContentLayouts => &[MetadataRowFamily::ContentLayouts],
            Self::AttributesRevisions => &[MetadataRowFamily::AttributesRevisions],
            Self::AccessRevisions => &[MetadataRowFamily::AccessRevisions],
        }
    }
}

/// One metadata row stored in a segment.
///
/// See [metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MetadataRow {
    /// Establishes one inode's immutable identity and kind.
    Inode(InodeRecord),
    /// Stores the value of a directory edge at one delta position.
    DirentryBinding(DirentryBindingRecord),
    /// Publishes one immutable content revision for a file inode.
    FileRevision(RevisionRecord),
    /// Changes whether one root inode has an active subtree tombstone.
    Tombstone(SubtreeTombstoneRecord),
    /// Derived row used to list the trash.
    ///
    /// Applying a commit writes `listed` for each tombstone set and `removed` for
    /// each revoke. This lets trash listing use an ordered range scan
    /// instead of replaying all historical deletion events.
    Trash(TrashRecord),
    /// Preserves the evidence needed to respond to a retried logical commit.
    CommitReceipt(CommitReceiptRecord),
    /// One committed logical commit as its WAL record describes it, without inline bytes.
    /// The change feed and commit replay read this row.
    Commit(WalCommitPayload),
    /// Derived row that indexes one merge by the fork it applied.
    ///
    /// Applying a commit writes one for each commit that includes a merge
    /// record, so a lookup finds a fork's newest merge without reading commit
    /// rows.
    Merge(MergeIndexRecord),
    /// Lists the objects that store one chain as of a fold or commit, and
    /// the bytes of the layout's inline extent.
    ContentLayout(ContentLayoutRecord),
    /// Publishes one inode's complete attribute map at one revision.
    ///
    /// The row is whole state, not a change: a reader takes the newest row
    /// for an inode and needs nothing older. An inode with no row anywhere is
    /// at revision 0 with an empty map, so nothing is written until a caller
    /// writes an attribute.
    AttributesRevision(AttributesRevisionRecord),
    /// Publishes one inode's complete access state at one revision.
    ///
    /// Whole state, like an attribute revision: a reader takes the newest
    /// row for an inode. An inode with no row anywhere is at revision 0
    /// with no boundary and no grants.
    AccessRevision(AccessRevisionRecord),
}

/// One inode's immutable identity and creation metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InodeRecord {
    /// Namespace-scoped inode identity generated by the publishing writer.
    pub inode_id: InodeId,
    /// Classification fixed when the inode was created.
    pub inode_kind: InodeKind,
    /// Commit sequence that created the inode.
    pub committed_seq: CommitSeq,
    /// Commit ID associated with this row.
    pub commit_id: CommitId,
    /// Actor of the creating commit, as supplied by the application.
    pub committed_by: crate::ActorId,
    /// Wall-clock stamp of the creating commit, in Unix milliseconds.
    pub committed_at_ms: u64,
}

/// Stores one value of a directory edge: a binding event in both binding
/// indexes, or a revision summary in the slot index.
///
/// See [directory bindings](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#13-directory-bindings).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirentryBindingRecord {
    /// Directory containing the slot.
    pub parent_inode_id: InodeId,
    /// Canonical component used for lookup.
    pub name_key: NameKey,
    /// Child affected by this change.
    pub child_inode_id: InodeId,
    /// Classification copied from the child's inode.
    pub child_kind: InodeKind,
    /// Actor of the child's creating commit.
    pub child_created_by: crate::ActorId,
    /// Unix milliseconds of the child's creating commit.
    pub child_created_at_ms: u64,
    /// Commit that wrote this row.
    pub committed_seq: CommitSeq,
    /// Order within the commit.
    pub delta_index: u32,
    /// Commit ID of the commit that wrote this row.
    pub commit_id: CommitId,
    /// Actor of the commit that wrote this row, as supplied by the
    /// application.
    pub committed_by: crate::ActorId,
    /// Wall-clock stamp of the commit that wrote this row, in Unix
    /// milliseconds.
    pub committed_at_ms: u64,
    /// Position of the bind event that established the edge's binding. An
    /// unbound row stores the position of the bind that it removes.
    pub bind_position: DeltaPosition,
    /// Value after this change.
    pub state: DirentryBindingState,
}

impl DirentryBindingRecord {
    /// Returns the position used to order an edge's values.
    pub fn position(&self) -> DeltaPosition {
        DeltaPosition {
            committed_seq: self.committed_seq,
            delta_index: self.delta_index,
        }
    }

    /// Returns the spelling while the slot is bound.
    pub fn display_name(&self) -> Option<&DisplayName> {
        match &self.state {
            DirentryBindingState::Bound { display_name, .. } => Some(display_name),
            DirentryBindingState::Unbound {} => None,
        }
    }

    /// Returns the bound file's revision summary, which a directory, an
    /// unbound row, and a corrupt file row don't have.
    pub fn revision(&self) -> Option<&RevisionSummary> {
        match &self.state {
            DirentryBindingState::Bound { revision, .. } => revision.as_ref(),
            DirentryBindingState::Unbound {} => None,
        }
    }

    /// Returns whether the slot has a child at this position.
    pub fn is_bound(&self) -> bool {
        matches!(self.state, DirentryBindingState::Bound { .. })
    }

    /// Returns whether a bind or unbind delta wrote this row, which both
    /// binding indexes store, rather than a revision delta, which writes a
    /// summary row to the slot index alone. A summary row is bound, and its
    /// position isn't its bind position.
    pub fn is_binding_event(&self) -> bool {
        !self.is_bound() || self.position() == self.bind_position
    }
}

/// An unbound value hides older values of the edge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DirentryBindingState {
    /// The slot names its child.
    Bound {
        /// Caller spelling preserved for reads.
        display_name: DisplayName,
        /// The file's current revision as of this row. A directory has none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        revision: Option<RevisionSummary>,
    },
    /// The slot is available.
    ///
    /// The braces make serde reject a stray field, which a unit variant would
    /// accept and discard.
    Unbound {},
}

/// The fields of a file's current revision that a directory listing reports,
/// copied into the bound rows of the file's edge.
///
/// See [directory bindings](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#13-directory-bindings).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevisionSummary {
    /// The file's current revision number.
    pub revision_no: RevisionNo,
    /// Immutable bytes published by the current revision, including their
    /// size.
    pub content_ref: ContentRef,
    /// Actor of the commit that published the current revision.
    pub revision_committed_by: crate::ActorId,
    /// Unix milliseconds of the commit that published the current revision.
    pub revision_committed_at_ms: u64,
}

/// One immutable content revision for a file inode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevisionRecord {
    /// File inode whose history contains the revision.
    pub inode_id: InodeId,
    /// Monotonic revision number within that file's history.
    pub revision_no: RevisionNo,
    /// Namespace sequence that published the revision.
    pub committed_seq: CommitSeq,
    /// Commit ID associated with this row.
    pub commit_id: CommitId,
    /// Actor that committed this revision, as supplied by the application.
    pub committed_by: crate::ActorId,
    /// The owning commit's observational wall-clock stamp.
    pub committed_at_ms: u64,
    /// Delta position that disambiguates the revision within `committed_seq`.
    pub delta_index: u32,
    /// Immutable bytes published by the revision.
    pub content_ref: ContentRef,
}

/// One event that changes whether a root inode has an active subtree tombstone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubtreeTombstoneRecord {
    /// Inode whose rooted subtree the event governs.
    pub root_inode_id: InodeId,
    /// Namespace sequence that published the event.
    pub committed_seq: CommitSeq,
    /// Position within the owning commit.
    pub delta_index: u32,
    /// Commit ID associated with this row.
    pub commit_id: CommitId,
    /// What this event did.
    pub action: TombstoneRowAction,
    /// Actor of the commit that recorded this event.
    pub committed_by: crate::ActorId,
    /// Wall-clock stamp of the commit that recorded this event.
    pub committed_at_ms: u64,
}

impl SubtreeTombstoneRecord {
    /// Identifies this event when another event refers to it.
    pub fn position(&self) -> DeltaPosition {
        DeltaPosition {
            committed_seq: self.committed_seq,
            delta_index: self.delta_index,
        }
    }
}

/// One current-state row for a deletion in the trash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrashRecord {
    /// Subtree root the deletion covers.
    pub root_inode_id: InodeId,
    /// Commit sequence of the deletion.
    pub deletion_seq: CommitSeq,
    /// Current listing state for the deletion.
    pub action: TrashRowAction,
}

/// The objects that store a chain as of one fold or commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentLayoutRecord {
    /// Chain whose bytes the layout lists.
    pub content_id: ContentId,
    /// Newest commit whose bytes the layout covers.
    pub committed_seq: CommitSeq,
    /// Total length covered by the layout, which is its extents' lengths
    /// plus its `inline_extent_bytes`.
    pub size_bytes: u64,
    /// Objects in chain order, the length of the inline extent after them,
    /// and the chain's creator.
    pub layout: crate::ContentLayout,
    /// The bytes of the layout's inline extent, which are the layout's last
    /// `layout.inline_extent_bytes` bytes. Only a fold writes a layout row with an
    /// inline extent, and a commit's layout has none, so the bytes are here
    /// and not in [`crate::ContentLayout`], which WAL deltas carry. The
    /// field is left out of the encoded row when it's empty.
    #[serde(
        default,
        with = "inline_extent_serde",
        skip_serializing_if = "bytes::Bytes::is_empty"
    )]
    pub inline_extent: bytes::Bytes,
}

impl ContentLayoutRecord {
    /// Checks the layout against the row's `size_bytes`, and that
    /// `inline_extent` holds exactly the layout's `inline_extent_bytes` bytes, so that
    /// the row alone has every byte of its inline extent.
    pub fn validate(&self) -> Result<(), crate::ContentLayoutError> {
        self.layout.validate(self.size_bytes)?;
        if crate::u64_from_usize(self.inline_extent.len()) != self.layout.inline_extent_bytes {
            return Err(crate::ContentLayoutError {
                reason: "the inline extent's bytes must be `inline_extent_bytes` long",
            });
        }
        Ok(())
    }
}

/// Encodes [`ContentLayoutRecord::inline_extent`] as a CBOR byte string, and
/// decodes it into one buffer that every clone of the row shares.
mod inline_extent_serde {
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(
        bytes: &bytes::Bytes,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serde_bytes::serialize(bytes.as_ref(), serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<bytes::Bytes, D::Error> {
        serde_bytes::ByteBuf::deserialize(deserializer)
            .map(|buffer| bytes::Bytes::from(buffer.into_vec()))
    }
}

/// Indexes one retained commit by the caller's idempotency key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitReceiptRecord {
    /// Caller idempotency key whose later reuse is checked against this row.
    pub commit_id: CommitId,
    /// Namespace sequence assigned to the accepted commit.
    pub committed_seq: CommitSeq,
}

/// Indexes one range of a fork's commits that a merge covered, by the fork.
///
/// See [metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MergeIndexRecord {
    /// The fork whose commits the merge covered.
    pub source_namespace_id: NamespaceId,
    /// Namespace sequence assigned to the merge.
    pub committed_seq: CommitSeq,
    /// The fork's commits above this sequence were covered.
    pub source_after_seq: CommitSeq,
    /// The fork's commits at or below this sequence were covered.
    pub source_through_seq: CommitSeq,
    /// The source of the merge that covered the range: the fork itself, or a
    /// rebase's new fork whose replay commits applied the range.
    pub covered_by_namespace_id: NamespaceId,
}

impl MergeIndexRecord {
    /// Derives the merge index rows of `commit`, one for each range that its
    /// merge record covers, and none when the commit isn't a merge.
    pub fn from_commit(commit: &WalCommitPayload) -> impl Iterator<Item = Self> + '_ {
        commit.merge.iter().flat_map(|merge| {
            merge.ranges().map(|range| Self {
                source_namespace_id: range.source_namespace_id,
                committed_seq: commit.committed_seq,
                source_after_seq: range.source_after_seq,
                source_through_seq: range.source_through_seq,
                covered_by_namespace_id: merge.source_namespace_id.clone(),
            })
        })
    }
}

/// One inode's complete attribute map at one revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttributesRevisionRecord {
    /// Inode whose attributes this revision states.
    pub inode_id: InodeId,
    /// Monotonic per-inode attribute revision.
    pub attributes_revision_no: AttributesRevisionNo,
    /// Namespace sequence that published the revision.
    pub committed_seq: CommitSeq,
    /// Commit ID associated with this row.
    pub commit_id: CommitId,
    /// Delta position that disambiguates the revision within `committed_seq`.
    pub delta_index: u32,
    /// Actor that updated the attributes.
    pub committed_by: crate::ActorId,
    /// Time of the attribute update, in Unix milliseconds.
    pub committed_at_ms: u64,
    /// The inode's complete attribute map at this revision.
    pub attributes: Attributes,
}

/// One inode's complete access state at one revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccessRevisionRecord {
    /// Inode whose access this revision states.
    pub inode_id: InodeId,
    /// Monotonic per-inode access revision.
    pub access_revision_no: AccessRevisionNo,
    /// Namespace sequence that published the revision.
    pub committed_seq: CommitSeq,
    /// Commit ID associated with this row.
    pub commit_id: CommitId,
    /// Delta position that disambiguates the revision within `committed_seq`.
    pub delta_index: u32,
    /// Actor that updated the access state.
    pub committed_by: crate::ActorId,
    /// Time of the update, in Unix milliseconds.
    pub committed_at_ms: u64,
    /// Whether this directory stops inheritance from its ancestors.
    pub boundary: bool,
    /// The inode's complete direct grants at this revision.
    pub grants: AccessGrants,
}

/// Identifies one delta within committed namespace history.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct DeltaPosition {
    /// Commit sequence that published the event.
    pub committed_seq: CommitSeq,
    /// Position that disambiguates the event within `committed_seq`.
    pub delta_index: u32,
}

/// Directory binding removed by a path deletion.
///
/// Tombstones retain this binding after old slot versions are collected. A restore of the deletion uses it to bind the original parent and name again.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeletedBinding {
    /// Directory that contained the binding.
    pub parent_inode_id: InodeId,
    /// Canonical key the binding was reachable under.
    pub name_key: NameKey,
    /// User-facing spelling of the binding.
    pub display_name: DisplayName,
}

/// Events retained for a subtree deletion in the trash.
///
/// The latest event for a root at a sequence determines the root's state there
/// ([format section 1.6](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#16-file-and-subtree-deletion)).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TombstoneRowAction {
    /// The subtree rooted at the row's inode is deleted.
    Set {
        /// Classification copied from the deleted root's inode.
        root_kind: InodeKind,
        /// The binding the delete removed.
        deleted_binding: DeletedBinding,
    },
    /// The deletion recorded at `target` is revoked. Only a `set` has a
    /// binding, so the revoke has no place to put one.
    Revoke {
        /// The exact `set` event being compensated.
        target: DeltaPosition,
    },
}

impl TombstoneRowAction {
    /// Whether a root whose latest event is this one hides its subtree.
    pub const fn hides_subtree(&self) -> bool {
        match self {
            Self::Set { .. } => true,
            Self::Revoke { .. } => false,
        }
    }
}

/// Current-state rows for deletions.
///
/// `Listed` exposes a deletion in trash; `Removed` hides it after a restore.
/// Both rows share a key prefix, with `Removed` sorting first, so scans can
/// suppress cancelled entries. Compaction later removes the cancelled pair,
/// and the `Listed` row of a deletion at or below the retention floor.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TrashRowAction {
    /// The deletion is in the trash while it's above the retention floor;
    /// these are the fields the trash entry renders, denormalized so a page
    /// needs no per-entry join.
    Listed {
        /// Whether the deleted root is a file or a directory.
        root_kind: InodeKind,
        /// Wall-clock stamp of the deleting commit. Observational, like every
        /// `committed_at_ms`.
        deleted_at_ms: u64,
        /// Actor responsible for the deletion.
        deleted_by: crate::ActorId,
        /// The binding the deletion removed, copied from the tombstone event
        /// this row derives from.
        deleted_binding: DeletedBinding,
    },
    /// The deletion was cancelled by a restore at `removed_seq`.
    Removed {
        /// Commit sequence of the restore that cancelled the deletion.
        removed_seq: CommitSeq,
    },
}
