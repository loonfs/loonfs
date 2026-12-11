//! [`MetadataView`] lookups of file revisions,
//! attributes and access revisions, and content layouts.

use super::indexes::{access_order_key, attributes_order_key, revision_order_key};
use super::manifest_index;
use super::manifest_tail_combiner::{ManifestPage, ManifestTailCombiner, TieOrder};
use crate::error::{CoreError, Result};
use crate::heap_bytes::HeapBytes;
use crate::metadata::view::newest;
use crate::metadata::view::MetadataView;
use crate::metadata::{
    AccessRevisionRecord, AttributesRevisionRecord, ContentLayoutRecord, RevisionRecord,
};
use crate::segment::BlocksPerRefill;
use crate::storage::content_location::LocatedContentLayout;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::lookup_keys;
use loonfs_types::format::segment_blocks::string_prefix_upper_bound;
use loonfs_types::{
    AccessRevisionNo, AttributesProjection, AttributesRevisionNo, CommitSeq, ContentId, InodeId,
    InodeKind, NamespaceId, RevisionNo,
};
use std::cmp::Ordering;

/// Returns the attributes revision of an inode whose latest attributes row
/// is `row`.
///
/// An inode with no attributes row is at attributes revision 0.
pub(crate) fn attributes_revision_no(
    row: Option<&AttributesRevisionRecord>,
) -> AttributesRevisionNo {
    row.map_or(AttributesRevisionNo(0), |row| row.attributes_revision_no)
}

/// Returns the access revision of an inode whose latest access row is `row`.
///
/// An inode with no access row is at access revision 0.
pub(crate) fn access_revision_no(row: Option<&AccessRevisionRecord>) -> AccessRevisionNo {
    row.map_or(AccessRevisionNo(0), |row| row.access_revision_no)
}

/// A chain's head in one view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ContentHead {
    /// The chain's largest visible size.
    pub(crate) size_bytes: u64,
    /// The chain's creator, as the chain's layout row records it. `None` when
    /// the view has no layout row for the chain, which happens only when the
    /// chain exists as revisions in the namespace's own unfolded tail, so the
    /// namespace created it.
    pub(crate) creator_namespace_id: Option<NamespaceId>,
}

/// The part of a chain's head that one layout row contributes: the row's
/// size and commit, which order the chain's layout rows, and the creator that
/// the row records.
///
/// A request's load keeps this for the chain's greatest layout row in the
/// manifest's segments, in place of the row, because the row can also
/// contain up to the inline threshold of the chain's bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LayoutHead {
    size_bytes: u64,
    committed_seq: CommitSeq,
    creator_namespace_id: NamespaceId,
}

impl LayoutHead {
    fn from_row(row: &ContentLayoutRecord) -> Self {
        Self {
            size_bytes: row.size_bytes,
            committed_seq: row.committed_seq,
            creator_namespace_id: row.layout.creator_namespace_id.clone(),
        }
    }
}

impl HeapBytes for LayoutHead {
    fn heap_bytes(&self) -> usize {
        self.creator_namespace_id.heap_bytes()
    }
}

impl<'a, 'store, S: ObjectStore + ?Sized> MetadataView<'a, 'store, S> {
    pub(crate) async fn latest_revision_head(
        &self,
        inode_id: InodeId,
    ) -> Result<Option<RevisionRecord>> {
        if self.visible_inode(inode_id).await?.is_none() {
            return Ok(None);
        }
        self.latest_revision_record(inode_id).await
    }

    pub(crate) async fn latest_revision_record(
        &self,
        inode_id: InodeId,
    ) -> Result<Option<RevisionRecord>> {
        self.latest_revision_record_with(inode_id, BlocksPerRefill::One)
            .await
    }

    /// Returns what [`Self::latest_revision_record`] returns, and fetches the
    /// manifest's blocks in refills of `blocks_per_refill`.
    pub(crate) async fn latest_revision_record_with(
        &self,
        inode_id: InodeId,
        blocks_per_refill: BlocksPerRefill,
    ) -> Result<Option<RevisionRecord>> {
        let manifest = self
            .manifest_answer(
                |answers| &mut answers.revisions,
                inode_id,
                move || {
                    manifest_index::latest_revision_by_inode(
                        self.manifest_segments(),
                        inode_id,
                        self.visible_seq(),
                        blocks_per_refill,
                    )
                },
            )
            .await?;
        Ok(newest(
            self.row_latest_revision_by_inode(inode_id),
            manifest,
            revision_order_key,
        ))
    }

    pub(crate) async fn revision_by_inode(
        &self,
        inode_id: InodeId,
        revision_no: RevisionNo,
    ) -> Result<RevisionRecord> {
        let inode = self
            .inode_at_seq(inode_id)
            .await?
            .ok_or(CoreError::InodeNotFound(inode_id))?;
        if inode.inode_kind != InodeKind::File {
            return Err(CoreError::ExpectedFile {
                target: inode_id.to_string(),
                kind: inode.inode_kind,
            });
        }
        self.revision_at_head(inode_id, revision_no)
            .await?
            .ok_or(CoreError::RevisionNotFound {
                inode_id,
                revision_no,
            })
    }

    pub(crate) async fn revision_at_head(
        &self,
        inode_id: InodeId,
        revision_no: RevisionNo,
    ) -> Result<Option<RevisionRecord>> {
        Ok(newest(
            self.row_revision_by_inode_no(inode_id, revision_no),
            manifest_index::revision_by_inode_no(
                self.manifest_segments(),
                inode_id,
                revision_no,
                self.visible_seq(),
            )
            .await?,
            revision_order_key,
        ))
    }

    /// Returns up to `limit` of the view's revisions whose row keys are at or
    /// after `lower_bound`, with their row keys, in key order (by inode, and
    /// newest first within each inode). With an `inode_id`, the page holds
    /// only that inode's revisions.
    ///
    /// The manifest's rows combine with the WAL tail's rows, and the page reads
    /// manifest rows until it has `limit` rows at or below the view's
    /// sequence, so a page below the manifest's head is short only at the end
    /// of the range.
    pub(crate) async fn revisions_page(
        &self,
        lower_bound: &str,
        inode_id: Option<InodeId>,
        limit: usize,
    ) -> Result<Vec<(String, RevisionRecord)>> {
        let visible_seq = self.visible_seq();
        let upper_bound = inode_id.and_then(|inode_id| {
            string_prefix_upper_bound(&lookup_keys::revision_prefix(inode_id))
        });
        let tail = self.tail_rows(lower_bound, upper_bound.as_deref());
        let segments = self.manifest_segments();
        // A short page is the end of the range.
        let refill = |lower_bound: String| async move {
            let rows =
                manifest_index::revisions_page(segments, &lower_bound, inode_id, limit).await?;
            Ok(ManifestPage {
                more: rows.len() >= limit,
                rows,
            })
        };
        let mut combiner =
            ManifestTailCombiner::new(lower_bound.to_owned(), tail, TieOrder::TailFirst);
        let mut rows: Vec<(String, RevisionRecord)> = Vec::with_capacity(limit);
        while rows.len() < limit {
            let Some((row_key, revision)) = combiner.next(refill).await? else {
                break;
            };
            if revision.committed_seq <= visible_seq {
                rows.push((row_key, revision));
            }
        }
        Ok(rows)
    }

    /// The newest attribute revision record for `inode_id` at the visible
    /// sequence, or `None` when the inode has never had attributes written.
    ///
    /// Both legs filter by `visible_seq`. Each attribute record replaces the
    /// one before it, so a snapshot-basis or fork-basis read that let a
    /// newer manifest row through would return a map that sequence never saw.
    pub(crate) async fn latest_attributes_revision(
        &self,
        inode_id: InodeId,
    ) -> Result<Option<AttributesRevisionRecord>> {
        self.latest_attributes_revision_with(inode_id, BlocksPerRefill::One)
            .await
    }

    /// Returns what [`Self::latest_attributes_revision`] returns, and fetches
    /// the manifest's blocks in refills of `blocks_per_refill`.
    pub(crate) async fn latest_attributes_revision_with(
        &self,
        inode_id: InodeId,
        blocks_per_refill: BlocksPerRefill,
    ) -> Result<Option<AttributesRevisionRecord>> {
        let visible_seq = self.visible_seq();
        let row_record = self
            .row_states()
            .filter_map(|state| {
                if state.indexed_seq() <= visible_seq {
                    state.indexes.latest_attributes_revision(inode_id)
                } else {
                    state
                        .attributes_revisions()
                        .iter()
                        .filter(|record| {
                            record.inode_id == inode_id && record.committed_seq <= visible_seq
                        })
                        .max_by_key(|record| attributes_order_key(record))
                }
            })
            .max_by_key(|record| attributes_order_key(record))
            .cloned();
        Ok(newest(
            row_record,
            manifest_index::attributes_by_inode(
                self.manifest_segments(),
                inode_id,
                self.visible_seq(),
                blocks_per_refill,
            )
            .await?,
            attributes_order_key,
        ))
    }

    /// Access rows are whole state, not history, so both sources are filtered at the visible sequence.
    pub(crate) async fn latest_access_revision(
        &self,
        inode_id: InodeId,
    ) -> Result<Option<AccessRevisionRecord>> {
        self.latest_access_revision_with(inode_id, BlocksPerRefill::One)
            .await
    }

    /// Returns what [`Self::latest_access_revision`] returns, and fetches the
    /// manifest's blocks in refills of `blocks_per_refill`.
    pub(crate) async fn latest_access_revision_with(
        &self,
        inode_id: InodeId,
        blocks_per_refill: BlocksPerRefill,
    ) -> Result<Option<AccessRevisionRecord>> {
        let visible_seq = self.visible_seq();
        let row_record = self
            .row_states()
            .filter_map(|state| {
                if state.indexed_seq() <= visible_seq {
                    state.indexes.latest_access_revision(inode_id)
                } else {
                    state
                        .access_revisions()
                        .iter()
                        .filter(|record| {
                            record.inode_id == inode_id && record.committed_seq <= visible_seq
                        })
                        .max_by_key(|record| access_order_key(record))
                }
            })
            .max_by_key(|record| access_order_key(record))
            .cloned();
        Ok(newest(
            row_record,
            manifest_index::access_by_inode(
                self.manifest_segments(),
                inode_id,
                self.visible_seq(),
                blocks_per_refill,
            )
            .await?,
            access_order_key,
        ))
    }

    /// Returns the inode's attributes at the visible sequence, with the actor
    /// and time of the latest stored revision.
    ///
    /// An inode with no record anywhere is at revision 0 with an empty map and
    /// no actor or time. That state is concrete, not a missing result, so
    /// nothing writes a durable row to represent it.
    pub(crate) async fn attributes(&self, inode_id: InodeId) -> Result<AttributesProjection> {
        let record = self.latest_attributes_revision(inode_id).await?;
        Ok(AttributesProjection {
            attributes_revision_no: attributes_revision_no(record.as_ref()),
            attributes_updated_by: record.as_ref().map(|record| record.committed_by.clone()),
            attributes_updated_at_ms: record.as_ref().map(|record| record.committed_at_ms),
            attributes: record.map(|record| record.attributes).unwrap_or_default(),
        })
    }

    /// Returns the chain's head: its largest visible size, so a shorter
    /// restore or copy cannot shrink the head and allow conflicting appends,
    /// and the creator that its longest layout row records.
    ///
    /// The manifest's part of the head is a manifest answer (see
    /// [`Self::manifest_layout_head`]), so when a request's load kept it at
    /// the planning view's manifest, the request's plan reads no layout
    /// segment for it.
    pub(crate) async fn content_head(&self, content_id: &ContentId) -> Result<Option<ContentHead>> {
        let visible_seq = self.visible_seq();
        let tail_size = self
            .row_states()
            .filter_map(|state| {
                if state.indexed_seq() <= visible_seq {
                    state.indexes.revision_size(content_id)
                } else {
                    state
                        .revisions()
                        .iter()
                        .filter(|row| {
                            &row.content_ref.content_id == content_id
                                && row.committed_seq <= visible_seq
                        })
                        .map(|row| row.content_ref.size_bytes)
                        .max()
                }
            })
            .max();
        let layout = newest(
            self.row_content_layout(content_id)
                .map(LayoutHead::from_row),
            self.manifest_layout_head(content_id).await?,
            |head| (head.size_bytes, head.committed_seq),
        );
        let Some(size_bytes) = tail_size
            .into_iter()
            .chain(layout.as_ref().map(|head| head.size_bytes))
            .max()
        else {
            return Ok(None);
        };
        Ok(Some(ContentHead {
            size_bytes,
            creator_namespace_id: layout.map(|head| head.creator_namespace_id),
        }))
    }

    /// Returns whether the view has a revision or a layout row of the chain.
    /// The manifest's part is the same manifest answer that
    /// [`Self::content_head`] reads.
    pub(crate) async fn content_published(&self, content_id: &ContentId) -> Result<bool> {
        let visible_seq = self.visible_seq();
        if self.row_states().any(|state| {
            if state.indexed_seq() <= visible_seq {
                state.indexes.revision_size(content_id).is_some()
            } else {
                state.revisions().iter().any(|row| {
                    &row.content_ref.content_id == content_id && row.committed_seq <= visible_seq
                })
            }
        }) {
            return Ok(true);
        }
        Ok(self.row_content_layout(content_id).is_some()
            || self.manifest_layout_head(content_id).await?.is_some())
    }

    /// Returns the part of the chain's head that the chain's greatest layout
    /// row in the manifest's segments contributes, as a manifest answer.
    async fn manifest_layout_head(&self, content_id: &ContentId) -> Result<Option<LayoutHead>> {
        self.manifest_answer(
            |answers| &mut answers.layout_heads,
            content_id.clone(),
            move || async move {
                let row =
                    manifest_index::content_layout(self.manifest_segments(), content_id).await?;
                Ok(row
                    .as_ref()
                    .map(|located| LayoutHead::from_row(&located.record)))
            },
        )
        .await
    }

    /// Returns the chain's greatest layout row in the view, without the
    /// location of its inline extent block, for a test that checks the row.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn content_layout(
        &self,
        content_id: &ContentId,
    ) -> Result<Option<ContentLayoutRecord>> {
        Ok(self
            .located_content_layout(content_id)
            .await?
            .map(|located| located.record))
    }

    /// Returns the chain's greatest layout row in the view, with where its
    /// inline extent block is.
    pub(crate) async fn located_content_layout(
        &self,
        content_id: &ContentId,
    ) -> Result<Option<LocatedContentLayout>> {
        Ok(newest(
            self.row_content_layout(content_id)
                .cloned()
                .map(LocatedContentLayout::unlocated),
            manifest_index::content_layout(self.manifest_segments(), content_id).await?,
            |located| (located.record.size_bytes, located.record.committed_seq),
        ))
    }

    /// Returns the chain's greatest layout row in the row states at the
    /// visible sequence.
    fn row_content_layout(&self, content_id: &ContentId) -> Option<&'a ContentLayoutRecord> {
        let visible_seq = self.visible_seq();
        self.row_states()
            .filter_map(|state| {
                if state.indexed_seq() <= visible_seq {
                    state.indexes.content_layout(content_id)
                } else {
                    state
                        .content_layouts()
                        .iter()
                        .filter(|row| {
                            &row.content_id == content_id && row.committed_seq <= visible_seq
                        })
                        .max_by_key(|row| (row.size_bytes, row.committed_seq))
                }
            })
            .max_by_key(|row| (row.size_bytes, row.committed_seq))
    }

    /// Returns the inode's newest revision in the row states at the visible
    /// sequence.
    ///
    /// The lookup reads the row from the index of a row state whose rows are
    /// all visible, and scans the visible rows of any other row state.
    fn row_latest_revision_by_inode(&self, inode_id: InodeId) -> Option<RevisionRecord> {
        let visible_seq = self.visible_seq();
        self.row_states()
            .filter_map(|state| {
                if state.indexed_seq() <= visible_seq {
                    state.indexes.latest_revision(inode_id)
                } else {
                    state
                        .revisions()
                        .iter()
                        .filter(|revision| {
                            revision.inode_id == inode_id && revision.committed_seq <= visible_seq
                        })
                        .max_by_key(|revision| revision_order_key(revision))
                }
            })
            .max_by_key(|revision| revision_order_key(revision))
            .cloned()
    }

    /// Returns the newest row of the inode's revision `revision_no` in the
    /// row states at the visible sequence.
    ///
    /// The order key starts with the revision number, so in a row state whose
    /// rows are all visible, the newest revision in the state's index shows
    /// whether the lookup needs a scan. If that revision's number is
    /// `revision_no`, the revision is the state's newest row of `revision_no`.
    /// If its number is smaller, the state has no row of `revision_no`. The
    /// lookup scans the state's rows when the number is larger, or when some
    /// of the state's rows are above the visible sequence.
    fn row_revision_by_inode_no(
        &self,
        inode_id: InodeId,
        revision_no: RevisionNo,
    ) -> Option<RevisionRecord> {
        let visible_seq = self.visible_seq();
        self.row_states()
            .filter_map(|state| {
                let scan = || {
                    state
                        .revisions()
                        .iter()
                        .filter(|revision| {
                            revision.inode_id == inode_id
                                && revision.revision_no == revision_no
                                && revision.committed_seq <= visible_seq
                        })
                        .max_by_key(|revision| revision_order_key(revision))
                };
                if state.indexed_seq() > visible_seq {
                    return scan();
                }
                let latest = state.indexes.latest_revision(inode_id)?;
                match latest.revision_no.cmp(&revision_no) {
                    Ordering::Less => None,
                    Ordering::Equal => Some(latest),
                    Ordering::Greater => scan(),
                }
            })
            .max_by_key(|revision| revision_order_key(revision))
            .cloned()
    }
}
