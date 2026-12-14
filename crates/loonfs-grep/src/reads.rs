//! Filesystem reads used by grep indexing and query verification.
//!
//! Grep reads filesystem state and its entry in the namespace manifest
//! through a read-only [`Namespace`] handle, and a fork's source through the
//! read-only runtime, and reads its segments directly from the store.

use crate::entry::{grep_extension_name, GrepEntry};
use crate::{GrepError, Result};
use loonfs::{
    CoreError, CurrentFileState, ListSnapshotFilesOptions, LoonFs, Namespace, NamespaceMetadata,
    ReadOnly, ReadView, RetainedRevisionsPage, RetainedRevisionsPageCursor, SnapshotFilesPager,
    StatOptions, MAX_CURRENT_FILES_PER_STAT,
};
use loonfs_types::{
    AbsolutePath, CommitSeq, ContentRef, EffectiveLimit, InodeId, NamespaceId, Page, PathEntry,
    RevisionNo, Subject, MAX_PAGE_LIMIT,
};
use loonfs_types::{FilesystemEvent, ListChangesResponse};

/// Filesystem reads for one namespace.
///
/// Each call reads one consistent state, but consecutive calls may observe
/// different heads. Query execution takes one read view so every metadata
/// phase in one response uses the same head.
///
/// The views that read at a sequence that the worker or an earlier page
/// already saw, or that the worker builds the index from, confirm the head
/// as a `strong` read does, so the head is at or above that sequence and
/// includes the worker's own publications.
pub struct NamespaceReads {
    /// The runtime that a fork's source is read through.
    runtime: LoonFs<ReadOnly>,
    namespace: Namespace<ReadOnly>,
    /// The handle that a query captures its first view through: the
    /// service's handle, or the subject's from [`Self::with_subject`], at the
    /// query's consistency.
    query: Namespace<ReadOnly>,
}

impl NamespaceReads {
    /// Reads `namespace_id`, and a fork's source, through `runtime`, a
    /// read-only runtime for the service. Performs no I/O.
    pub fn new(runtime: LoonFs<ReadOnly>, namespace_id: &NamespaceId) -> Self {
        let namespace = runtime.namespace(namespace_id);
        Self {
            query: namespace.clone(),
            namespace,
            runtime,
        }
    }

    /// Verifies candidates and reads their content as `subject`. The index
    /// and the change feed still read as the service.
    pub fn with_subject(mut self, subject: Subject) -> Self {
        self.query = self.query.with_context(subject.into());
        self
    }

    /// Confirms the head that a query's first page reads as a `strong` read
    /// does. A later page reads at the first page's head, which its cursor
    /// records.
    pub fn strong(mut self) -> Self {
        self.query = self.query.strong();
        self
    }

    /// Returns the namespace these reads act on.
    pub fn namespace_id(&self) -> &NamespaceId {
        self.namespace.id()
    }

    /// Returns the read-only handle of the namespace these reads act on.
    pub(crate) fn namespace(&self) -> &Namespace<ReadOnly> {
        &self.namespace
    }

    /// Captures one read view for a query's first page, at the query's
    /// consistency.
    pub(crate) async fn read_view(&self) -> Result<NamespaceReadView<'_>> {
        let view = self.query.read_view().await?;
        Ok(NamespaceReadView { reads: self, view })
    }

    /// Captures one read view for a query whose cursor came from a head above
    /// the one that [`Self::read_view`] captured, at the head that a `strong`
    /// read confirms.
    pub(crate) async fn strong_read_view(&self) -> Result<NamespaceReadView<'_>> {
        let view = self.query.strong().read_view().await?;
        Ok(NamespaceReadView { reads: self, view })
    }

    /// Captures a read view of the head as the service, without the
    /// subject, for the reads that the change feed's rule allows the service:
    /// the index's own reads of the namespace's revisions.
    pub(crate) async fn service_view(&self) -> Result<NamespaceReadView<'_>> {
        Ok(NamespaceReadView {
            reads: self,
            view: self.namespace.strong().read_view().await?,
        })
    }

    /// Returns a view of the namespace at `seq` whose reads check no
    /// subject's rights, which a later page decides the files of its cut
    /// through. It reads as the service, so a subject's rights never decide
    /// what the cut contains.
    pub(crate) async fn membership_view(&self, seq: CommitSeq) -> Result<NamespaceReadView<'_>> {
        let view = self
            .namespace
            .strong()
            .read_view()
            .await?
            .at_seq(seq)
            .await?
            .as_administrator()
            .await?;
        Ok(NamespaceReadView { reads: self, view })
    }

    /// Returns the namespace's metadata at the head that a `strong` read
    /// confirms.
    pub async fn head(&self) -> Result<NamespaceMetadata> {
        Ok(self.namespace.strong().metadata().await?)
    }

    /// Lists the files at `seq`, in ascending inode-id order, through a
    /// view of the head at `seq`. Deleted files are included so a restore
    /// needs no new postings, and queries check visibility.
    ///
    /// The view, and each page, returns `below_retention_floor` once the
    /// retention floor is above `seq`. The caller must then restart the
    /// backfill.
    pub async fn list_files_at(&self, seq: CommitSeq) -> Result<SnapshotFilesPager> {
        let view = self
            .namespace
            .strong()
            .read_view()
            .await?
            .at_seq(seq)
            .await?;
        Ok(view.list_files_with_options(&ListSnapshotFilesOptions {
            include_deleted: true,
        }))
    }

    /// Reads committed changes after `after_seq` as semantic events.
    ///
    /// In a fork, when `after_seq` is below the fork point, this reads the
    /// source's changes through the fork snapshot (see
    /// [`Self::list_fork_gap_after`]). Otherwise, it returns
    /// `below_retention_floor` when `after_seq` is below the retention floor.
    /// The page is `strong`, because `after_seq` comes
    /// from the index, which another process may have built past this
    /// process's last confirmation of the head.
    pub async fn list_changes_after(
        &self,
        after_seq: CommitSeq,
        limit: usize,
    ) -> Result<ListChangesResponse> {
        match self
            .namespace
            .strong()
            .list_changes(after_seq)
            .page_limit(page_limit(limit))
            .page()
            .await
        {
            Ok(page) => Ok(page),
            // Boxed, because without the box, a crate that awaits the page
            // fails to compile with "queries overflow the depth limit!"
            // while the compiler computes the layout of the caller's future.
            Err(error) => Box::pin(self.list_fork_gap_after(after_seq, limit, error)).await,
        }
    }

    /// Reads one immutable content object by reference, under grep's own
    /// byte budget rather than any deployment download limit.
    pub async fn read_content(&self, content_ref: &ContentRef, max_bytes: u64) -> Result<Vec<u8>> {
        Ok(self.namespace.read_content(content_ref, max_bytes).await?)
    }

    /// Lists one page of a fork's "gap" after `after_seq`, which is the
    /// source's commits above `after_seq` and at or below the fork point,
    /// read through the fork's fork point snapshot as a rebase reads the
    /// state its new fork started from.
    ///
    /// A fork's own feed starts at the fork point, which is the retention
    /// floor of its active manifest, so grep reads the commits below the fork
    /// point that the fork's index doesn't cover from the fork's manifest at
    /// the fork point, which lists the runs of the source's manifest that the
    /// fork was built from, and, for a fork that older code made, its fold of
    /// the source's WAL tail. Grep reads nothing from the source for the gap.
    ///
    /// The gap's last page ends at the fork point. When the fork has commits
    /// of its own, that page's `next_after_seq` is the fork point, so a
    /// caller that follows the pages continues in the fork's own feed.
    ///
    /// The snapshot is read through the runtime without a subject, as the
    /// fork's own feed is read, and a query checks the subject's rights on
    /// each matching file in the fork, as it does for any file of the tail.
    ///
    /// `error` is what the fork's own feed returned for `after_seq`. The gap
    /// is read only when that's `below_retention_floor` and `after_seq` is
    /// below the fork point of a fork, and `error` is returned otherwise.
    /// `error` is also returned when the snapshot can't serve the gap,
    /// because the source's retention floor was above `after_seq` when the
    /// fork was made, so the index is rebuilt as it is after any
    /// rebootstrap.
    async fn list_fork_gap_after(
        &self,
        after_seq: CommitSeq,
        limit: usize,
        error: loonfs::Error,
    ) -> Result<ListChangesResponse> {
        if !matches!(
            error,
            loonfs::Error::Core(CoreError::BelowRetentionFloor { .. })
        ) {
            return Err(error.into());
        }
        let metadata = self.namespace.strong().metadata().await?;
        let Some(basis) = metadata
            .fork_basis
            .filter(|basis| after_seq < basis.fork_point_seq)
        else {
            return Err(error.into());
        };
        let namespace = self.runtime.namespace(&metadata.namespace_id);
        let snapshot_id = &basis.fork_point_snapshot_id;
        match namespace
            .read_through_views(|| async {
                namespace
                    .read_view_at_snapshot(snapshot_id)
                    .await?
                    .list_changes(after_seq)
                    .page_limit(page_limit(limit))
                    .page()
                    .await
            })
            .await
        {
            Ok(mut page) => {
                if page.next_after_seq.is_none() && metadata.head_seq > basis.fork_point_seq {
                    page.next_after_seq = Some(basis.fork_point_seq);
                }
                Ok(page)
            }
            Err(loonfs::Error::Core(CoreError::BelowRetentionFloor { .. })) => Err(error.into()),
            Err(other) => Err(other.into()),
        }
    }
}

/// Filesystem reads pinned to one namespace head for a single grep query.
pub(crate) struct NamespaceReadView<'a> {
    /// The reads that the view came from, whose change feed reads have no
    /// subject.
    reads: &'a NamespaceReads,
    view: ReadView,
}

impl NamespaceReadView<'_> {
    /// Returns the namespace used by this reader.
    pub(crate) fn namespace_id(&self) -> &NamespaceId {
        self.view.namespace_id()
    }

    /// Returns the sequence that every metadata read sees: the head the view
    /// captured, or the earlier sequence of a view from [`Self::at_seq`].
    pub(crate) fn head_seq(&self) -> CommitSeq {
        self.view.head_seq()
    }

    /// Returns grep's entry in the manifest that this view's reads start
    /// from, or `None` when grep was never enabled. The index is as current as that
    /// manifest.
    pub(crate) async fn grep_entry(&self) -> Result<Option<GrepEntry>> {
        let Some(entry) = self
            .view
            .find_extension_entry(&grep_extension_name())
            .await?
        else {
            return Ok(None);
        };
        GrepEntry::decode(&entry).map(Some).map_err(|error| {
            GrepError::invalid_entry(format_args!("namespace `{}`", self.namespace_id()), error)
        })
    }

    /// Returns `result`, unless it's an index segment missing from the
    /// store and a newer manifest replaced the manifest that this view reads
    /// above. Then it returns `manifest_replaced`, so the query reads again
    /// from a reloaded head. Under the current manifest the missing segment
    /// stands as corruption.
    pub(crate) async fn classify_index_result<T>(&self, result: Result<T>) -> Result<T> {
        if let Err(GrepError::IndexSegmentMissing { .. }) = &result {
            self.view.ensure_manifest_current().await?;
        }
        result
    }

    /// Returns a view of this view's head at `seq`, which checks the
    /// subject's rights at the head, or `below_retention_floor` when the
    /// retention floor is above `seq`.
    pub(crate) async fn at_seq(&self, seq: CommitSeq) -> Result<Self> {
        Ok(Self {
            reads: self.reads,
            view: self.view.at_seq(seq).await?,
        })
    }

    /// Reads committed changes after `after_seq`, capped at the view's head.
    ///
    /// The feed itself may observe a later durable head. Its immutable commit
    /// prefix is truncated here so later commits cannot affect this query. In
    /// a fork, when `after_seq` is below the fork point, this reads the
    /// source's changes through the fork snapshot (see
    /// [`NamespaceReads::list_fork_gap_after`]), and the page after the gap's
    /// last commit continues in the fork's own feed.
    pub(crate) async fn list_changes_after(
        &self,
        after_seq: CommitSeq,
        limit: usize,
    ) -> Result<ListChangesResponse> {
        let head_seq = self.head_seq();
        if after_seq > head_seq {
            return Err(CoreError::InvalidCursor(format!(
                "change feed sequence `{after_seq}` is ahead of the read view head `{head_seq}`"
            ))
            .into());
        }
        if after_seq == head_seq {
            return Ok(ListChangesResponse {
                namespace_id: self.namespace_id().clone(),
                after_seq,
                head_seq,
                next_after_seq: None,
                next_event_index: None,
                changes: Vec::new(),
            });
        }
        let mut page = match self
            .reads
            .namespace
            .list_changes(after_seq)
            .page_limit(page_limit(limit))
            .page()
            .await
        {
            Ok(page) => page,
            Err(error) => {
                self.reads
                    .list_fork_gap_after(after_seq, limit, error)
                    .await?
            }
        };
        page.changes
            .retain(|change| change.committed_seq <= head_seq);
        page.head_seq = head_seq;
        page.next_after_seq = page
            .changes
            .last()
            .map(|change| change.committed_seq)
            .filter(|last_seq| *last_seq < head_seq);
        Ok(page)
    }

    /// Lists one page of every file revision that the view's metadata
    /// retains, ordered by inode and newest first within each inode.
    pub(crate) async fn retained_revisions_page(
        &self,
        cursor: Option<RetainedRevisionsPageCursor>,
    ) -> Result<RetainedRevisionsPage> {
        Ok(self
            .view
            .list_retained_revisions()
            .page_limit(page_limit(MAX_PAGE_LIMIT as usize))
            .cursor(cursor)
            .page()
            .await?)
    }

    /// Resolves visibility, revision, and path in input order.
    pub(crate) async fn stat_current_files_by_inode(
        &self,
        inode_ids: &[InodeId],
    ) -> Result<Vec<CurrentFileState>> {
        Ok(self.view.stat_current_files_by_inode(inode_ids).await?)
    }

    /// Resolves one path against the read view.
    pub(crate) async fn resolve_path(&self, absolute_path: &AbsolutePath) -> Result<PathEntry> {
        Ok(self
            .view
            .stat_with_options(
                absolute_path.as_str(),
                &StatOptions {
                    include_attributes: loonfs_types::options::AttributeInclusion::Omit,
                },
            )
            .await?)
    }

    /// Resolves one visible inode, and its current path, against the read view.
    pub(crate) async fn resolve_inode(&self, inode_id: InodeId) -> Result<PathEntry> {
        Ok(self
            .view
            .stat_by_inode_with_options(
                inode_id,
                &StatOptions {
                    include_attributes: loonfs_types::options::AttributeInclusion::Omit,
                },
            )
            .await?)
    }

    /// Lists one page of a directory inode's children against the read view.
    pub(crate) async fn list_inode_children_page(
        &self,
        inode_id: InodeId,
        cursor: Option<String>,
        limit: usize,
    ) -> Result<Page<PathEntry, String>> {
        let page = self
            .view
            .list_by_inode(inode_id)
            .page_limit(page_limit(limit))
            .cursor(cursor)
            .page()
            .await?;
        Ok(Page {
            items: page.entries,
            next_cursor: page.next_cursor,
        })
    }

    /// Reads an authorized inode revision from the read view.
    pub(crate) async fn read_file_revision_by_inode(
        &self,
        inode_id: InodeId,
        revision_no: RevisionNo,
        max_bytes: u64,
    ) -> Result<Vec<u8>> {
        Ok(self
            .view
            .read_file_revision_by_inode(inode_id, revision_no, max_bytes)
            .await?)
    }
}

pub(crate) fn effective_batch_size(wanted: usize) -> usize {
    wanted.clamp(1, MAX_CURRENT_FILES_PER_STAT)
}

/// The revision one change event published.
pub(crate) struct PublishedRevision<'a> {
    pub(crate) inode_id: InodeId,
    pub(crate) revision_no: RevisionNo,
    pub(crate) content_ref: &'a ContentRef,
}

/// Returns the file revision published by a change event, or `None` for an
/// event that publishes no content, which needs no index update.
///
/// An event of a kind that this build doesn't know is an error. Skipping it
/// would move the index past a change that the index never read.
pub(crate) fn published_revision(event: &FilesystemEvent) -> Result<Option<PublishedRevision<'_>>> {
    match event {
        FilesystemEvent::FileCreated {
            inode_id,
            revision_no,
            content_ref,
            ..
        } => Ok(Some(PublishedRevision {
            inode_id: *inode_id,
            revision_no: *revision_no,
            content_ref,
        })),
        FilesystemEvent::ContentChanged {
            inode_id,
            revision_no,
            content_ref,
            ..
        } => Ok(Some(PublishedRevision {
            inode_id: *inode_id,
            revision_no: *revision_no,
            content_ref,
        })),
        // A created directory publishes no content.
        FilesystemEvent::DirectoryCreated { .. }
        | FilesystemEvent::Moved { .. }
        | FilesystemEvent::Deleted { .. }
        | FilesystemEvent::Restored { .. }
        | FilesystemEvent::AttributesChanged { .. }
        | FilesystemEvent::AccessChanged { .. } => Ok(None),
        FilesystemEvent::Unknown => Err(GrepError::Runtime(
            CoreError::NamespaceCorrupt(
                "the change feed returned an event of a kind that this build doesn't know"
                    .to_owned(),
            )
            .into(),
        )),
    }
}

/// Converts an internal page size of `limit` items into a page limit of the
/// public pagination contract.
pub(crate) fn page_limit(limit: usize) -> EffectiveLimit {
    let requested = u32::try_from(limit).unwrap_or(u32::MAX);
    EffectiveLimit::from_requested(Some(requested)).expect(
        "an internal page size should be a constant or a step budget validated against the \
         pagination contract",
    )
}

#[cfg(test)]
mod tests {
    use super::published_revision;
    use loonfs_types::{ErrorCode, FilesystemEvent};

    /// Checks that an event of a kind that this build doesn't know is an
    /// error, where an event that publishes no content is skipped.
    #[test]
    fn an_unknown_change_event_is_an_error() {
        assert!(matches!(
            published_revision(&FilesystemEvent::Unknown),
            Err(error) if error.code() == ErrorCode::NamespaceCorrupt
        ));
    }
}
