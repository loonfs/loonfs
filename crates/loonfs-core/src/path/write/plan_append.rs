//! Publish plans that add bytes to the end of a file.

use super::planner::OperationPlanningSession;
use super::preconditions::ExpectedFileState;
use super::publish_path_planning::Target;
use crate::commit::AppendedContent;
use crate::error::{CoreError, Result};
use crate::metadata::RevisionRecord;
use crate::storage::tail_content::{materialize_content_layout, RowsExtentUse};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::wal::WalInlineContent;
use loonfs_types::{AccessRight, Checksum, ContentId, ContentRef, ContentRefKind};

impl<S: ObjectStore + ?Sized> OperationPlanningSession<'_, '_, S> {
    /// Plans the next revision of a file as its current bytes followed by
    /// `bytes`. The guard is checked first so that a stale caller hears about
    /// the revision, not about the content it would have extended.
    pub(super) async fn plan_append(
        &mut self,
        target: Target<'_>,
        expected: Option<ExpectedFileState>,
        bytes: &[u8],
    ) -> Result<()> {
        let target = self
            .view()
            .resolve_authorized_target(target, AccessRight::Write.into())
            .await?;
        target.ensure_file()?;
        let revision = self
            .view()
            .latest_revision(target.resolved())
            .await?
            .ok_or_else(|| target.not_found())?;
        if let Some(expected) = expected {
            expected.ensure_revision(Some(revision.revision_no))?;
        }
        let appended = self.append_to(&revision, bytes).await?;
        for piece in &appended.pieces {
            self.pieces
                .insert_piece(&appended.content_ref, piece, self.committed_seq);
        }
        let content_ref = appended.content_ref.clone();
        self.commit.record_appended(appended);
        let binding = self.view().source_binding(target.resolved())?;
        self.commit
            .replace_file(binding, &content_ref, Some(revision.content_ref.size_bytes))
            .await
    }

    /// Plans `bytes` after `base_row`'s content, as the same chain when this
    /// namespace created the chain and the base is the chain's head, and as a
    /// new chain that shares the base's extents otherwise. A new chain's
    /// layout can't refer to the base chain's bytes rows, so a base whose
    /// layout has a rows extent gets a new span object of the base's chain in
    /// place of the rows extent.
    async fn append_to(&self, base_row: &RevisionRecord, bytes: &[u8]) -> Result<AppendedContent> {
        let namespace_id = self.namespace_id;
        let base = &base_row.content_ref;
        let head = self.view().metadata.content_head(&base.content_id).await?;
        let head_size = head
            .as_ref()
            .map_or(base.size_bytes, |head| head.size_bytes);
        // A chain without a layout row exists only in this namespace's own
        // unfolded tail, so this namespace created it.
        let created_here = head
            .and_then(|head| head.creator_namespace_id)
            .is_none_or(|creator_namespace_id| creator_namespace_id == *namespace_id);
        let extends_base = created_here && head_size == base.size_bytes && base.size_bytes > 0;
        let added = bytes.len() as u64;
        let size_bytes = base.size_bytes.checked_add(added).ok_or_else(|| {
            CoreError::NamespaceCorrupt(format!(
                "content `{}` records a size of {} bytes, too large to append {added} bytes to",
                base.content_id, base.size_bytes
            ))
        })?;
        let algorithm = self.content_writes.store.checksum_algorithm();
        if base.checksum.algorithm() != algorithm {
            return Err(CoreError::NamespaceCorrupt(format!(
                "content `{}` uses `{}`; the store requires `{algorithm}`",
                base.content_id,
                base.checksum.algorithm()
            )));
        }
        let checksum = base
            .checksum
            .crc_combine(&Checksum::compute(algorithm, bytes), added)
            .ok_or_else(|| {
                CoreError::NamespaceCorrupt(format!(
                    "content `{}` has an invalid checksum",
                    base.content_id
                ))
            })?;
        let content_id = if extends_base {
            base.content_id.clone()
        } else {
            ContentId::generate()
        };
        let layout = if extends_base || base.size_bytes == 0 {
            None
        } else {
            let content = self.pieces.content(base);
            let mut layout = materialize_content_layout(
                self.content_writes,
                &self.view().metadata,
                content.as_ref(),
                base,
                RowsExtentUse::Write,
            )
            .await?;
            layout.creator_namespace_id = namespace_id.clone();
            Some(layout)
        };
        Ok(AppendedContent {
            content_ref: ContentRef {
                kind: ContentRefKind::BlobV1,
                content_id: content_id.clone(),
                size_bytes,
                checksum,
            },
            layout,
            pieces: vec![WalInlineContent {
                content_id,
                offset: base.size_bytes,
                bytes: bytes.to_vec(),
            }],
        })
    }
}
