//! Publish plans that restore an earlier file revision.

use super::planner::OperationPlanningSession;
use super::publish_path_planning::Target;
use crate::error::Result;
use loonfs_objectstore::ObjectStore;
use loonfs_types::{AccessRight, AccessRights, RevisionNo};

impl<S: ObjectStore + ?Sized> OperationPlanningSession<'_, '_, S> {
    /// Plans a new current revision of the file `target` with the bytes of
    /// its earlier revision `source_revision_no`, which a restore copies as
    /// a copy does (see [`Self::copy_content`]).
    pub(super) async fn plan_restore_revision(
        &mut self,
        target: Target<'_>,
        source_revision_no: RevisionNo,
    ) -> Result<()> {
        let required = AccessRights::from_iter([AccessRight::Write, AccessRight::History]);
        let target = self
            .view()
            .resolve_authorized_target(target, required)
            .await?;
        target.ensure_file()?;
        let source = self
            .commit
            .resolve_restore_source_revision(target.inode_id(), source_revision_no)
            .await?;
        let content_ref = self.copy_content(&source.content_ref).await?;
        let binding = self.view().source_binding(target.resolved())?;
        self.commit.replace_file(binding, &content_ref, None).await
    }
}
