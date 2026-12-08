//! Request preconditions against the candidate pre-state.

use super::publish_path_planning::{is_missing_visible_path, PlanningView};
use crate::authorize::Absence;
use crate::commit::CommitValidationError;
use crate::error::{CoreError, Result};
use crate::metadata::access_revision_no;
use crate::metadata::{ResolvedVisiblePath, VisiblePathError};
use loonfs_objectstore::ObjectStore;
use loonfs_types::{
    AbsolutePath, AccessRevisionNo, AccessRight, AttributesRevisionNo, BindingVersion,
    CommitPrecondition, CommitSeq, DestinationBehavior, DisplayName, InodeId, InodeKind, NameKey,
    RevisionNo, ROOT_INODE_ID,
};
use std::future::Future;

impl<S: ObjectStore + ?Sized> PlanningView<'_, S> {
    /// Checks the request's preconditions in order against the view, which
    /// is the state at `head_seq` before the commit.
    ///
    /// A precondition that isn't met fails with its index. A failure to
    /// evaluate one, such as a missing right, fails without the index.
    pub(super) async fn evaluate_preconditions(
        &self,
        preconditions: &[CommitPrecondition],
        head_seq: CommitSeq,
    ) -> Result<()> {
        for (index, precondition) in preconditions.iter().enumerate() {
            if let Some(mismatch) = self
                .find_precondition_mismatch(precondition, head_seq)
                .await?
            {
                return Err(mismatch.at_precondition(index));
            }
        }
        Ok(())
    }

    async fn find_precondition_mismatch(
        &self,
        precondition: &CommitPrecondition,
        head_seq: CommitSeq,
    ) -> Result<Option<CoreError>> {
        match precondition {
            CommitPrecondition::NamespaceHead { expected_head_seq } => Ok((*expected_head_seq
                != head_seq)
                .then_some(CoreError::StaleHeadPrecondition {
                    expected: *expected_head_seq,
                    actual: head_seq,
                })),
            CommitPrecondition::FileRevision {
                inode_id,
                expected_revision_no,
            } => {
                self.find_file_revision_mismatch(*inode_id, *expected_revision_no)
                    .await
            }
            CommitPrecondition::PathBinding {
                path,
                expected_inode_id,
                expected_binding_version,
            } => {
                self.find_binding_mismatch(
                    path,
                    Some(*expected_inode_id),
                    expected_binding_version.as_ref(),
                )
                .await
            }
            CommitPrecondition::InodeBinding {
                inode_id,
                expected_binding_version,
            } => {
                self.find_inode_binding_mismatch(*inode_id, expected_binding_version)
                    .await
            }
            CommitPrecondition::PathAbsence { path } => self.find_path_absence_mismatch(path).await,
            CommitPrecondition::NameAbsence {
                parent_inode_id,
                display_name,
            } => {
                self.find_name_absence_mismatch(*parent_inode_id, display_name)
                    .await
            }
            CommitPrecondition::AttributesRevision {
                inode_id,
                expected_attributes_revision_no,
            } => {
                self.find_attributes_revision_mismatch(*inode_id, *expected_attributes_revision_no)
                    .await
            }
            CommitPrecondition::AccessRevision {
                inode_id,
                expected_access_revision_no,
            } => {
                self.find_access_revision_mismatch(*inode_id, *expected_access_revision_no)
                    .await
            }
        }
    }

    async fn find_file_revision_mismatch(
        &self,
        inode_id: InodeId,
        expected: RevisionNo,
    ) -> Result<Option<CoreError>> {
        self.authorize(inode_id, AccessRight::Read.into(), Absence::Inode)
            .await?;
        let actual = match self.find_visible_inode(inode_id).await? {
            Some(resolved) => self
                .latest_revision(&resolved)
                .await?
                .map(|revision| revision.revision_no),
            None => None,
        };
        Ok(ensure_expected_revision(inode_id, expected, actual).err())
    }

    async fn find_attributes_revision_mismatch(
        &self,
        inode_id: InodeId,
        expected: AttributesRevisionNo,
    ) -> Result<Option<CoreError>> {
        self.authorize(inode_id, AccessRight::Read.into(), Absence::Inode)
            .await?;
        let actual = self
            .visible_value(inode_id, async {
                Ok(self
                    .metadata
                    .attributes(inode_id)
                    .await?
                    .attributes_revision_no)
            })
            .await?;
        Ok(ensure_expected_attributes_revision(inode_id, expected, actual).err())
    }

    async fn find_access_revision_mismatch(
        &self,
        inode_id: InodeId,
        expected: AccessRevisionNo,
    ) -> Result<Option<CoreError>> {
        self.authorize(inode_id, AccessRight::Read.into(), Absence::Inode)
            .await?;
        let actual = self
            .visible_value(inode_id, async {
                Ok(access_revision_no(
                    self.metadata
                        .latest_access_revision(inode_id)
                        .await?
                        .as_ref(),
                ))
            })
            .await?;
        Ok(ensure_expected_access_revision(inode_id, expected, actual).err())
    }

    async fn find_inode_binding_mismatch(
        &self,
        inode_id: InodeId,
        expected_binding_version: &BindingVersion,
    ) -> Result<Option<CoreError>> {
        self.authorize(inode_id, AccessRight::Read.into(), Absence::Inode)
            .await?;
        match self.resolve_visible_inode(inode_id).await {
            Ok(resolved) => self.find_binding_version_mismatch(&resolved, expected_binding_version),
            Err(CoreError::InodeNotFound(_)) => Ok(Some(
                self.hidden_inode_binding_error(inode_id, expected_binding_version),
            )),
            Err(error) => Err(error),
        }
    }

    async fn find_path_absence_mismatch(&self, path: &AbsolutePath) -> Result<Option<CoreError>> {
        let parent_path = path.parent().unwrap_or_else(AbsolutePath::root);
        let absence = Absence::Path(path.as_str());
        match self.metadata.resolve_visible_path(&parent_path).await {
            Ok(parent) => {
                self.authorize(parent.inode_id, AccessRight::Read.into(), absence)
                    .await?;
                if parent.inode_kind != InodeKind::Directory {
                    return Ok(None);
                }
            }
            Err(error) if is_missing_visible_path(&error) => return Ok(None),
            Err(CoreError::VisiblePath(VisiblePathError::PathComponentNotDirectory {
                inode_id,
                ..
            })) => {
                self.authorize(inode_id, AccessRight::Read.into(), absence)
                    .await?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        }
        self.find_binding_mismatch(path, None, None).await
    }

    async fn find_name_absence_mismatch(
        &self,
        parent_inode_id: InodeId,
        display_name: &DisplayName,
    ) -> Result<Option<CoreError>> {
        match self.resolve_visible_inode(parent_inode_id).await {
            Ok(parent) => {
                self.authorize(parent_inode_id, AccessRight::Read.into(), Absence::Inode)
                    .await?;
                if parent.inode_kind != InodeKind::Directory {
                    return Ok(None);
                }
            }
            Err(CoreError::InodeNotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        }
        let name_key = NameKey::for_display_name(display_name);
        Ok(self
            .metadata
            .visible_child(parent_inode_id, &name_key)
            .await?
            .map(|binding| {
                CommitValidationError::BindingPreconditionMismatch {
                    target: format!("name `{name_key}` under parent inode `{parent_inode_id}`"),
                    expected_inode_id: None,
                    actual_inode_id: Some(binding.child_inode_id),
                }
                .into()
            }))
    }

    async fn find_binding_mismatch(
        &self,
        path: &AbsolutePath,
        expected_inode_id: Option<InodeId>,
        expected_binding_version: Option<&BindingVersion>,
    ) -> Result<Option<CoreError>> {
        let actual = match self.metadata.resolve_visible_path(path).await {
            Ok(binding) => {
                if expected_inode_id.is_some() {
                    self.authorize(
                        binding.inode_id,
                        AccessRight::Read.into(),
                        Absence::Path(path.as_str()),
                    )
                    .await?;
                }
                Some(binding)
            }
            Err(error) if is_missing_visible_path(&error) => None,
            Err(CoreError::VisiblePath(VisiblePathError::PathComponentNotDirectory { .. })) => None,
            Err(error) => return Err(error),
        };
        let actual_inode_id = actual.as_ref().map(|binding| binding.inode_id);
        if actual_inode_id != expected_inode_id {
            return Ok(Some(
                CommitValidationError::BindingPreconditionMismatch {
                    target: format!("path `{path}`"),
                    expected_inode_id,
                    actual_inode_id,
                }
                .into(),
            ));
        }
        match (actual, expected_binding_version) {
            (Some(binding), Some(expected)) => {
                self.find_binding_version_mismatch(&binding, expected)
            }
            _ => Ok(None),
        }
    }

    /// Returns the binding version mismatch of `resolved`, if any.
    ///
    /// The root has no binding version, and its refusal is a failure to
    /// evaluate the precondition rather than a mismatch of it.
    fn find_binding_version_mismatch(
        &self,
        resolved: &ResolvedVisiblePath,
        expected_binding_version: &BindingVersion,
    ) -> Result<Option<CoreError>> {
        match self.ensure_binding_version(resolved, expected_binding_version) {
            Ok(()) => Ok(None),
            Err(CoreError::RootMutationForbidden) => Err(CoreError::RootMutationForbidden),
            Err(mismatch) => Ok(Some(mismatch)),
        }
    }

    /// Returns what `read` returns when `inode_id` is visible, and `None`
    /// when it isn't.
    async fn visible_value<T>(
        &self,
        inode_id: InodeId,
        read: impl Future<Output = Result<T>>,
    ) -> Result<Option<T>> {
        match self.find_visible_inode(inode_id).await? {
            Some(_) => read.await.map(Some),
            None => Ok(None),
        }
    }

    /// Returns `inode_id` resolved to its visible inode, or `None` when it
    /// isn't visible.
    async fn find_visible_inode(&self, inode_id: InodeId) -> Result<Option<ResolvedVisiblePath>> {
        match self.resolve_visible_inode(inode_id).await {
            Ok(resolved) => Ok(Some(resolved)),
            Err(CoreError::InodeNotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// Requires `actual`, a file's current revision (`None` when the file isn't
/// visible), to be the revision that the caller expects.
pub(super) fn ensure_expected_revision(
    inode_id: InodeId,
    expected: RevisionNo,
    actual: Option<RevisionNo>,
) -> Result<()> {
    if actual != Some(expected) {
        return Err(CommitValidationError::BaseRevisionMismatch {
            inode_id,
            expected,
            actual,
        }
        .into());
    }
    Ok(())
}

/// Requires `actual`, an inode's current attributes revision (`None` when
/// the inode isn't visible), to be the revision that the caller expects.
pub(super) fn ensure_expected_attributes_revision(
    inode_id: InodeId,
    expected: AttributesRevisionNo,
    actual: Option<AttributesRevisionNo>,
) -> Result<()> {
    if actual != Some(expected) {
        return Err(
            CommitValidationError::UpdateAttributesBaseRevisionMismatch {
                inode_id,
                expected,
                actual,
            }
            .into(),
        );
    }
    Ok(())
}

/// Requires `actual`, an inode's current access revision (`None` when the
/// inode isn't visible), to be the revision that the caller expects.
pub(super) fn ensure_expected_access_revision(
    inode_id: InodeId,
    expected: AccessRevisionNo,
    actual: Option<AccessRevisionNo>,
) -> Result<()> {
    if actual != Some(expected) {
        return Err(CommitValidationError::UpdateAccessBaseRevisionMismatch {
            inode_id,
            expected,
            actual,
        }
        .into());
    }
    Ok(())
}

pub(super) fn ensure_expected_inode(
    resolved: &ResolvedVisiblePath,
    expected: Option<InodeId>,
    name: &DisplayName,
) -> Result<()> {
    if let Some(expected) = expected {
        if resolved.inode_id != expected {
            return Err(
                crate::commit::CommitValidationError::BindingPreconditionMismatch {
                    target: format!(
                        "name `{}` under parent inode `{}`",
                        NameKey::for_display_name(name),
                        resolved.parent_inode_id.unwrap_or(ROOT_INODE_ID)
                    ),
                    expected_inode_id: Some(expected),
                    actual_inode_id: Some(resolved.inode_id),
                }
                .into(),
            );
        }
    }
    Ok(())
}

/// Field-name family used when validating replacement preconditions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PreconditionFields {
    /// Fields on a file put operation.
    Put,
    /// Destination fields on a move or copy operation.
    Destination,
}

impl PreconditionFields {
    fn names(self) -> (&'static str, &'static str) {
        match self {
            Self::Put => ("expected_revision_no", "expected_inode_id"),
            Self::Destination => (
                "expected_destination_revision_no",
                "expected_destination_inode_id",
            ),
        }
    }
}

/// The file that a request expects to replace or append to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ExpectedFileState {
    /// The inode that the request expects.
    pub(super) inode_id: InodeId,
    /// The revision that the request expects the file to have, if any.
    revision_no: Option<RevisionNo>,
}

impl ExpectedFileState {
    pub(super) fn new(inode_id: InodeId, revision_no: Option<RevisionNo>) -> Self {
        Self {
            inode_id,
            revision_no,
        }
    }

    /// Returns whether the request expects a revision of the file.
    pub(super) fn expects_revision(&self) -> bool {
        self.revision_no.is_some()
    }

    /// Requires `actual`, the current revision of the file (`None` when the
    /// file isn't visible), to be the revision that the request expects, if
    /// it expects one.
    pub(super) fn ensure_revision(&self, actual: Option<RevisionNo>) -> Result<()> {
        match self.revision_no {
            Some(expected) => ensure_expected_revision(self.inode_id, expected, actual),
            None => Ok(()),
        }
    }
}

/// Validates a replacement precondition and returns the required file state.
pub(super) fn validate_expected_file_state(
    behavior: DestinationBehavior,
    expected_inode_id: Option<InodeId>,
    expected_revision_no: Option<RevisionNo>,
    fields: PreconditionFields,
) -> Result<Option<ExpectedFileState>> {
    let (revision_field, inode_field) = fields.names();
    if behavior == DestinationBehavior::NoReplace
        && (expected_inode_id.is_some() || expected_revision_no.is_some())
    {
        return Err(CoreError::InvalidCommitField {
            field: if expected_inode_id.is_some() {
                inode_field
            } else {
                revision_field
            },
            message: "destination preconditions require replace behavior".to_owned(),
        });
    }
    let Some(inode_id) = expected_inode_id else {
        if expected_revision_no.is_some() {
            return Err(requires_inode(revision_field, inode_field));
        }
        return Ok(None);
    };
    Ok(Some(ExpectedFileState::new(inode_id, expected_revision_no)))
}

/// Rejects a revision precondition in `revision_field` without an inode
/// precondition.
pub(super) fn validate_revision_precondition(
    expected_inode_id: Option<InodeId>,
    has_revision: bool,
    revision_field: &'static str,
) -> Result<()> {
    if has_revision && expected_inode_id.is_none() {
        return Err(requires_inode(revision_field, "expected_inode_id"));
    }
    Ok(())
}

fn requires_inode(revision_field: &'static str, inode_field: &'static str) -> CoreError {
    CoreError::InvalidCommitField {
        field: revision_field,
        message: format!(
            "`{revision_field}` names the revision of one inode; pair it with `{inode_field}` so the precondition names which inode"
        ),
    }
}
