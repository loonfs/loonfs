//! Merging a fork into a namespace, and rebasing a fork: the requests, where
//! a fork's next merge starts, the conflict that a refused merge reports, and
//! a rebase's conflict report.

use crate::{
    AbsolutePath, Commit, CommitId, CommitSeq, ContentRef, InodeId, Merge, NamespaceId,
    NamespaceMetadata, RevisionNo,
};
use serde::{Deserialize, Serialize};

/// A request to merge a fork's commits into a namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MergeForkRequest {
    /// The fork whose commits the merge applies. It has to be a fork of the namespace that the
    /// request merges into.
    pub source_namespace_id: NamespaceId,
    /// The fork sequence that the merge applies the fork's commits through. Without it, the merge
    /// applies them through the fork's head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub source_through_seq: Option<CommitSeq>,
    /// The caller's idempotency key for the merge.
    pub commit_id: CommitId,
    /// An annotation from the caller. The message is part of the merge's identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub message: Option<String>,
}

/// A request to create a rebase's new fork: a new fork of the namespace that a fork was forked
/// from, which the fork's unmerged commits are then replayed into.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ForkNamespaceForRebaseRequest {
    /// The fork whose unmerged commits the new fork's replay commits replay. It has to be a fork
    /// of the namespace that the request identifies in its path.
    pub source_namespace_id: NamespaceId,
    /// The durable ID of the new fork. Without this field, LoonFS generates an ID. The response's
    /// `namespace_id` is the new fork's ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub new_namespace_id: Option<NamespaceId>,
}

/// A request to replay a fork's unmerged commits into a rebase's new fork as one replay commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplayForkRequest {
    /// The fork whose unmerged commits the replay commit replays. The namespace that the request
    /// identifies in its path has to be a rebase's new fork for this fork.
    pub source_namespace_id: NamespaceId,
    /// The fork sequence that the replay commit replays the fork's commits through. Without it,
    /// the replay commit replays them through the fork's head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub source_through_seq: Option<CommitSeq>,
    /// The caller's idempotency key for the replay commit.
    pub commit_id: CommitId,
    /// An annotation from the caller. The message is part of the replay commit's identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub message: Option<String>,
}

/// The result of a replay commit: the new fork, the replay commit, and the
/// changes that the replay commit left out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ReplayForkResponse {
    /// The new fork after the replay commit. The server reads it again for a retry, so a retry's
    /// can be newer.
    pub namespace: NamespaceMetadata,
    /// The replay commit applied to the new fork. While the commit's receipt is retained, a
    /// matching retry with the same commit ID returns the original replay commit.
    pub commit: Commit,
    /// The replay commit's conflict report, with one entry for each conflicting change that the
    /// replay commit didn't apply, so an inode whose content and attributes both conflict has two
    /// entries. It's empty when the replay commit left nothing out. The replay commit's merge
    /// record stores the report, so while the commit's receipt is retained, a matching retry with
    /// the same commit ID returns the stored report.
    pub conflicts: Vec<MergeConflict>,
}

/// Where a fork's next merge into a namespace starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct NextMergeRange {
    /// The namespace that the fork merges into (or, for a rebase, the rebase's new fork).
    pub namespace_id: NamespaceId,
    /// The fork whose next merge range was queried.
    pub source_namespace_id: NamespaceId,
    /// The sequence that the fork was made at, of the namespace or, for a rebase's new fork, of
    /// the namespace that the rebase forked.
    pub fork_point_seq: CommitSeq,
    /// The fork's head sequence when the server read it.
    pub source_head_seq: CommitSeq,
    /// Whether the fork can merge again, and where its next merge starts.
    #[serde(flatten)]
    pub outcome: NextMergeRangeOutcome,
}

/// Whether a fork can merge into a namespace again, and where its next merge starts.
///
/// A newer server can return an outcome that isn't listed here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum NextMergeRangeOutcome {
    /// The fork can merge again.
    Open {
        /// The fork's newest range in the namespace's merge index, which the next merge
        /// continues. It's absent before the fork's first merge. In a rebase's new fork, it's the fork's newest
        /// replay commit, never a merge that the new fork inherited.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        merge: Option<Merge>,
        /// The fork sequence that the next merge starts after: the newest merge's
        /// `source_through_seq`, or the fork point before the fork's first merge. In a rebase's
        /// new fork, it's the new fork's `resume_after_seq` before the first replay commit.
        next_after_seq: CommitSeq,
    },
    /// The range starts below the fork's own retention floor, so a merge of the fork returns
    /// `below_retention_floor`, because the fork no longer keeps the history that the merge's net
    /// change needs.
    RangeStartBelowFloor {
        /// The fork's newest range in the namespace's merge index, as for `open`. It's absent
        /// before the fork's first merge.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        merge: Option<Merge>,
        /// The fork sequence that the next merge would start after, as for `open`.
        next_after_seq: CommitSeq,
        /// The fork's retention floor, which is above `next_after_seq`.
        source_retention_floor_seq: CommitSeq,
    },
    /// The fork point is below the namespace's retention floor, so a merge of the fork returns
    /// `below_retention_floor`. The outcome doesn't say where the next merge would start, because
    /// a compaction might have removed the fork's newest merge from the namespace's merge index.
    ForkPointBelowFloor {
        /// The namespace's retention floor, which is above the fork point (for a rebase's new
        /// fork, above the new fork's own fork point).
        retention_floor_seq: CommitSeq,
    },
    /// A rebase's new fork already merged the fork's work into the namespace, so a merge or a
    /// rebase of the fork returns `invalid_request`. To continue, a caller forks the namespace
    /// again and copies the changes that it wants to keep.
    Covered {
        /// The fork's newest range in the namespace's merge index, which the new fork's replay
        /// commits applied.
        merge: Merge,
        /// The rebase's new fork whose merge covered `merge`.
        covered_by_namespace_id: NamespaceId,
    },
    /// An outcome from a newer server. This variant doesn't include the outcome's own fields.
    #[serde(other)]
    Unknown,
}

/// One inode whose change a merge can't apply, because the target changed the inode after the
/// fork point, hides it, or has the name that the change needs.
///
/// `kind` is the check of the conflict rule that the change failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MergeConflict {
    /// The file's current revision was committed after the fork point by a commit that isn't a
    /// merge of this fork.
    Content(MergeTargetConflict),
    /// The inode's current binding was committed after the fork point by a commit that isn't a
    /// merge of this fork.
    Binding(MergeTargetConflict),
    /// The inode's current attribute row was committed after the fork point by a commit that
    /// isn't a merge of this fork.
    Attributes(MergeTargetConflict),
    /// The inode's current access row was committed after the fork point by a commit that isn't a
    /// merge of this fork.
    Access(MergeTargetConflict),
    /// A deletion hides the inode or one of its ancestors, or the parent that an inode that the
    /// fork created or moved needs.
    Visibility(MergeTargetConflict),
    /// Another inode has the name that the fork's create or move needs. `target` is the version
    /// of that inode.
    Name(MergeTargetConflict),
    /// Something below a directory that the fork deleted or moved changed after the fork point.
    Subtree(MergeTargetConflict),
    /// The change depends on a change that a rebase's replay commit skipped: a create, a
    /// restore, or a move into a directory whose create or restore was skipped, or the delete of
    /// a directory that still contains an inode whose move out of it was skipped.
    Dependency(MergeDependencyConflict),
}

impl MergeConflict {
    /// Returns which check of the conflict rule the change failed.
    pub fn kind(&self) -> MergeConflictKind {
        match self {
            Self::Content(_) => MergeConflictKind::Content,
            Self::Binding(_) => MergeConflictKind::Binding,
            Self::Attributes(_) => MergeConflictKind::Attributes,
            Self::Access(_) => MergeConflictKind::Access,
            Self::Visibility(_) => MergeConflictKind::Visibility,
            Self::Name(_) => MergeConflictKind::Name,
            Self::Subtree(_) => MergeConflictKind::Subtree,
            Self::Dependency(_) => MergeConflictKind::Dependency,
        }
    }

    /// Returns the inode, which has the same ID in the fork and in the target.
    pub fn inode_id(&self) -> InodeId {
        match self {
            Self::Dependency(conflict) => conflict.inode_id,
            Self::Content(conflict)
            | Self::Binding(conflict)
            | Self::Attributes(conflict)
            | Self::Access(conflict)
            | Self::Visibility(conflict)
            | Self::Name(conflict)
            | Self::Subtree(conflict) => conflict.inode_id,
        }
    }

    /// Returns the version that the fork started from, or `None` for an inode that the fork
    /// created.
    pub fn base(&self) -> Option<&MergeConflictVersion> {
        match self {
            Self::Dependency(conflict) => conflict.base.as_ref(),
            Self::Content(conflict)
            | Self::Binding(conflict)
            | Self::Attributes(conflict)
            | Self::Access(conflict)
            | Self::Visibility(conflict)
            | Self::Name(conflict)
            | Self::Subtree(conflict) => conflict.base.as_ref(),
        }
    }

    /// Returns the fork's version at the end of the merge's range, or `None` for an inode that
    /// the fork deleted.
    pub fn source(&self) -> Option<&MergeConflictVersion> {
        match self {
            Self::Dependency(conflict) => conflict.source.as_ref(),
            Self::Content(conflict)
            | Self::Binding(conflict)
            | Self::Attributes(conflict)
            | Self::Access(conflict)
            | Self::Visibility(conflict)
            | Self::Name(conflict)
            | Self::Subtree(conflict) => conflict.source.as_ref(),
        }
    }

    /// Returns the target's version that the conflict reports, or `None` when the target deleted
    /// or hides the inode, and for a `dependency` conflict.
    pub fn target(&self) -> Option<&MergeConflictVersion> {
        match self {
            Self::Dependency(_) => None,
            Self::Content(conflict)
            | Self::Binding(conflict)
            | Self::Attributes(conflict)
            | Self::Access(conflict)
            | Self::Visibility(conflict)
            | Self::Name(conflict)
            | Self::Subtree(conflict) => conflict.target.as_ref(),
        }
    }

    /// Returns the fork's version of the inode whose change was skipped, for a `dependency`
    /// conflict.
    pub fn dependency(&self) -> Option<&MergeConflictVersion> {
        match self {
            Self::Dependency(conflict) => Some(&conflict.dependency),
            _ => None,
        }
    }
}

/// The versions of an inode whose change conflicts with the target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MergeTargetConflict {
    /// The inode. It has the same ID in the fork and in the target.
    #[serde(with = "crate::inode_id::public")]
    pub inode_id: InodeId,
    /// The version that the fork started from, which is the target's version at the fork point.
    /// It's absent for an inode that the fork created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub base: Option<MergeConflictVersion>,
    /// The fork's version at the end of the merge's range. It's absent for an inode that the fork
    /// deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub source: Option<MergeConflictVersion>,
    /// The target's current version. It's absent when the target deleted or hides the inode. For
    /// a `name` conflict, it's the version of the inode that has the name in the target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub target: Option<MergeConflictVersion>,
}

/// The versions of an inode whose change depends on a change that a replay commit skipped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MergeDependencyConflict {
    /// The inode. It has the same ID in the fork and in the target.
    #[serde(with = "crate::inode_id::public")]
    pub inode_id: InodeId,
    /// The version that the fork started from, which is the target's version at the fork point.
    /// It's absent for an inode that the fork created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub base: Option<MergeConflictVersion>,
    /// The fork's version at the end of the merge's range. It's absent for an inode that the fork
    /// deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub source: Option<MergeConflictVersion>,
    /// The fork's version of the inode whose change was skipped (the directory, or the moved
    /// inode), so its path is the `source` path of that inode's own entry.
    pub dependency: MergeConflictVersion,
}

/// Which check of the conflict rule a merge's change failed, as [`MergeConflict::kind`] returns
/// it. Each value is the `kind` of the [`MergeConflict`] variant with the same name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MergeConflictKind {
    /// See [`MergeConflict::Content`].
    Content,
    /// See [`MergeConflict::Binding`].
    Binding,
    /// See [`MergeConflict::Attributes`].
    Attributes,
    /// See [`MergeConflict::Access`].
    Access,
    /// See [`MergeConflict::Visibility`].
    Visibility,
    /// See [`MergeConflict::Name`].
    Name,
    /// See [`MergeConflict::Subtree`].
    Subtree,
    /// See [`MergeConflict::Dependency`].
    Dependency,
}

/// One version of an inode in a merge conflict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MergeConflictVersion {
    /// The inode's path in that version, built from the stored display names.
    #[serde(deserialize_with = "crate::path::deserialize_derived_path")]
    pub path: AbsolutePath,
    /// The file's revision in that version. A directory has none.
    #[serde(flatten, default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub revision: Option<MergeConflictRevision>,
}

/// A file's revision in one version of a merge conflict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MergeConflictRevision {
    /// The file's revision number in that version. A directory has none.
    #[cfg_attr(feature = "openapi", schema(required = false))]
    pub revision_no: RevisionNo,
    /// The file's content in that version. This field is present exactly when `revision_no` is
    /// present.
    #[cfg_attr(feature = "openapi", schema(required = false))]
    pub content_ref: ContentRef,
}

/// The bound that a merge's size exceeded, which the details of a `merge_too_large` error report.
///
/// A newer server can return a bound that isn't listed here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum MergeBound {
    /// One WAL object, which stores the merge's commit and any other merges in its batch.
    WalObject,
    /// The server's merge allowance, which limits the estimated peak memory of the merges that
    /// the server plans and publishes at the same time.
    MergeAllowance,
    /// The number of inodes that one WAL object could contain operations for. The commits in the
    /// merge's range touched more inodes than that.
    TouchedInodes,
    /// A bound from a newer server. It serializes as `unknown`.
    #[serde(other)]
    Unknown,
}

impl MergeBound {
    /// Returns the bound in words, for an error message.
    pub fn describe(self) -> &'static str {
        match self {
            Self::WalObject => "one WAL object",
            Self::MergeAllowance => "the merge allowance",
            Self::TouchedInodes => "the inodes that one WAL object can change",
            Self::Unknown => "a bound of the server",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks that each outcome of the next-range query is tagged with `outcome` beside the
    /// fields that every response has, and that each response round-trips.
    #[test]
    fn a_next_range_outcome_is_tagged_beside_the_common_fields() {
        let merge = Merge {
            source_namespace_id: NamespaceId::parse("demo-branch").expect("namespace id"),
            source_after_seq: CommitSeq(418),
            source_through_seq: CommitSeq(425),
        };
        let merge_json = serde_json::json!({
            "source_namespace_id": "demo-branch",
            "source_after_seq": 418,
            "source_through_seq": 425
        });
        let cases = [
            (
                NextMergeRangeOutcome::Open {
                    merge: Some(merge.clone()),
                    next_after_seq: CommitSeq(425),
                },
                serde_json::json!({"outcome": "open", "merge": merge_json, "next_after_seq": 425}),
            ),
            (
                NextMergeRangeOutcome::Open {
                    merge: None,
                    next_after_seq: CommitSeq(418),
                },
                serde_json::json!({"outcome": "open", "next_after_seq": 418}),
            ),
            (
                NextMergeRangeOutcome::RangeStartBelowFloor {
                    merge: Some(merge.clone()),
                    next_after_seq: CommitSeq(425),
                    source_retention_floor_seq: CommitSeq(430),
                },
                serde_json::json!({
                    "outcome": "range_start_below_floor",
                    "merge": merge_json,
                    "next_after_seq": 425,
                    "source_retention_floor_seq": 430
                }),
            ),
            (
                NextMergeRangeOutcome::ForkPointBelowFloor {
                    retention_floor_seq: CommitSeq(450),
                },
                serde_json::json!({"outcome": "fork_point_below_floor", "retention_floor_seq": 450}),
            ),
            (
                NextMergeRangeOutcome::Covered {
                    merge,
                    covered_by_namespace_id: NamespaceId::parse("demo-branch-2")
                        .expect("namespace id"),
                },
                serde_json::json!({
                    "outcome": "covered",
                    "merge": merge_json,
                    "covered_by_namespace_id": "demo-branch-2"
                }),
            ),
        ];
        for (outcome, mut expected) in cases {
            let response = NextMergeRange {
                namespace_id: NamespaceId::parse("demo").expect("namespace id"),
                source_namespace_id: NamespaceId::parse("demo-branch").expect("source id"),
                fork_point_seq: CommitSeq(418),
                source_head_seq: CommitSeq(440),
                outcome,
            };
            expected["namespace_id"] = serde_json::json!("demo");
            expected["source_namespace_id"] = serde_json::json!("demo-branch");
            expected["fork_point_seq"] = serde_json::json!(418);
            expected["source_head_seq"] = serde_json::json!(440);
            let encoded = serde_json::to_value(&response).expect("serialize the next range");
            assert_eq!(encoded, expected);
            let decoded: NextMergeRange =
                serde_json::from_value(encoded).expect("decode the next range");
            assert_eq!(decoded, response);
        }
    }

    /// Checks that a client decodes an outcome from a newer server as `Unknown`, with the fields
    /// that every response has.
    #[test]
    fn a_next_range_outcome_from_a_newer_server_decodes_as_unknown() {
        let response: NextMergeRange = serde_json::from_value(serde_json::json!({
            "namespace_id": "demo",
            "source_namespace_id": "demo-branch",
            "fork_point_seq": 418,
            "source_head_seq": 440,
            "outcome": "paused",
            "until_seq": 450
        }))
        .expect("a newer outcome decodes");
        assert_eq!(response.outcome, NextMergeRangeOutcome::Unknown);
        assert_eq!(response.namespace_id.as_str(), "demo");
        assert_eq!(response.source_namespace_id.as_str(), "demo-branch");
        assert_eq!(response.source_head_seq, CommitSeq(440));
    }

    /// Checks that a conflict is tagged with `kind` beside the fields of its kind, that each
    /// kind round-trips, and that a conflict with a field of another kind, or without the
    /// `dependency` of a `dependency` conflict, doesn't decode.
    #[test]
    fn a_merge_conflict_has_only_the_fields_of_its_kind() {
        let version = serde_json::json!({"path": "/docs/a.txt"});
        let content = serde_json::json!({
            "kind": "content",
            "inode_id": "ino_000000r0000013kje0d47gc8kw",
            "base": version,
            "source": version,
            "target": version
        });
        let dependency = serde_json::json!({
            "kind": "dependency",
            "inode_id": "ino_000000r0000013kje0d47gc8kw",
            "source": version,
            "dependency": version
        });
        for (value, kind) in [
            (&content, MergeConflictKind::Content),
            (&dependency, MergeConflictKind::Dependency),
        ] {
            let conflict: MergeConflict =
                serde_json::from_value(value.clone()).expect("decode the conflict");
            assert_eq!(conflict.kind(), kind);
            assert_eq!(
                conflict.target().is_some(),
                kind == MergeConflictKind::Content
            );
            assert_eq!(
                conflict.dependency().is_some(),
                kind == MergeConflictKind::Dependency
            );
            assert_eq!(
                &serde_json::to_value(&conflict).expect("serialize the conflict"),
                value
            );
        }

        let mut content_with_dependency = content.clone();
        content_with_dependency["dependency"] = version.clone();
        let mut dependency_with_target = dependency.clone();
        dependency_with_target["target"] = version.clone();
        let mut dependency_without_version = dependency.clone();
        dependency_without_version
            .as_object_mut()
            .expect("a conflict is an object")
            .remove("dependency");
        for (name, value) in [
            (
                "a `content` conflict with a dependency",
                content_with_dependency,
            ),
            (
                "a `dependency` conflict with a target",
                dependency_with_target,
            ),
            (
                "a `dependency` conflict without its dependency",
                dependency_without_version,
            ),
        ] {
            assert!(
                serde_json::from_value::<MergeConflict>(value).is_err(),
                "{name} decoded"
            );
        }
    }
}
