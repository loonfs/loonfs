//! A rebase's replay commit: the merge of a fork into a new fork of the
//! fork's source, classified against the new fork's head with the source's
//! history read through the new fork's snapshot, which skips the changes that
//! conflict and reports them
//! ([design note](https://github.com/loonfs/loonfs/blob/main/docs/design/merge.md#rebasing)).

use super::classify::{Classifier, SubtreeCheck};
use super::operations::{BindingChange, Skip};
use super::state::{LoadedSteps, StateReader};
use super::targets::Targets;
use super::{
    ensure_range_start_retained, fork_point, merge_start, range_start, rebase_basis,
    MergeAllowance, MergeRequest,
};
use crate::commit::engine::CommitCandidate;
use crate::engine::{NamespaceEngine, RuntimeReadContext};
use crate::error::{CoreError, Result};
use crate::metadata::AncestorWalk;
use crate::path::read::LoadedMetadataView;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::ForkBasis;
use loonfs_types::format::wal::MergeRecord;
use loonfs_types::{AbsolutePath, CommitSeq, InodeId, InodeKind, MergeConflict, MergeConflictKind};
use std::collections::{BTreeSet, HashMap, HashSet};

/// A replay commit planned against the head of a rebase's new fork, whose
/// merge record stores the conflict report of the changes that it leaves
/// out.
#[derive(Debug)]
pub struct ReplayPlan {
    candidate: CommitCandidate,
    record: MergeRecord,
}

impl ReplayPlan {
    /// Returns the replay commit's merge record, with the range of the
    /// fork's commits that the replay commit examines and the conflict
    /// report.
    pub fn record(&self) -> &MergeRecord {
        &self.record
    }

    /// Returns the replay commit.
    pub fn into_candidate(self) -> CommitCandidate {
        self.candidate
    }
}

/// What a replay commit's classification has beyond a merge's: the source
/// through the new fork's snapshot, and the conflict report.
pub(super) struct Replay<'v, S: ObjectStore + ?Sized> {
    /// The namespace that the rebase forked, read through the new fork's snapshot,
    /// whose history at or below the new fork's fork point the
    /// classification reads.
    pub(super) snapshot: &'v LoadedMetadataView<'v, S>,
    /// Every conflict, in the order that the classification finds them.
    pub(super) report: Vec<MergeConflict>,
}

/// Where a replay commit's range starts, and the fork basis of the new fork
/// that the range start was checked against.
struct ReplayRange<'a> {
    basis: &'a ForkBasis,
    fork_point_seq: CommitSeq,
    source_after_seq: CommitSeq,
}

/// One part of the history after the fork point that the subtree check
/// reads with one diff: the merged-into namespace's history for a merge, and
/// for a replay commit, the source's part through the new fork's snapshot or the
/// new fork's own part above its fork point.
pub(super) struct HistoryPart<'v, S: ObjectStore + ?Sized> {
    pub(super) view: &'v LoadedMetadataView<'v, S>,
    pub(super) from_seq: CommitSeq,
    pub(super) to_seq: CommitSeq,
    /// Each checked directory's path at the end of the part, with the
    /// directory's index in the checks. A directory with no path there is
    /// left out.
    pub(super) paths: Vec<(usize, AbsolutePath)>,
}

impl<S: ObjectStore, M> NamespaceEngine<S, M> {
    /// Returns the fork point of `fork`, read at `fork_context`, after it
    /// checks that `fork` is a fork of this namespace, read at `context`, that
    /// the fork point is at or above this namespace's retention floor, that
    /// no rebase's new fork merged the fork's work (see [`merge_start`]), and
    /// that the start of the fork's unmerged range is at or above the fork's
    /// own retention floor. A rebase makes these checks before it creates its
    /// new fork.
    pub async fn fork_point_for_rebase<F>(
        &self,
        context: &RuntimeReadContext,
        fork: &NamespaceEngine<S, F>,
        fork_context: &RuntimeReadContext,
    ) -> Result<CommitSeq> {
        let main = self.namespace.load_metadata_view(context).await?;
        let fork_view = fork.namespace.load_metadata_view(fork_context).await?;
        let fork_point_seq = fork_point(fork_view.head(), &main.head().namespace_id)?;
        let start = merge_start(
            &main.metadata_view(),
            main.head(),
            &fork_view.head().namespace_id,
            fork_point_seq,
        )
        .await??;
        ensure_range_start_retained(&fork_view, start.after_seq)?;
        Ok(fork_point_seq)
    }

    /// Checks that this namespace, read at `context`, is a rebase's new fork
    /// for `fork`, read at `fork_context`, and that the replay commit's range
    /// starts at or above both floors, as [`Self::plan_replay`] does, and
    /// returns this namespace's fork basis, which identifies the snapshot that
    /// the plan reads the source through. It also checks that a request's
    /// `through_seq` is above the range's start. A caller runs the checks
    /// before it takes a snapshot of the fork, so a request that would fail
    /// them folds nothing, claims nothing, and writes nothing.
    pub async fn check_replay<F>(
        &self,
        context: &RuntimeReadContext,
        fork: &NamespaceEngine<S, F>,
        fork_context: &RuntimeReadContext,
        request: &MergeRequest,
    ) -> Result<ForkBasis> {
        let new_fork = self.namespace.load_metadata_view(context).await?;
        let fork_view = fork.namespace.load_metadata_view(fork_context).await?;
        let range = replay_range_start(&new_fork, &fork_view, request).await?;
        if let Some(through_seq) = request.through_seq {
            super::ensure_commits_through(
                &request.source_namespace_id,
                range.source_after_seq,
                through_seq,
            )?;
        }
        Ok(range.basis.clone())
    }

    /// Plans a replay commit of `fork`, read at `fork_context`, into this
    /// namespace, a rebase's new fork read at `context`. `snapshot_context`
    /// reads this namespace through its fork point snapshot, which describes
    /// the namespace that the rebase forked at the new fork's fork point. A
    /// `snapshot_context` at another manifest returns `namespace_corrupt`
    /// ([design note](https://github.com/loonfs/loonfs/blob/main/docs/design/merge.md#rebasing)).
    /// A `snapshot_context` of another namespace panics, as in every read.
    /// `fork_context` is a read of the fork through a snapshot, as for
    /// [`Self::plan_merge`], and any other panics.
    ///
    /// The plan takes the range's start from this namespace's own replay
    /// rows or `resume_after_seq`, and checks it against both floors, as
    /// [`Self::plan_merge`] does for a merge. It classifies the fork's net
    /// change against this namespace's head, which supplies the current
    /// values, the preconditions, the name and visibility checks, and the
    /// order. It reads whether a row at or below this namespace's fork point
    /// is the fork's own, the base version, and the source's part of a
    /// subtree check through the snapshot, and the rest from this namespace. It
    /// fails with `merge_too_large` when the commit wouldn't fit one WAL
    /// object or `allowance`, skips each conflicting change and each change
    /// that depends on a skipped one, and reports them in the replay
    /// commit's merge record, whose size counts toward those bounds. Like a merge's
    /// commit, a replay commit that deletes or moves a directory, or moves an
    /// inode through a temporary name, expects this namespace's head,
    /// because another writer can commit into a rebase's new fork while the
    /// rebase runs. For a replay with a subject, the plan checks the
    /// subject's rights on the replay commit as [`Self::plan_merge`] does,
    /// so the commit's `inode_not_found` means that this namespace changed
    /// after the plan. For a `context` that reads below this namespace's
    /// head, the plan returns `invalid_request`, as a merge's plan does.
    #[allow(
        clippy::too_many_arguments,
        reason = "a replay reads this namespace at two contexts and the fork at a third"
    )]
    pub async fn plan_replay<F>(
        &self,
        context: &RuntimeReadContext,
        fork: &NamespaceEngine<S, F>,
        fork_context: &RuntimeReadContext,
        snapshot_context: &RuntimeReadContext,
        request: &MergeRequest,
        prepared_at_ms: u64,
        allowance: MergeAllowance,
    ) -> Result<ReplayPlan> {
        super::assert_fork_read_at_a_snapshot(fork_context);
        super::ensure_read_at_head(context)?;
        let new_fork = self.namespace.load_metadata_view(context).await?;
        let fork_view = fork.namespace.load_metadata_view(fork_context).await?;
        let ReplayRange {
            basis,
            fork_point_seq,
            source_after_seq,
        } = replay_range_start(&new_fork, &fork_view, request).await?;
        let snapshot = self.namespace.load_metadata_view(snapshot_context).await?;
        let snapshot_manifest_no = basis.fork_point_snapshot_id.manifest_no();
        if snapshot.anchor.manifest_no != snapshot_manifest_no {
            return Err(CoreError::NamespaceCorrupt(format!(
                "a replay commit reads `{}` at manifest `{snapshot_manifest_no}` through its \
                 fork point snapshot, but its snapshot context is at manifest `{}`",
                new_fork.head().namespace_id,
                snapshot.anchor.manifest_no
            )));
        }
        let planned = self
            .plan_merge_commit(
                &new_fork,
                Some(&snapshot),
                fork,
                &fork_view,
                (fork_point_seq, source_after_seq),
                request,
                prepared_at_ms,
                &allowance,
            )
            .await?;
        // The candidate leaves out the skipped changes, so this checks the
        // rights for the changes that the commit applies.
        self.check_merge_rights(&new_fork, &planned.candidate, prepared_at_ms)
            .await?;
        Ok(ReplayPlan {
            candidate: planned.candidate,
            record: planned.record,
        })
    }
}

/// Returns the fork point and the start of a replay commit's range into
/// `new_fork`, which has to be a rebase's new fork for `fork_view`'s
/// namespace, with the new fork's basis. The fork point is the sequence of
/// the namespace that the rebase forked, and the range starts as
/// [`range_start`] says, with the new fork's own replay rows or
/// `resume_after_seq`.
async fn replay_range_start<'a, S: ObjectStore + ?Sized>(
    new_fork: &'a LoadedMetadataView<'_, S>,
    fork_view: &LoadedMetadataView<'_, S>,
    request: &MergeRequest,
) -> Result<ReplayRange<'a>> {
    let fork_id = &fork_view.head().namespace_id;
    let Some((basis, _)) = rebase_basis(new_fork.head(), fork_id) else {
        return Err(CoreError::InvalidMerge {
            param: "source_namespace_id",
            message: format!(
                "namespace `{}` isn't a rebase of fork `{fork_id}`",
                new_fork.head().namespace_id
            ),
        });
    };
    let (fork_point_seq, source_after_seq) = range_start(
        new_fork,
        fork_view,
        request,
        &basis.manifest.owner_namespace_id,
    )
    .await?;
    Ok(ReplayRange {
        basis,
        fork_point_seq,
        source_after_seq,
    })
}

impl<'v, S: ObjectStore + ?Sized> Classifier<'v, S> {
    /// Returns the parts of the history after the fork point that the
    /// subtree check of `checks` reads: the merged-into namespace's history
    /// up to its head for a merge, and for a replay commit, the source's
    /// history through the snapshot up to the new fork's fork point, at each
    /// directory's path there, and the new fork's own history above it, at
    /// each directory's current path.
    pub(super) async fn history_parts(
        &self,
        checks: &[SubtreeCheck],
    ) -> Result<Vec<HistoryPart<'v, S>>> {
        let main = self.main;
        let current_paths = || {
            checks
                .iter()
                .enumerate()
                .map(|(index, check)| (index, check.path.clone()))
                .collect()
        };
        let Some(snapshot) = self.replay.as_ref().map(|replay| replay.snapshot) else {
            return Ok(vec![HistoryPart {
                view: main,
                from_seq: self.fork_point_seq,
                to_seq: main.head().seq,
                paths: current_paths(),
            }]);
        };
        let own_fork_point_seq = snapshot.head().seq;
        let mut parts = Vec::with_capacity(2);
        // A directory that an earlier replay commit created has no path at
        // the new fork's fork point, and nothing below it changed before.
        // The checks are in inode ID order, because the plans that add them
        // are.
        let mut snapshot_head = StateReader::new(snapshot.metadata_view(), &self.memory);
        let mut snapshot_paths = Vec::with_capacity(checks.len());
        let mut steps = LoadedSteps::new(checks.iter().map(|check| check.directory).collect());
        let mut index = 0;
        while let Some(step) = steps.next(&[snapshot_head.view()]).await {
            for &directory in step {
                let path = snapshot_head
                    .state(directory)
                    .await?
                    .and_then(|state| state.path);
                snapshot_paths.extend(path.map(|path| (index, path)));
                index += 1;
            }
        }
        if !snapshot_paths.is_empty() {
            parts.push(HistoryPart {
                view: snapshot,
                from_seq: self.fork_point_seq,
                to_seq: own_fork_point_seq,
                paths: snapshot_paths,
            });
        }
        if main.head().seq > own_fork_point_seq {
            parts.push(HistoryPart {
                view: main,
                from_seq: own_fork_point_seq,
                to_seq: main.head().seq,
                paths: current_paths(),
            });
        }
        Ok(parts)
    }

    /// Leaves out the skipped parts of the plans, and records a `dependency`
    /// conflict for each change that depends on a skipped change, in the
    /// order that it finds them:
    ///
    /// - a change whose inode a skipped create or restore of a directory
    ///   would make reachable (see [`Targets::depends_on`]),
    /// - the delete of a directory that still contains an inode whose move
    ///   out of it was skipped, which the delete would delete in the new
    ///   fork, and
    /// - a create or a move that takes a name that a skipped change would
    ///   have freed, which is a `name` conflict.
    ///
    /// Each pass records at least one conflict, so the loop runs at most
    /// once for each plan. A skipped inode's ancestors are read once, when
    /// it's first skipped, because a later pass only skips more deletes.
    pub(super) async fn skip_conflicts(&mut self, targets: &Targets) -> Result<()> {
        let deleted_directories: HashSet<_> = self
            .plans
            .iter()
            .filter(|plan| {
                plan.kind == InodeKind::Directory
                    && matches!(plan.binding, Some(BindingChange::Delete { .. }))
            })
            .map(|plan| plan.inode_id)
            .collect();
        let mut examined = HashSet::new();
        loop {
            let mut recorded = self.block_takers(&targets.holders).await?;
            recorded += self
                .skip_changes_in_skipped_directories(&targets.depends_on)
                .await?;
            recorded += self
                .skip_deletes_of_skipped_moves(&deleted_directories, &mut examined)
                .await?;
            if recorded == 0 {
                break;
            }
        }
        let skipped = &self.skipped;
        self.plans
            .retain_mut(|plan| match skipped.get(&plan.inode_id) {
                Some(Skip::Whole) => false,
                Some(Skip::Binding) => {
                    plan.binding = None;
                    true
                }
                None => true,
            });
        Ok(())
    }

    /// Records a `dependency` conflict for each change that needs a
    /// directory in `depends_on` whose create or restore is skipped, and
    /// returns how many it recorded. `dependency` is the fork's version of the
    /// first such directory.
    async fn skip_changes_in_skipped_directories(
        &mut self,
        depends_on: &HashMap<InodeId, Vec<InodeId>>,
    ) -> Result<usize> {
        let mut recorded = 0;
        for index in 0..self.plans.len() {
            let inode_id = self.plans[index].inode_id;
            if self.skipped.contains_key(&inode_id) {
                continue;
            }
            let Some(directory) = depends_on.get(&inode_id).and_then(|directories| {
                directories
                    .iter()
                    .find(|directory| self.skipped.contains_key(*directory))
                    .copied()
            }) else {
                continue;
            };
            let dependency = self
                .source
                .state(directory)
                .await?
                .and_then(|state| state.conflict_version());
            let skip = self.plans[index].skip();
            self.target_conflict(inode_id, skip, MergeConflictKind::Dependency, dependency)
                .await?;
            recorded += 1;
        }
        Ok(recorded)
    }

    /// Records a `dependency` conflict for each delete of a directory in
    /// `deleted_directories` that, in the new fork, contains a skipped inode
    /// that's visible in the fork, and returns how many it recorded.
    /// `dependency` is the skipped inode's version in the fork.
    ///
    /// The fork deleted the directory, so a skipped inode that's visible in
    /// the fork moved out of it there, and the directory's recursive delete
    /// would delete the inode in the new fork. `examined` lists the skipped
    /// inodes whose ancestors an earlier pass read.
    async fn skip_deletes_of_skipped_moves(
        &mut self,
        deleted_directories: &HashSet<InodeId>,
        examined: &mut HashSet<InodeId>,
    ) -> Result<usize> {
        let mut recorded = 0;
        let skipped: BTreeSet<_> = self
            .skipped
            .keys()
            .filter(|inode_id| !examined.contains(*inode_id))
            .copied()
            .collect();
        let mut steps = LoadedSteps::new(skipped.into_iter().collect());
        while let Some(step) = steps.next(&[self.source.view()]).await {
            for &inode_id in step {
                examined.insert(inode_id);
                let Some(dependency) = self
                    .source
                    .state(inode_id)
                    .await?
                    .and_then(|state| state.conflict_version())
                else {
                    continue;
                };
                let mut walk = AncestorWalk::new(inode_id);
                while let Some(ancestor) = walk.next(self.target.session()).await? {
                    if deleted_directories.contains(&ancestor)
                        && !self.skipped.contains_key(&ancestor)
                    {
                        self.target_conflict(
                            ancestor,
                            Skip::Whole,
                            MergeConflictKind::Dependency,
                            Some(dependency.clone()),
                        )
                        .await?;
                        recorded += 1;
                    }
                }
            }
        }
        Ok(recorded)
    }
}
