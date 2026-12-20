//! Classifies a fork's net change over a range against the head of the
//! namespace being merged into, under the conflict rule
//! ([format section 6.2](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#62-validation)),
//! and plans what the merge's commit does to each inode.

use super::memory::PlanningMemory;
#[cfg(doc)]
use super::net_change::range_commits;
use super::net_change::{fork_layout_extents, inode_change, Changed, InodeChange};
use super::operations::{
    access_update, attributes_update, create_plan, delete_change, move_change, restore_change,
    revision_update, BindingChange, InodePlan, Skip,
};
use super::replay::Replay;
use super::state::{InodeState, LoadedSteps, StateReader};
use crate::authorize::{require, Absence, Authorizer};
use crate::commit::wal_size::{conflict_bytes, layout_bytes, merge_operation_bytes};
use crate::error::{CoreError, Result};
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::metadata::ancestry_allows_read;
use crate::path::mutation_path::name_keys;
use crate::path::read::LoadedMetadataView;
use futures::{stream, StreamExt, TryStreamExt};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::wal::MergeRecord;
use loonfs_types::options::ListDiffOptions;
use loonfs_types::{
    AbsolutePath, AccessRight, CommitSeq, ContentRef, InodeId, InodeKind, MergeConflict,
    MergeConflictKind, MergeConflictVersion, MergeDependencyConflict, MergeTargetConflict, NameKey,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// How many content references a merge's classification collects before it
/// looks up their layouts, at most [`STORE_READS_IN_FLIGHT`] at once, and
/// adds them to the running size bound.
///
/// A round of lookups ends with its slowest lookup. Each lookup that misses
/// the block cache sends a GET or two, a filter or index block and then a
/// data block, and a lookup that hits sends none, so a round of a few
/// lookups waits for about one lookup's GETs while it keeps few GETs in
/// flight. A larger round keeps reads in flight for longer. The cost is that
/// the running bound leaves out the layouts of at most 1,023 operations
/// between its checks: 809 planned bytes for each layout of one extent
/// (827,607 bytes in all) and 557 more for each further extent. Every layout
/// is counted when an inode's error ends the classification or when the
/// classification ends, before the plans are ordered or any content is
/// written, and the plans' memory is still checked after every inode,
/// because the plans don't hold layouts.
const MERGE_LAYOUT_LOOKUPS: usize = 1024;

/// A directory that the fork deleted or moved, whose subtree in the
/// merged-into namespace a merge checks for changes that aren't the fork's
/// own, with the versions that a `subtree` conflict reports.
pub(super) struct SubtreeCheck {
    pub(super) directory: InodeId,
    /// The directory's path at the merged-into namespace's head.
    pub(super) path: AbsolutePath,
    source: InodeState,
    target: Option<MergeConflictVersion>,
    /// What a `subtree` conflict skips: the whole delete, or the move.
    skip: Skip,
}

/// The reads and the results of one merge's classification.
pub(super) struct Classifier<'v, S: ObjectStore + ?Sized> {
    /// The merged-into namespace's view, whose diff the subtree check reads.
    pub(super) main: &'v LoadedMetadataView<'v, S>,
    /// The merged-into namespace's state at its head.
    pub(super) target: StateReader<'v, 'v, S>,
    /// The merged-into namespace's state at the fork point, which a
    /// conflict reports as its base.
    pub(super) base: StateReader<'v, 'v, S>,
    /// The fork's state at the end of the range.
    pub(super) source: StateReader<'v, 'v, S>,
    /// The fork's state at the start of the range.
    pub(super) before: StateReader<'v, 'v, S>,
    /// The subject's authority on the fork, which has to read each inode
    /// whose change the merge applies.
    pub(super) fork_authorizer: Authorizer<'v>,
    /// The fork's state at the head that the plan read. When the range ends
    /// below that head, the subject also needs `read` in this state, and
    /// `history` on a file that a change creates or whose content it changes
    /// when the file's revision at the range's end isn't its current revision
    /// at the head. When the plan reads the fork through the snapshot that it
    /// took of the fork's folded head, that head is the snapshot's. A range
    /// that ends at the head reads nothing through it.
    pub(super) fork_head: StateReader<'v, 'v, S>,
    pub(super) record: &'v MergeRecord,
    pub(super) fork_point_seq: CommitSeq,
    /// The memory that the plan uses, which the running size bound checks
    /// against the merge allowance with the planned bytes.
    pub(super) memory: Arc<PlanningMemory>,
    /// The sequences above the fork point whose commits the check of a row's
    /// provenance read, and whether each commit is a merge from this fork.
    /// It grows with the rows that the merge replaces.
    pub(super) own_seqs: HashMap<CommitSeq, bool>,
    /// At most one plan for each inode, in inode ID order, because
    /// [`Self::classify`] adds them in that order. Later passes change or
    /// drop plans but never reorder them, so a plan is found by a binary
    /// search on its inode ID.
    pub(super) plans: Vec<InodePlan>,
    /// An upper bound on the commit's planned WAL record so far.
    pub(super) planned_bytes: usize,
    /// The part of `planned_bytes` that the layouts of the plans' operations
    /// add, from the upper bounds on their extent counts that
    /// [`fork_layout_extents`] returns.
    pub(super) layout_bytes: usize,
    /// The content references of the plans' operations whose layouts
    /// `layout_bytes` doesn't count yet, fewer than
    /// [`MERGE_LAYOUT_LOOKUPS`] between inodes (see [`Self::add_plan`]).
    pub(super) unsized_layouts: Vec<ContentRef>,
    /// The directories that the fork deleted or moved with no other
    /// conflict, which [`Self::check_subtrees`] checks after the inodes are
    /// classified.
    pub(super) subtree_checks: Vec<SubtreeCheck>,
    /// The inodes whose change conflicts, each counted once. A merge counts
    /// an inode whose only conflict is an update, which `skipped` doesn't
    /// list.
    pub(super) conflicted: HashSet<InodeId>,
    /// What a replay commit leaves out of each inode whose move or whole
    /// change a conflict skips (see [`InodePlan::skip`]). A conflicting
    /// update of a visible inode is left out of the plan where it's found.
    pub(super) skipped: HashMap<InodeId, Skip>,
    /// The conflicting inode with the smallest ID.
    pub(super) first_conflict: Option<MergeConflict>,
    /// What a rebase's replay commit reads and reports beyond a merge, or
    /// `None` for a merge, which reports its first conflict only.
    pub(super) replay: Option<Replay<'v, S>>,
}

impl<S: ObjectStore + ?Sized> Classifier<'_, S> {
    /// Classifies each inode in `touched`, the inodes that the fork's commits
    /// in the range touched (see [`range_commits`]), in inode ID order, and
    /// checks the merge allowance against the plan's memory after each inode.
    ///
    /// The running size bound counts the layouts of the plans so far before
    /// an inode's error ends the classification, so the merge returns
    /// `merge_too_large` in place of that error when the plans before the
    /// inode passed a bound, as it would if the bound counted each layout
    /// with its operation.
    ///
    /// Before it classifies the next inodes, it loads the blocks of their
    /// rows, and of their ancestors' rows, in the four readers that read
    /// their states (see [`LoadedSteps`]). The load leaves out `fork_head`,
    /// which reads the same snapshot's segments as `source`.
    pub(super) async fn classify(&mut self, touched: BTreeSet<InodeId>) -> Result<()> {
        let mut steps = LoadedSteps::new(touched.into_iter().collect());
        while let Some(step) = steps
            .next(&[
                self.source.view(),
                self.before.view(),
                self.target.view(),
                self.base.view(),
            ])
            .await
        {
            for &inode_id in step {
                let classified = match self.classify_inode(inode_id).await {
                    Ok(()) => self.memory.check(),
                    Err(error) => Err(error),
                };
                if let Err(error) = classified {
                    return Err(self.too_large_before(error).await);
                }
            }
        }
        self.add_layouts().await?;
        self.memory.check_planned(self.planned_bytes)?;
        self.check_subtrees().await
    }

    /// Returns `merge_too_large` if the plans so far pass a bound once their
    /// waiting layouts are counted, and otherwise `error`, which ended the
    /// classification of an inode.
    async fn too_large_before(&mut self, error: CoreError) -> CoreError {
        if matches!(error, CoreError::MergeTooLarge { .. }) || self.unsized_layouts.is_empty() {
            return error;
        }
        match self.add_layouts().await {
            Ok(()) => match self.memory.check_planned(self.planned_bytes) {
                Err(too_large @ CoreError::MergeTooLarge { .. }) => too_large,
                _ => error,
            },
            Err(_) => error,
        }
    }

    async fn classify_inode(&mut self, inode_id: InodeId) -> Result<()> {
        let Some(InodeChange {
            source, changed, ..
        }) = inode_change(
            &mut self.source,
            &mut self.before,
            &self.record.source_namespace_id,
            inode_id,
        )
        .await?
        else {
            return Ok(());
        };
        let below_head = self.fork_head.view().visible_seq() > self.source.view().visible_seq();
        if source.is_visible() {
            // The subject needs `read` at the end of the range and at the
            // fork's head, so neither a grant revoked after the end nor one
            // added after it lets the subject merge the change.
            require(
                &self.fork_authorizer,
                self.source.session(),
                inode_id,
                AccessRight::Read.into(),
                Absence::Inode,
            )
            .await?;
            if below_head {
                require(
                    &self.fork_authorizer,
                    self.fork_head.session(),
                    inode_id,
                    AccessRight::Read.into(),
                    Absence::Inode,
                )
                .await?;
            }
        }
        let target = self.target.state(inode_id).await?;
        if source.is_visible() && below_head {
            self.require_history(inode_id, &source, target.as_ref(), &changed)
                .await?;
        }
        match target {
            None => self.plan_create(inode_id, &source).await,
            Some(target) => self.plan_change(inode_id, &source, &target, &changed).await,
        }
    }

    /// Requires `history` at the fork's head on a file that the change
    /// creates or whose content it changes, when the file's revision at the
    /// range's end isn't its current revision at the head. That happens when
    /// a later commit of the fork replaced the revision, or deleted the file
    /// or a directory above it, and a direct read of that revision needs
    /// `history` too. The check runs whether or not the change then
    /// conflicts, as the `read` checks do, because a conflict report includes
    /// the fork's revision.
    async fn require_history(
        &mut self,
        inode_id: InodeId,
        source: &InodeState,
        target: Option<&InodeState>,
        changed: &Changed,
    ) -> Result<()> {
        let Authorizer::Subject { .. } = self.fork_authorizer else {
            return Ok(());
        };
        let Some(revision) = source.revision.as_ref().filter(|_| {
            target.is_none_or(|target| changed.content && !source.same_content(target))
        }) else {
            return Ok(());
        };
        let current = self.fork_head.view().latest_revision_head(inode_id).await?;
        if current.is_some_and(|current| current.revision_no == revision.revision_no) {
            return Ok(());
        }
        require(
            &self.fork_authorizer,
            self.fork_head.session(),
            inode_id,
            AccessRight::History.into(),
            Absence::Inode,
        )
        .await
    }

    /// Plans the create of an inode that the merged-into namespace doesn't
    /// have, with its attributes and access.
    async fn plan_create(&mut self, inode_id: InodeId, source: &InodeState) -> Result<()> {
        match create_plan(inode_id, source)? {
            Some(plan) => self.add_plan(plan).await,
            None => Ok(()),
        }
    }

    /// Plans the change of an inode that the merged-into namespace has, and
    /// records a conflict for each part of the change whose replaced row
    /// isn't the fork's own (see [`Self::is_own`]). The move or delete and
    /// each update conflict separately.
    ///
    /// The plan applies the inode's state at the range's end in the fork.
    /// Whether the inode and its destination are reachable after the merge
    /// is checked once all the plans are known (see
    /// [`Self::check_targets`]).
    async fn plan_change(
        &mut self,
        inode_id: InodeId,
        source: &InodeState,
        target: &InodeState,
        changed: &Changed,
    ) -> Result<()> {
        let main = self.main;
        let namespace_id = &main.head().namespace_id;
        let mut plan = InodePlan {
            inode_id,
            kind: source.kind,
            binding: None,
            updates: Vec::new(),
            hidden: !target.is_visible(),
        };
        let mut conflict = None;
        if !source.is_visible() {
            // The fork shows nothing of the inode at the range's end, so the
            // merge deletes it where the merged-into namespace has it bound.
            // The target check drops the delete when a deletion that the
            // merge doesn't undo hides the inode there (see
            // [`Self::check_targets`]), and the commit's order leaves out a
            // delete that a directory's recursive delete covers there.
            plan.binding = target
                .edge()
                .map(|from| delete_change(namespace_id, target, from));
            // A delete of an inode that a deletion hides in the merged-into
            // namespace runs only when the merge restores a directory above
            // the inode, so the target check checks the rows that the delete
            // replaces once it knows that the delete runs, and drops the
            // delete otherwise (see [`Self::check_targets`]).
            if let (Some(binding), true) = (&plan.binding, target.is_visible()) {
                conflict = self
                    .binding_conflict(inode_id, source, target, binding)
                    .await?;
            }
        } else if source.edge().is_some() && target.edge().is_none() {
            // The merged-into namespace deleted the inode itself. A deletion
            // that an earlier merge of this fork made, and that the fork has
            // since undone, is undone by this merge too, while the deletion
            // is in the trash here. Any other deletion conflicts.
            let Some(deletion_seq) = self.restored_deletion(inode_id).await? else {
                self.skip(inode_id, Skip::Whole);
                self.conflict(inode_id, MergeConflictKind::Visibility, source, None)
                    .await?;
                return Ok(());
            };
            plan.binding = restore_change(deletion_seq, source)?;
        } else if changed.binding {
            plan.binding = move_change(namespace_id, source, target)?;
            if let Some(binding) = &plan.binding {
                conflict = self
                    .binding_conflict(inode_id, source, target, binding)
                    .await?;
            }
        }
        if let Some(kind) = conflict {
            self.skip(inode_id, plan.skip());
            self.conflict(inode_id, kind, source, target.conflict_version())
                .await?;
        }
        if source.is_visible() {
            self.plan_updates(&mut plan, source, target, changed)
                .await?;
        }
        self.add_plan(plan).await
    }

    /// Returns the sequence of the deletion of `inode_id` itself in the
    /// merged-into namespace, when the merge can undo it: the deletion is
    /// the fork's own (see [`Self::is_own`]), which an earlier merge of the
    /// fork made, and it's still in the trash there.
    async fn restored_deletion(&mut self, inode_id: InodeId) -> Result<Option<CommitSeq>> {
        let Some(deletion) = self.target.view().tombstone_in_trash(inode_id).await? else {
            return Ok(None);
        };
        Ok(self
            .is_own(deletion.committed_seq)
            .await?
            .then_some(deletion.committed_seq))
    }

    /// Returns the kind of conflict of `binding`, the move or the delete of
    /// an inode whose own row is bound in the merged-into namespace, when the
    /// row or the revision that it replaces isn't the fork's own (see
    /// [`Self::replaced_rows_conflict`]), and adds a directory with no such
    /// conflict to the subtree checks.
    async fn binding_conflict(
        &mut self,
        inode_id: InodeId,
        source: &InodeState,
        target: &InodeState,
        binding: &BindingChange,
    ) -> Result<Option<MergeConflictKind>> {
        let deletes = matches!(binding, BindingChange::Delete { .. });
        let conflict = self.replaced_rows_conflict(target, deletes).await?;
        // The subtree check reads the directory's path at the head. A
        // directory that a deletion hides there has none, and nothing below
        // it can change while it's hidden, so it needs no check.
        if let (None, InodeKind::Directory, Some(path)) = (conflict, target.kind, &target.path) {
            self.subtree_checks.push(SubtreeCheck {
                directory: inode_id,
                path: path.clone(),
                source: source.clone(),
                target: target.conflict_version(),
                skip: if deletes { Skip::Whole } else { Skip::Binding },
            });
        }
        Ok(conflict)
    }

    /// Returns the kind of conflict of the move or the delete of an inode
    /// whose state in the merged-into namespace is `target`, when the binding
    /// row that the change replaces isn't the fork's own (see
    /// [`Self::is_own`]), or, for a delete, when the revision that it
    /// replaces isn't.
    pub(super) async fn replaced_rows_conflict(
        &mut self,
        target: &InodeState,
        deletes: bool,
    ) -> Result<Option<MergeConflictKind>> {
        let target_edge = target
            .edge()
            .expect("a move or a delete replaces a bound row");
        if !self.is_own(target_edge.binding.committed_seq).await? {
            return Ok(Some(MergeConflictKind::Binding));
        }
        if let (true, Some(revision)) = (deletes, &target.revision) {
            if !self.is_own(revision.committed_seq).await? {
                return Ok(Some(MergeConflictKind::Content));
            }
        }
        Ok(None)
    }

    /// Plans the revision, attribute, and access updates of a visible inode
    /// whose components the fork changed. An update whose replaced row isn't
    /// the fork's own is left out of the plan, with a conflict of its kind,
    /// and so is the whole change of an inode that isn't visible at the
    /// merged-into namespace's head.
    async fn plan_updates(
        &mut self,
        plan: &mut InodePlan,
        source: &InodeState,
        target: &InodeState,
        changed: &Changed,
    ) -> Result<()> {
        let inode_id = plan.inode_id;
        let mut updates = Vec::new();
        if changed.content && !source.same_content(target) {
            if let (Some(row), Some(target_row)) = (&source.revision, &target.revision) {
                updates.push((
                    MergeConflictKind::Content,
                    Some(target_row.committed_seq),
                    revision_update(inode_id, row, target_row),
                ));
            }
        }
        if changed.attributes && !source.same_attributes(target) {
            updates.push((
                MergeConflictKind::Attributes,
                target.attributes.as_ref().map(|row| row.committed_seq),
                attributes_update(inode_id, source, Some(target)),
            ));
        }
        if changed.access && !source.same_access(target) {
            updates.push((
                MergeConflictKind::Access,
                target.access.as_ref().map(|row| row.committed_seq),
                access_update(inode_id, source, Some(target)),
            ));
        }
        for (kind, replaced_seq, update) in updates {
            match replaced_seq {
                Some(seq) if !self.is_own(seq).await? => {
                    if plan.skip() == Skip::Whole {
                        self.skip(inode_id, Skip::Whole);
                    }
                    self.conflict(inode_id, kind, source, target.conflict_version())
                        .await?;
                }
                _ => plan.updates.push(update),
            }
        }
        Ok(())
    }

    /// Adds an inode's plan, and adds its operations and the layouts that
    /// they record to the commit's running size bound.
    ///
    /// The running bound stops the merge with `merge_too_large` as soon as
    /// the plans so far exceed one WAL object or the merge allowance (see
    /// [`MergeAllowance::check`](super::MergeAllowance::check)), so the
    /// plans keep at most about that much memory, and a merge that admission
    /// would refuse isn't planned in full. It adds operations up as the merge
    /// commit's own bound does. The commit's bound also includes the
    /// temporary moves that ordering the operations can add, and the planner
    /// checks the ordered commit against the same bounds.
    ///
    /// The bound counts an operation's layout once [`MERGE_LAYOUT_LOOKUPS`]
    /// references wait for one, when an inode's error ends the
    /// classification, or when the classification ends, which is before
    /// anything orders the plans or writes content. So the merge stops at a
    /// later inode than the one whose plan passed a bound, and with the same
    /// error.
    async fn add_plan(&mut self, plan: InodePlan) -> Result<()> {
        let operations = plan.operations();
        if operations.is_empty() {
            return Ok(());
        }
        for operation in &operations {
            self.planned_bytes = self
                .planned_bytes
                .saturating_add(merge_operation_bytes(operation, None));
            self.unsized_layouts
                .extend(operation.content_ref().cloned());
        }
        if self.unsized_layouts.len() >= MERGE_LAYOUT_LOOKUPS {
            self.add_layouts().await?;
        }
        self.memory.check_planned(self.planned_bytes)?;
        self.plans.push(plan);
        Ok(())
    }

    /// Adds the layouts of `unsized_layouts` to the running size bound, from
    /// the number of extents in the layout that the commit's proof of each
    /// reference records (see [`fork_layout_extents`]), looked up
    /// [`STORE_READS_IN_FLIGHT`] at a time.
    async fn add_layouts(&mut self) -> Result<()> {
        let view = self.source.view();
        let pool_id = &self.main.head().pool_id;
        let bytes = stream::iter(std::mem::take(&mut self.unsized_layouts))
            .map(
                |content_ref| async move { fork_layout_extents(view, pool_id, &content_ref).await },
            )
            .buffer_unordered(STORE_READS_IN_FLIGHT)
            .try_fold(0_usize, |bytes, extents| async move {
                Ok(bytes.saturating_add(layout_bytes(extents)))
            })
            .await?;
        self.layout_bytes = self.layout_bytes.saturating_add(bytes);
        self.planned_bytes = self.planned_bytes.saturating_add(bytes);
        Ok(())
    }

    /// Returns whether the row committed at `seq` is the fork's own. A row is
    /// the fork's own when it was committed at or below the fork point, or by
    /// a merge from this fork. A replay commit reads the commit at or below
    /// the new fork's fork point through the snapshot.
    pub(super) async fn is_own(&mut self, seq: CommitSeq) -> Result<bool> {
        if seq <= self.fork_point_seq {
            return Ok(true);
        }
        if let Some(own) = self.own_seqs.get(&seq) {
            return Ok(*own);
        }
        let history = match &self.replay {
            Some(replay) if seq <= replay.snapshot.head().seq => replay.snapshot.metadata_view(),
            _ => self.target.view(),
        };
        let commit = history.commit_at_seq(seq).await?.ok_or_else(|| {
            CoreError::NamespaceCorrupt(format!(
                "a row was committed at sequence `{seq}`, where the namespace keeps no commit"
            ))
        })?;
        let own = commit
            .merge
            .as_ref()
            .is_some_and(|merge| merge.source_namespace_id == self.record.source_namespace_id);
        self.own_seqs.insert(seq, own);
        Ok(own)
    }

    /// Records a `subtree` conflict for each directory that the fork deleted
    /// or moved when something below the directory changed in the
    /// merged-into namespace after the fork point through a row that isn't
    /// the fork's own (see [`Self::is_own`]).
    ///
    /// One diff over the root for each part of the history after the fork
    /// point that [`Self::history_parts`] lists finds the changes. An entry
    /// counts for each checked directory that its path at either end of the
    /// part is at or below, other than its own, and an entry below none of
    /// them is skipped. Each diff's pages advance through the commits of its
    /// part, so each loop ends at the end of the part.
    async fn check_subtrees(&mut self) -> Result<()> {
        if self.subtree_checks.is_empty() {
            return Ok(());
        }
        let checks = std::mem::take(&mut self.subtree_checks);
        let mut changed = vec![false; checks.len()];
        for part in self.history_parts(&checks).await? {
            let by_path: HashMap<Vec<NameKey>, usize> = part
                .paths
                .iter()
                .map(|(index, path)| (name_keys(path), *index))
                .collect();
            let mut options = ListDiffOptions {
                path: AbsolutePath::root(),
                to_seq: Some(part.to_seq),
                ..ListDiffOptions::default()
            };
            loop {
                let page = crate::diff::diff_page(part.view, part.from_seq, &options).await?;
                for entry in &page.response.entries {
                    let Some(inode_id) = entry.inode_id() else {
                        continue;
                    };
                    let below: BTreeSet<usize> = [entry.path(), entry.previous_path()]
                        .into_iter()
                        .flatten()
                        .flat_map(|path| {
                            let keys = name_keys(path);
                            (0..=keys.len())
                                .filter_map(|length| by_path.get(&keys[..length]).copied())
                                .collect::<Vec<_>>()
                        })
                        .filter(|index| !changed[*index] && checks[*index].directory != inode_id)
                        .collect();
                    if !below.is_empty() && self.has_foreign_row(inode_id).await? {
                        for index in below {
                            changed[index] = true;
                        }
                    }
                }
                match page.response.next_after_seq {
                    Some(after_seq) => options.after_seq = Some(after_seq),
                    None => break,
                }
            }
        }
        for (check, changed) in checks.into_iter().zip(changed) {
            if changed {
                self.skip(check.directory, check.skip);
                self.conflict(
                    check.directory,
                    MergeConflictKind::Subtree,
                    &check.source,
                    check.target,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Returns whether one of the inode's newest rows in the merged-into
    /// namespace isn't the fork's own (see [`Self::is_own`]): its binding, its
    /// deletion, or its revision,
    /// attribute, or access row.
    ///
    /// Returns false for an inode at or below an expired deletion, because
    /// base compactions remove that inode's rows at different times, so
    /// reading the rows would return a different answer depending on which
    /// rows had been compacted.
    async fn has_foreign_row(&mut self, inode_id: InodeId) -> Result<bool> {
        if !ancestry_allows_read(self.target.session(), inode_id).await? {
            return Ok(false);
        }
        let Some(state) = self.target.state(inode_id).await? else {
            return Ok(false);
        };
        let deletion = self
            .target
            .view()
            .newest_subtree_tombstone(inode_id)
            .await?;
        let seqs = [
            state.edge().map(|edge| edge.binding.committed_seq),
            deletion.map(|row| row.committed_seq),
            state.revision.as_ref().map(|row| row.committed_seq),
            state.attributes.as_ref().map(|row| row.committed_seq),
            state.access.as_ref().map(|row| row.committed_seq),
        ];
        for seq in seqs.into_iter().flatten() {
            if !self.is_own(seq).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Records that a replay commit leaves `skip` out of `inode_id`'s plan,
    /// and returns false when that's already left out.
    pub(super) fn skip(&mut self, inode_id: InodeId, skip: Skip) -> bool {
        match self.skipped.get(&inode_id) {
            Some(skipped) if *skipped >= skip => false,
            _ => {
                self.skipped.insert(inode_id, skip);
                true
            }
        }
    }

    /// Counts a conflicting inode once, keeps its first conflict as the
    /// merge's first when the inode has the smallest ID so far, and adds
    /// every conflict to a replay commit's report, with its bytes checked
    /// against the allowance as a plan's are, because the replay commit's
    /// merge record stores the report. `version` is the merged-into
    /// namespace's version that the conflict reports, or the fork's version
    /// of the skipped inode that a `dependency` conflict reports.
    pub(super) async fn conflict(
        &mut self,
        inode_id: InodeId,
        kind: MergeConflictKind,
        source: &InodeState,
        version: Option<MergeConflictVersion>,
    ) -> Result<()> {
        let first = self.conflicted.insert(inode_id)
            && self
                .first_conflict
                .as_ref()
                .is_none_or(|first| inode_id < first.inode_id());
        if !first && self.replay.is_none() {
            return Ok(());
        }
        let base = self
            .base
            .state(inode_id)
            .await?
            .and_then(|state| state.conflict_version());
        let on_target = MergeTargetConflict {
            inode_id,
            base,
            source: source.conflict_version(),
            target: version,
        };
        let conflict = match kind {
            MergeConflictKind::Content => MergeConflict::Content(on_target),
            MergeConflictKind::Binding => MergeConflict::Binding(on_target),
            MergeConflictKind::Attributes => MergeConflict::Attributes(on_target),
            MergeConflictKind::Access => MergeConflict::Access(on_target),
            MergeConflictKind::Visibility => MergeConflict::Visibility(on_target),
            MergeConflictKind::Name => MergeConflict::Name(on_target),
            MergeConflictKind::Subtree => MergeConflict::Subtree(on_target),
            MergeConflictKind::Dependency => {
                let MergeTargetConflict {
                    inode_id,
                    base,
                    source,
                    target: dependency,
                } = on_target;
                let dependency = dependency.ok_or_else(|| {
                    CoreError::NamespaceCorrupt(format!(
                        "fork `{}` hides an inode that its change of inode `{inode_id}` needs",
                        self.record.source_namespace_id
                    ))
                })?;
                MergeConflict::Dependency(MergeDependencyConflict {
                    inode_id,
                    base,
                    source,
                    dependency,
                })
            }
        };
        if let Some(replay) = &mut self.replay {
            self.planned_bytes = self
                .planned_bytes
                .saturating_add(conflict_bytes(&conflict, replay.report.is_empty()));
            self.memory.check_planned(self.planned_bytes)?;
            replay.report.push(conflict.clone());
        }
        if first {
            self.first_conflict = Some(conflict);
        }
        Ok(())
    }
}
