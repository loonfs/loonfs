//! Rebasing a fork: the new fork that a rebase creates, and the replay
//! commits that replay the fork's unmerged commits into the new fork
//! ([design note](https://github.com/loonfs/loonfs/blob/main/docs/design/merge.md#rebasing)).

use super::merges::PlannedMerge;
use crate::publisher::MergeReservation;
use crate::trace::{self, operation_span};
use crate::{
    CommitId, Consistency, Error, LoonFs, MergeForkOptions, Namespace, NamespaceId,
    NamespaceMetadata, ReplayForkResponse, Result, Writable,
};
use loonfs_core::{MergeRequest, MergeRoute};

impl LoonFs<Writable> {
    /// Creates `new_namespace_id` as a rebase's new fork of
    /// `namespace_id`'s head for the fork `source_namespace_id`
    /// ([API section 6.16](https://github.com/loonfs/loonfs/blob/main/docs/specs/api.md#616-post-rebases)).
    ///
    /// Before it creates anything, the call checks that
    /// `source_namespace_id` is a fork of `namespace_id`, that the fork
    /// point is at or above `namespace_id`'s retention floor, and that the
    /// start of the fork's unmerged range is at or above the fork's own
    /// retention floor. Creating the new fork needs the right to fork
    /// `namespace_id`, as [`Self::fork_namespace`] does, and a
    /// `new_namespace_id` that already exists returns `namespace_exists`.
    pub async fn fork_namespace_for_rebase(
        &self,
        namespace_id: &NamespaceId,
        source_namespace_id: &NamespaceId,
        new_namespace_id: &NamespaceId,
    ) -> Result<NamespaceMetadata> {
        trace::in_operation(
            operation_span!(self.core, "fork_namespace_for_rebase", namespace_id),
            async {
                let actor = self.core.mutation_actor()?;
                let administrator = self.namespace(namespace_id).administrator().await?;
                let administrator = &administrator;
                let target = self
                    .find_fork_target(namespace_id, new_namespace_id)
                    .await?;
                let fork_point_seq = self
                    .core
                    .read(namespace_id, Consistency::Strong, |main| async move {
                        let fork = self
                            .core
                            .pinned_read(source_namespace_id, Consistency::Strong)
                            .await?;
                        Ok(main
                            .engine
                            .fork_point_for_rebase(&main.context, &fork.engine, &fork.context)
                            .await?)
                    })
                    .await?;
                let result = match self.fork_source_head(namespace_id, target).await {
                    Ok(head) => self
                        .engine(namespace_id)
                        .fork_namespace_for_rebase(
                            administrator,
                            head,
                            actor,
                            source_namespace_id,
                            fork_point_seq,
                        )
                        .await
                        .map_err(Error::from),
                    Err(error) => Err(error),
                };
                // The source's views stay, as after a fork (see
                // `LoonFs::fork_namespace_with_options`).
                self.core.finish_namespace_mutation(namespace_id, result)
            },
        )
        .await
    }
}

impl Namespace<Writable> {
    /// Replays the fork `source_namespace_id`'s unmerged commits into this
    /// namespace, a rebase's new fork, through the fork's head.
    ///
    /// See [`Self::replay_fork_with_options`].
    pub async fn replay_fork(
        &self,
        source_namespace_id: &NamespaceId,
    ) -> Result<ReplayForkResponse> {
        self.replay_fork_with_options(source_namespace_id, &MergeForkOptions::default())
            .await
    }

    /// Replays the fork `source_namespace_id`'s unmerged commits into this
    /// namespace, a rebase's new fork, through `options.through_seq` or the
    /// fork's head, as one replay commit
    /// ([API section 6.17](https://github.com/loonfs/loonfs/blob/main/docs/specs/api.md#617-post-replays)).
    ///
    /// The replay commit is a merge of the fork into this namespace. It
    /// applies the fork's net change since its previous replay commit, or
    /// since the `resume_after_seq` that this namespace's fork basis
    /// records, leaves out each change that conflicts with this namespace
    /// under the conflict rule, and returns them as the conflict report with
    /// this namespace's metadata. The replay commit's merge record stores the
    /// report, and the call returns the report from the merge record of the
    /// commit that it returns. While the commit's receipt is retained, a
    /// matching retry returns the original replay commit and its stored
    /// report, from the receipt or while that commit is in flight, and not
    /// its own plan's report, with this namespace's metadata read again. The
    /// report
    /// counts toward the replay commit's size, so a report that doesn't fit
    /// returns `merge_too_large` with a split hint. When
    /// the commit fails because this namespace changed after the plan, the
    /// replay plans again, up to three times, as a merge does, and a later
    /// plan reports a changed row that isn't the fork's own. The subject of
    /// this handle has to be able to read each inode whose change the replay
    /// commit applies in the fork, and needs the rights in this namespace
    /// that each planned operation needs.
    pub async fn replay_fork_with_options(
        &self,
        source_namespace_id: &NamespaceId,
        options: &MergeForkOptions,
    ) -> Result<ReplayForkResponse> {
        trace::in_operation(
            operation_span!(self.core, "replay_fork", self.namespace_id),
            async {
                let mut request = MergeRequest {
                    source_namespace_id: source_namespace_id.clone(),
                    through_seq: options.through_seq,
                    after_seq: None,
                    commit_id: options.commit_id.clone().unwrap_or_else(CommitId::generate),
                    actor_id: self.core.mutation_actor()?.clone(),
                    message: options.message.clone(),
                };
                let planned = self.plan_replay(&request, None).await?;
                let (commit, conflicts) = self
                    .commit_merge(&mut request, planned, |request, reservation| {
                        Box::pin(async move { self.plan_replay(&request, Some(reservation)).await })
                    })
                    .await?
                    .into_parts();
                Ok(ReplayForkResponse {
                    namespace: self.strong().metadata().await?,
                    commit,
                    conflicts,
                })
            },
        )
        .await
    }

    /// Returns the replay commit that this namespace committed under the
    /// request's commit ID, or the replay commit, planned as
    /// [`Self::plan_merge`] plans a merge.
    ///
    /// The plan checks that this namespace is a rebase's new fork for the
    /// fork and checks both floors, takes a snapshot of the fork as a merge
    /// does (see [`Self::snapshot_fork`]), and plans against this namespace's
    /// head, reading the source as it was at this namespace's fork point
    /// through this namespace's fork point snapshot.
    pub(crate) async fn plan_replay(
        &self,
        request: &MergeRequest,
        reservation: Option<MergeReservation>,
    ) -> Result<PlannedMerge> {
        let source_namespace_id = &request.source_namespace_id;
        // Boxed so the replay's future stays within the compiler's layout depth.
        self.plan_commit(
            request,
            MergeRoute::Replay,
            reservation,
            |new_fork, allowance| {
                Box::pin(async move {
                    let new_fork = &new_fork;
                    // The plan runs inside the new fork's read loop, which runs the
                    // plan again after a replaced manifest of either namespace, so
                    // the source namespace is read here without a loop of its own.
                    let fork = self
                        .core
                        .pinned_read(source_namespace_id, Consistency::Strong)
                        .await?;
                    let basis = new_fork
                        .engine
                        .check_replay(&new_fork.context, &fork.engine, &fork.context, request)
                        .await?;
                    let prepared_at_ms = self.core.now_ms();
                    let fork = self
                        .snapshot_fork(source_namespace_id, prepared_at_ms)
                        .await?;
                    let snapshot = self
                        .core
                        .pinned_read_at_snapshot(&self.namespace_id, &basis.fork_point_snapshot_id)
                        .await?;
                    let plan = new_fork
                        .engine
                        .plan_replay(
                            &new_fork.context,
                            &fork.engine,
                            &fork.context,
                            &snapshot.context,
                            request,
                            prepared_at_ms,
                            allowance,
                        )
                        .await?;
                    let record = plan.record().clone();
                    Ok::<_, Error>((plan.into_candidate(), record))
                })
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests;
