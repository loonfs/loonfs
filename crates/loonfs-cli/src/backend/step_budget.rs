//! Progress and budget state for waiting on a grep index.

use crate::error::Result;
use crate::resolve::{Backend, ResolvedTarget};
use loonfs_grep::{
    GramIndexBuildPolicy, GrepBuildOutcome, GrepProgress, GrepPublishOutcome,
    GrepReorganizeOutcome, DEFAULT_GREP_PUBLISH_INTERVAL_MS,
};
use loonfs_types::{CommitSeq, GrepIndexStatus, MonotonicTimer, NamespaceId, StdMonotonicTimer};
use std::future::Future;

impl ResolvedTarget {
    pub(crate) async fn wait_for_grep_index(
        &self,
        namespace_id: &NamespaceId,
        target_seq: CommitSeq,
        budget: StepBudget,
    ) -> Result<GrepWaitProgress> {
        let read_published =
            || async { Ok(self.client.get_grep_index(namespace_id).await?.status) };
        let Backend::Embedded { host, .. } = &self.backend else {
            return wait_for_grep_index(target_seq, budget, read_published, || async {
                rest_between_status_checks().await;
                Ok(GrepWaitOutcome::Continue)
            })
            .await;
        };
        // The steps' changes are kept in memory between publications, so the
        // wait reads the pending status, and each step keeps the run locked
        // across its awaits.
        let writer = host
            .runtime
            .open_namespace(namespace_id)
            .await
            .map_err(crate::error::CliError::from)?;
        let steps = tokio::sync::Mutex::new(
            host.grep_worker
                .steps(&writer, DEFAULT_GREP_PUBLISH_INTERVAL_MS),
        );
        let progress = wait_for_grep_index(
            target_seq,
            budget,
            || async {
                let pending = steps
                    .lock()
                    .await
                    .pending_status()
                    .map(GrepIndexStatus::from);
                match pending {
                    Some(status) => Ok(status),
                    None => read_published().await,
                }
            },
            || async {
                let outcome = steps
                    .lock()
                    .await
                    .step(GramIndexBuildPolicy::default())
                    .await?;
                step_wait_outcome(outcome)
            },
        )
        .await;
        // A one-shot run has no later maintenance interval to publish what's
        // pending. A step
        // changes the pending entry only once it succeeds, so the run
        // publishes the steps before a failed one, and then reports the
        // failure.
        // A refused final publication follows the steps' rule (see
        // `step_wait_outcome`).
        let published = steps.into_inner().publish().await;
        let progress = progress?;
        if let GrepPublishOutcome::Refused(refusal) = published? {
            refusal.ensure_retryable()?;
        }
        Ok(GrepWaitProgress {
            reached: read_published().await?.is_built_through(target_seq),
            ..progress
        })
    }
}

/// Returns whether the wait for the index goes on after an embedded grep
/// step that ended with `progress`.
///
/// A step whose publication was refused goes on when the refusal found the
/// step's inputs gone, and otherwise ends the wait with the refusal, by the
/// rule of the scheduler's index step ([`InstallRefusal::ensure_retryable`]),
/// because every later step would be refused the same way.
///
/// [`InstallRefusal::ensure_retryable`]: loonfs::engine::InstallRefusal::ensure_retryable
fn step_wait_outcome(progress: GrepProgress) -> Result<GrepWaitOutcome> {
    Ok(match progress {
        GrepProgress::Built(GrepBuildOutcome::Refused(refusal))
        | GrepProgress::Reorganized(GrepReorganizeOutcome::Refused(refusal)) => {
            refusal.ensure_retryable()?;
            GrepWaitOutcome::Continue
        }
        GrepProgress::Built(
            GrepBuildOutcome::Indexed { .. } | GrepBuildOutcome::BackfillRestarted { .. },
        )
        | GrepProgress::Reorganized(
            GrepReorganizeOutcome::UnitWritten { .. } | GrepReorganizeOutcome::Abandoned,
        ) => GrepWaitOutcome::Continue,
        GrepProgress::Built(GrepBuildOutcome::UpToDate { .. } | GrepBuildOutcome::NotEnabled)
        | GrepProgress::Reorganized(
            GrepReorganizeOutcome::NotNeeded { .. } | GrepReorganizeOutcome::NotEnabled,
        ) => GrepWaitOutcome::Settled,
    })
}

/// Delay between remote status checks.
const REMOTE_STATUS_POLL_INTERVAL_MS: u64 = 250;

/// Optional step-count and elapsed-time limits for iterative commands.
///
/// A step may be an index update, a remote status check, or a maintenance
/// operation. Commands without either limit continue until the work settles.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct StepBudget {
    pub max_steps: Option<u64>,
    pub deadline_ms: Option<u64>,
}

impl StepBudget {
    pub(super) fn spent(&self, steps: u64, elapsed_ms: u64) -> bool {
        self.max_steps.is_some_and(|max_steps| steps >= max_steps)
            || self
                .deadline_ms
                .is_some_and(|deadline_ms| elapsed_ms >= deadline_ms)
    }
}

/// Result of waiting for a grep index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GrepWaitProgress {
    /// Number of polling intervals or maintenance steps completed.
    pub steps: u64,
    /// True when the index reached the target sequence.
    pub reached: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GrepWaitOutcome {
    Continue,
    Settled,
}

/// Waits until the grep index reaches the target, stops, or exhausts the budget.
pub(super) async fn wait_for_grep_index<Read, ReadTurn, Step, StepTurn>(
    target_seq: CommitSeq,
    budget: StepBudget,
    read: Read,
    step: Step,
) -> Result<GrepWaitProgress>
where
    Read: Fn() -> ReadTurn,
    ReadTurn: Future<Output = Result<GrepIndexStatus>>,
    Step: Fn() -> StepTurn,
    StepTurn: Future<Output = Result<GrepWaitOutcome>>,
{
    let timer = StdMonotonicTimer::default();
    let started_at_ms = timer.monotonic_now_ms();
    let mut steps = 0;
    let mut settled = false;
    loop {
        let lifecycle = read().await?;
        let reached = lifecycle.is_built_through(target_seq);
        let elapsed_ms = timer.monotonic_now_ms().saturating_sub(started_at_ms);
        if reached || settled || lifecycle_stopped(&lifecycle) || budget.spent(steps, elapsed_ms) {
            return Ok(GrepWaitProgress { steps, reached });
        }
        settled = step().await? == GrepWaitOutcome::Settled;
        steps += 1;
    }
}

fn lifecycle_stopped(lifecycle: &GrepIndexStatus) -> bool {
    match lifecycle {
        GrepIndexStatus::Disabled | GrepIndexStatus::Unknown => true,
        GrepIndexStatus::Backfilling { .. } | GrepIndexStatus::Active { .. } => false,
    }
}

/// Waits before the next remote status check.
#[allow(
    clippy::disallowed_methods,
    reason = "the CLI host paces its own polling; protocol time is not affected"
)]
pub(super) async fn rest_between_status_checks() {
    tokio::time::sleep(std::time::Duration::from_millis(
        REMOTE_STATUS_POLL_INTERVAL_MS,
    ))
    .await;
}

#[cfg(test)]
mod tests {
    use super::{
        step_wait_outcome, wait_for_grep_index, GrepWaitOutcome, GrepWaitProgress, StepBudget,
    };
    use crate::args::TransientRetry;
    use crate::resolve::{Backend, ResolvedTarget};
    use loonfs::engine::InstallRefusal;
    use loonfs_client::NamespacePath;
    use loonfs_grep::{GrepBuildOutcome, GrepProgress, GrepReorganizeOutcome};
    use loonfs_objectstore::layout::DurableObjectFamily;
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_objectstore::{ConfiguredObjectStoreKind, SharedObjectStore};
    use loonfs_test_support::stores::{
        BlockingStore, KeyPredicate, MetadataMapStore, OperationSelector,
    };
    use loonfs_types::{CommitSeq, GrepIndexStatus, NamespaceId};
    use std::cell::Cell;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    /// Checks that an embedded step whose publication was refused goes on
    /// when the refusal found its inputs gone, and otherwise ends the wait
    /// with `server_error` and the refusal.
    #[test]
    fn a_refused_step_goes_on_only_when_its_inputs_were_gone() {
        let progress = |refusal: InstallRefusal| {
            [
                GrepProgress::Built(GrepBuildOutcome::Refused(refusal.clone())),
                GrepProgress::Reorganized(GrepReorganizeOutcome::Refused(refusal)),
            ]
        };
        for gone in progress(InstallRefusal::InputsGone) {
            assert_eq!(
                step_wait_outcome(gone).expect("inputs gone go on"),
                GrepWaitOutcome::Continue
            );
        }
        let repeating = [
            InstallRefusal::OutputNoProviderTimestamp {
                object_key: "segment".to_owned(),
            },
            InstallRefusal::InvalidManifest {
                message: "candidate".to_owned(),
            },
        ];
        for refusal in repeating {
            for refused in progress(refusal.clone()) {
                let error = step_wait_outcome(refused).expect_err("a refusal that repeats");
                assert_eq!(error.code, "server_error");
                assert!(
                    error.message.contains(&format!("{refusal:?}")),
                    "the error states the refusal: {}",
                    error.message
                );
            }
        }
    }

    /// Opens an embedded profile over `store` with one namespace that has
    /// one file, and enables its grep index.
    async fn indexed_namespace(store: SharedObjectStore) -> (ResolvedTarget, NamespaceId) {
        let mut target = ResolvedTarget::over_store(
            store,
            None,
            ConfiguredObjectStoreKind::LocalFs,
            loonfs::InlineContentPolicy::default(),
            TransientRetry::NoRetry,
            "grep-wait-test".to_owned(),
        )
        .await
        .expect("embedded target");
        target.act_as(loonfs_test_support::test_actor());
        let path = NamespacePath::parse("demo", "/note").expect("path");
        target
            .client
            .create_namespace(Some(path.namespace()))
            .await
            .expect("create namespace");
        target
            .client
            .put_file(&path, b"needle")
            .await
            .expect("put a file");
        (target, path.namespace().clone())
    }

    async fn enable_index(target: &ResolvedTarget, namespace_id: &NamespaceId) -> CommitSeq {
        let enabled = target
            .client
            .enable_grep_index(namespace_id)
            .await
            .expect("enable the index");
        let GrepIndexStatus::Backfilling { captured_seq, .. } = enabled.status else {
            panic!("an enabled index backfills: {:?}", enabled.status);
        };
        captured_seq
    }

    fn grep_publications(target: &ResolvedTarget) -> loonfs_grep::GrepPublicationStats {
        let Backend::Embedded { host, .. } = &target.backend else {
            panic!("an embedded profile should open an embedded backend");
        };
        host.grep_worker.publication_stats()
    }

    /// Checks that an embedded wait whose final publication is refused for
    /// a reason that repeats (here a segment whose HEAD returns no
    /// modification time) fails after one build with `server_error` and the
    /// refusal, instead of reporting that the budget ran out.
    #[tokio::test]
    async fn an_embedded_wait_whose_publication_is_refused_for_an_undated_segment_fails() {
        let directory = tempfile::tempdir().expect("store directory");
        let undated = Arc::new(AtomicBool::new(false));
        let store = Arc::new(MetadataMapStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::family(DurableObjectFamily::ExtensionSegment),
            {
                let undated = Arc::clone(&undated);
                move |mut metadata| {
                    if undated.load(Ordering::SeqCst) {
                        metadata.last_modified_at_ms = None;
                    }
                    metadata
                }
            },
        ));
        let (target, namespace_id) = indexed_namespace(store).await;
        let target_seq = enable_index(&target, &namespace_id).await;
        undated.store(true, Ordering::SeqCst);
        let before = grep_publications(&target);

        let error = target
            .wait_for_grep_index(&namespace_id, target_seq, StepBudget::default())
            .await
            .expect_err("the refusal ends the wait");
        assert_eq!(error.code, "server_error");
        assert!(
            error.message.contains("OutputNoProviderTimestamp"),
            "the error states the refusal: {}",
            error.message
        );
        let after = grep_publications(&target);
        assert_eq!(
            (after.published, after.refused),
            (before.published, before.refused + 1),
            "one build, whose publication was refused"
        );
    }

    /// Checks that an embedded wait whose final publication is refused
    /// because the index was disabled and enabled again while its step
    /// wrote its segments ends without an error.
    #[tokio::test]
    async fn an_embedded_wait_whose_publication_found_its_inputs_gone_succeeds() {
        let directory = tempfile::tempdir().expect("store directory");
        let gate = Arc::new(BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::family(DurableObjectFamily::ExtensionSegment),
            OperationSelector::Put,
        ));
        let (target, namespace_id) = indexed_namespace(gate.clone()).await;
        let target_seq = enable_index(&target, &namespace_id).await;

        gate.block_next();
        let (waited, ()) = tokio::join!(
            target.wait_for_grep_index(&namespace_id, target_seq, StepBudget::default()),
            async {
                gate.wait_until_blocked().await;
                target
                    .client
                    .disable_grep_index(&namespace_id)
                    .await
                    .expect("disable the index");
                // A commit between the disable and the enable makes the new
                // entry's captured sequence differ from the one that the
                // step started from.
                target
                    .client
                    .put_file(
                        &NamespacePath::parse("demo", "/later").expect("path"),
                        b"needle",
                    )
                    .await
                    .expect("put a file");
                enable_index(&target, &namespace_id).await;
                gate.release();
            }
        );
        waited.expect("a refusal for inputs gone goes on");
        assert_eq!(
            grep_publications(&target).refused,
            1,
            "the wait's publication found its inputs gone"
        );
    }

    #[tokio::test]
    async fn an_unbudgeted_wait_stops_where_the_index_stops() {
        let turns = Cell::new(0u64);
        let disabled = wait_for_grep_index(
            CommitSeq(3),
            StepBudget::default(),
            || async { Ok(GrepIndexStatus::Disabled) },
            || async {
                turns.set(turns.get() + 1);
                assert!(turns.get() < 4, "a disabled index must end the wait");
                Ok(GrepWaitOutcome::Continue)
            },
        )
        .await
        .expect("wait over a disabled index");
        assert_eq!(
            disabled,
            GrepWaitProgress {
                steps: 0,
                reached: false
            }
        );

        let backfilling = wait_for_grep_index(
            CommitSeq(3),
            StepBudget::default(),
            || async {
                Ok(GrepIndexStatus::Backfilling {
                    captured_seq: CommitSeq(3),
                    cursor_inode_id: None,
                })
            },
            || async { Ok(GrepWaitOutcome::Settled) },
        )
        .await
        .expect("wait over an index that settles short");
        assert_eq!(
            backfilling,
            GrepWaitProgress {
                steps: 1,
                reached: false
            }
        );
    }
}
