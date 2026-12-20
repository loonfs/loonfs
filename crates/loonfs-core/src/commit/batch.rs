//! Batch publication: admitted mutation candidates become one WAL object
//! plus one numbered WAL put, with outcomes fanned back to every
//! candidate slot.

use super::candidates::{
    prepare_candidate_request, validate_candidate_content_references, CandidateAdmission,
};
use super::engine::{CommitCandidate, RecordedCommit};
use super::publish_view::PublishMetadataView;
use super::session_status::SharedWriterSessionStatus;
use super::unit_report::stands_without_confirmation;
use super::wal_payload_from_commit_plan;
use crate::error::{CoreError, Result};
use crate::namespace::state::NamespaceReadState;
use crate::path::write::PublishPlanningSession;
use crate::phase::Phase;
use crate::time::{Observation, OperationClock};
use crate::wal::{prepare_wal_object, publish_wal_object};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::wal::{
    WalCommitPayload, WalCommits, WalObjectBody, MAX_WAL_OBJECT_BYTES,
    MAX_WAL_OBJECT_INLINE_CONTENT_BYTES, WAL_OBJECT_OVERHEAD_BYTES,
};
use loonfs_types::NamespaceId;
use std::collections::HashSet;
use tracing::Instrument;

#[derive(Debug, Clone)]
pub(crate) struct PublishBatchReport {
    pub(crate) results: Vec<Result<RecordedCommit>>,
    pub(crate) effect: PublishViewEffect,
}

/// What one batch did to the publish view it ran against, containing everything
/// a caller needs to determine what happens to the projection it loaded.
#[derive(Debug, Clone)]
#[allow(
    clippy::large_enum_variant,
    reason = "one value per published batch, moved once: indirection would buy an allocation and save nothing"
)]
pub(crate) enum PublishViewEffect {
    /// Nothing was written: the loaded projection still describes the tail.
    Unchanged,
    /// The batch may have left durable state the loaded projection does not
    /// account for, such as a WAL put that failed or whose outcome is
    /// unknown, so that projection must be dropped. A put whose outcome is
    /// unknown also ended the session's epoch (see
    /// [`SharedWriterSessionStatus::send_put`]).
    Invalidated,
    Advanced {
        body: WalObjectBody,
        head: NamespaceReadState,
        /// The published WAL object's size in the store.
        wal_bytes: usize,
    },
}

impl PublishBatchReport {
    fn unchanged(results: Vec<Result<RecordedCommit>>) -> Self {
        Self {
            results,
            effect: PublishViewEffect::Unchanged,
        }
    }
}

/// Tracks one candidate's result and whether publication can change it.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "every slot settles to an outcome, so boxing would add an allocation per commit"
)]
pub(super) enum BatchOutcomeSlot {
    Accepted,
    Settled {
        outcome: Result<RecordedCommit>,
        depends_on_batch: bool,
    },
}

impl BatchOutcomeSlot {
    /// Returns whether this slot's result stands when the batch sends no put:
    /// a result that doesn't depend on the batch's accepted commits.
    fn stands_without_the_batch(&self) -> bool {
        match self {
            Self::Settled {
                depends_on_batch, ..
            } => !depends_on_batch,
            Self::Accepted => false,
        }
    }
}

pub(crate) struct PublicationClock<'a> {
    pub(crate) batch: &'a OperationClock,
    pub(crate) attempt: Observation,
}

/// Plans `candidates` against `view`, and publishes the accepted ones in one
/// WAL object, which it sends as `session`'s writer (see
/// [`SharedWriterSessionStatus::send_put`]).
///
/// Every commit of the batch records the wall time when `clock.batch`
/// started as its commit time (`committed_at_ms`). A retention advance keeps
/// the revisions that a commit replaces for the grace window after the
/// commit time, so a commit published long after its commit time would
/// leave readers less than that window. Right before the put, the batch
/// checks how long ago its commit time was. If the commit time is more than
/// the publication budget
/// ([`METADATA_PUBLICATION_BUDGET_MS`](crate::limits::METADATA_PUBLICATION_BUDGET_MS))
/// before that check, the batch sends no WAL put, as a fold over its budget
/// sends no manifest put. A result that stands without the batch keeps its
/// value: a receipt, a refusal that admission makes before it plans the
/// candidate, the error of a panic in the candidate's preparation, and a
/// refusal planned before the batch's first accepted candidate. Every other
/// candidate, including a refusal planned against a view that includes an
/// accepted candidate, fails with `MetadataPublicationBudgetExceeded`, so
/// the caller sends those commits again (format spec, "Clock and operation
/// assumptions"). The plan starts after the batch's commit time, so the
/// check also bounds the age of the content objects that the plan writes,
/// which no root refers to until the put.
///
/// Content evidence ages while the batch plans, so the batch then checks
/// the evidence of every accepted candidate again. When a candidate's
/// evidence has expired by then, the batch sends no WAL put either. That
/// candidate fails with its own error, a result that stands without the
/// batch, and so does each other candidate whose evidence expired. Every
/// candidate whose result stands without the batch keeps it, as at the
/// budget check, and every other candidate fails with `LeftForNextBatch`,
/// so the caller publishes those candidates again in a later batch. Each
/// such batch settles at least the candidate whose evidence expired.
///
/// A batch that returns, or is dropped, while it's still planning sends no
/// put, so the session keeps its epoch.
pub(crate) async fn publish_namespace_commits_batch_against_publish_view<
    S: ObjectStore + ?Sized,
>(
    candidates: &[CommitCandidate],
    view: &PublishMetadataView<'_, S>,
    clock: PublicationClock<'_>,
    session: &SharedWriterSessionStatus,
) -> PublishBatchReport {
    // The publisher puts a request whose commit ID is already in a batch in a
    // later batch, which plans it after the earlier request's batch has
    // ended, so no candidate's result depends on another candidate under its
    // commit ID.
    assert!(
        commit_ids_are_unique(candidates),
        "a commit ID should appear once in a batch"
    );
    let namespace_id = &view.head().namespace_id;
    let admission_now_ms = clock.batch.observed_at_ms(&clock.attempt);
    let (mut slots, accepted_payloads) =
        plan_batch(candidates, view, clock.batch, admission_now_ms).await;
    let Some(commits) = WalCommits::new(accepted_payloads) else {
        return PublishBatchReport::unchanged(finish_batch_outcomes(slots));
    };
    let wal = match prepare_wal_object(
        view.head(),
        view.acquired_writer.writer_epoch,
        WalObjectBody::Commits(commits),
    ) {
        Ok(wal) => wal,
        Err(error) => return abort_batch(slots, &error),
    };
    let resulting_head = view.head().after_wal_object(wal.envelope().payload());
    let publication_now_ms = clock.batch.now_ms();
    if let Err(error) = clock.batch.ensure_metadata_publication_budget(namespace_id) {
        fail_slots_that_need_the_batch(&mut slots, &error);
        return PublishBatchReport::unchanged(finish_batch_outcomes(slots));
    }
    if settle_expired_content(candidates, &mut slots, namespace_id, publication_now_ms) {
        fail_slots_that_need_the_batch(&mut slots, &CoreError::LeftForNextBatch);
        return PublishBatchReport::unchanged(finish_batch_outcomes(slots));
    }
    let published = session
        .send_put(publish_wal_object(view.store(), &wal))
        .await;
    if let Err(error) = published {
        let mut report = abort_batch(slots, &error);
        report.effect = PublishViewEffect::Invalidated;
        return report;
    }

    let wal_bytes = wal.as_bytes().len();
    let payload = wal.into_envelope().into_payload();
    settle_published_slots(&mut slots, namespace_id, payload.records());
    PublishBatchReport {
        results: finish_batch_outcomes(slots),
        effect: PublishViewEffect::Advanced {
            body: payload.body,
            head: resulting_head,
            wal_bytes,
        },
    }
}

/// Returns whether no two of `candidates` have the same commit ID.
fn commit_ids_are_unique(candidates: &[CommitCandidate]) -> bool {
    let mut commit_ids = HashSet::with_capacity(candidates.len());
    candidates
        .iter()
        .all(|candidate| commit_ids.insert(candidate.commit_id()))
}

/// Plans `candidates` in order against `view`, with content evidence checked
/// at `admission_now_ms`. Returns each candidate's slot, and the WAL records
/// of the accepted candidates.
///
/// A candidate whose plan would take the WAL object past one of its limits
/// fails with `CommitTooLarge` when no candidate of this plan was accepted
/// ahead of it, because the candidate doesn't fit in a WAL object by itself.
/// Behind an accepted candidate, the WAL object is full instead, and the
/// batch ends there. That candidate fails with `LeftForNextBatch`, and its
/// plan is discarded. Every later candidate fails with `LeftForNextBatch`
/// without being prepared.
async fn plan_batch<S: ObjectStore + ?Sized>(
    candidates: &[CommitCandidate],
    view: &PublishMetadataView<'_, S>,
    clock: &OperationClock,
    admission_now_ms: u64,
) -> (Vec<BatchOutcomeSlot>, Vec<WalCommitPayload>) {
    let batch_size = u64::try_from(candidates.len()).unwrap_or(u64::MAX);
    let namespace_id = &view.head().namespace_id;
    let mut slots = Vec::with_capacity(candidates.len());
    let mut session = PublishPlanningSession::new(
        view.head(),
        view.wal_tail(),
        view.metadata_view(),
        view.content_writes(),
        view.inline_content_threshold_bytes,
        clock.request_at_ms(),
    );
    let mut accepted_payloads = Vec::new();
    let mut wal_bytes = WAL_OBJECT_OVERHEAD_BYTES;
    let mut wal_inline_bytes = 0_usize;
    let mut wal_object_full = false;

    let prepare_span = crate::phase_span!(
        Phase::PrepareBatch,
        batch_size,
        accepted_count = tracing::field::Empty
    );
    async {
        for candidate in candidates {
            if wal_object_full {
                slots.push(wal_object_full_slot());
                continue;
            }
            let admission = prepare_candidate_request(view, &session, candidate, admission_now_ms)
                .instrument(crate::phase_span!(Phase::PrepareCommit))
                .await;
            let plan = match admission {
                CandidateAdmission::Prepared(plan) => plan,
                CandidateAdmission::Settled(slot) => {
                    slots.push(settle_admission(slot, !accepted_payloads.is_empty()));
                    continue;
                }
            };
            let record_bytes = candidate.planned_wal_record_bytes(&plan.deltas, &plan.appended);
            let inline_bytes = candidate
                .inline_content()
                .iter()
                .map(|value| value.bytes().len())
                .chain(plan.appended.iter().map(|piece| piece.bytes.len()))
                .fold(wal_inline_bytes, usize::saturating_add);
            let estimated_bytes = wal_bytes.saturating_add(record_bytes);
            if let Some((estimated_bytes, max_bytes)) =
                exceeded_wal_object_limit(inline_bytes, estimated_bytes)
            {
                if accepted_payloads.is_empty() {
                    slots.push(BatchOutcomeSlot::Settled {
                        outcome: Err(candidate.too_large_error(estimated_bytes, max_bytes)),
                        depends_on_batch: false,
                    });
                } else {
                    wal_object_full = true;
                    slots.push(wal_object_full_slot());
                }
                continue;
            }
            assert_eq!(
                plan.namespace_id, *namespace_id,
                "every record in a WAL object should belong to namespace `{namespace_id}`"
            );
            let preview = {
                let _span = crate::phase_span!(Phase::BuildWalPayload).entered();
                wal_payload_from_commit_plan(&plan)
            };
            {
                let _span = crate::phase_span!(Phase::ApplyCommittedWalRecord).entered();
                session.apply_accepted_commit(&preview, &plan);
            }
            slots.push(BatchOutcomeSlot::Accepted);
            wal_bytes = estimated_bytes;
            wal_inline_bytes = inline_bytes;
            accepted_payloads.push(preview);
        }
    }
    .instrument(prepare_span.clone())
    .await;
    prepare_span.record(
        "accepted_count",
        u64::try_from(accepted_payloads.len()).unwrap_or(u64::MAX),
    );
    (slots, accepted_payloads)
}

/// Returns the slot of a candidate that the batch's full WAL object leaves
/// out. The result depends on the batch, because it says that the batch's
/// put contains the candidates accepted ahead of this one.
fn wal_object_full_slot() -> BatchOutcomeSlot {
    BatchOutcomeSlot::Settled {
        outcome: Err(CoreError::LeftForNextBatch),
        depends_on_batch: true,
    }
}

/// Returns the bytes and the limit of the first WAL object limit that the
/// batch would exceed with one more commit, or `None` when the commit fits.
fn exceeded_wal_object_limit(
    inline_bytes: usize,
    estimated_bytes: usize,
) -> Option<(usize, usize)> {
    if inline_bytes > MAX_WAL_OBJECT_INLINE_CONTENT_BYTES {
        Some((inline_bytes, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES))
    } else if estimated_bytes > MAX_WAL_OBJECT_BYTES {
        Some((estimated_bytes, MAX_WAL_OBJECT_BYTES))
    } else {
        None
    }
}

/// Settles each accepted slot whose candidate's content references fail at
/// `publication_now_ms`, the time right before the put, with that failure,
/// and returns whether any slot was settled. The failure stands without the
/// batch, because the evidence only gets older.
fn settle_expired_content(
    candidates: &[CommitCandidate],
    slots: &mut [BatchOutcomeSlot],
    namespace_id: &NamespaceId,
    publication_now_ms: u64,
) -> bool {
    let mut expired = false;
    for (candidate, slot) in candidates.iter().zip(slots) {
        if !matches!(slot, BatchOutcomeSlot::Accepted) {
            continue;
        }
        if let Err(error) =
            validate_candidate_content_references(candidate, namespace_id, publication_now_ms)
        {
            *slot = BatchOutcomeSlot::Settled {
                outcome: Err(error),
                depends_on_batch: false,
            };
            expired = true;
        }
    }
    expired
}

/// Settles each accepted slot with the commit that its record in the
/// published WAL object describes.
fn settle_published_slots(
    slots: &mut [BatchOutcomeSlot],
    namespace_id: &NamespaceId,
    wal_records: &[WalCommitPayload],
) {
    assert_eq!(
        slots
            .iter()
            .filter(|slot| matches!(slot, BatchOutcomeSlot::Accepted))
            .count(),
        wal_records.len(),
        "accepted slot count should match WAL record count"
    );
    let mut records = wal_records.iter();
    for slot in slots {
        if matches!(slot, BatchOutcomeSlot::Accepted) {
            let record = records
                .next()
                .expect("accepted slot count should match WAL record count");
            *slot = BatchOutcomeSlot::Settled {
                outcome: RecordedCommit::from_wal_record(namespace_id, record),
                depends_on_batch: false,
            };
        }
    }
}

/// Applies the publication error and invalidates the loaded projection.
fn abort_batch(mut slots: Vec<BatchOutcomeSlot>, error: &CoreError) -> PublishBatchReport {
    fail_unpublished_slots(&mut slots, error);
    PublishBatchReport {
        results: finish_batch_outcomes(slots),
        effect: PublishViewEffect::Invalidated,
    }
}

/// Before the first accepted commit, admission uses durable state only.
fn settle_admission(slot: BatchOutcomeSlot, has_accepted_commits: bool) -> BatchOutcomeSlot {
    match slot {
        BatchOutcomeSlot::Settled {
            outcome,
            depends_on_batch,
        } => BatchOutcomeSlot::Settled {
            outcome,
            depends_on_batch: depends_on_batch && has_accepted_commits,
        },
        slot => slot,
    }
}

/// Replaces the result of every candidate of a batch that sends nothing
/// with `error`, except a result that stands without the batch (see
/// [`BatchOutcomeSlot::stands_without_the_batch`]), which stays correct
/// because the batch's view is unchanged.
fn fail_slots_that_need_the_batch(slots: &mut [BatchOutcomeSlot], error: &CoreError) {
    for slot in slots
        .iter_mut()
        .filter(|slot| !slot.stands_without_the_batch())
    {
        *slot = BatchOutcomeSlot::Settled {
            outcome: Err(error.clone()),
            depends_on_batch: false,
        };
    }
}

/// Replaces every result of a batch that wrote nothing with the publication
/// error, except a result that stands without confirmation (see
/// [`stands_without_confirmation`]), because a put that fails doesn't confirm
/// the batch's view.
fn fail_unpublished_slots(slots: &mut [BatchOutcomeSlot], error: &CoreError) {
    for slot in slots {
        let stands = matches!(
            slot,
            BatchOutcomeSlot::Settled { outcome, .. } if stands_without_confirmation(outcome)
        );
        if !stands {
            *slot = BatchOutcomeSlot::Settled {
                outcome: Err(error.clone()),
                depends_on_batch: false,
            };
        }
    }
}

/// Returns each slot's result, and rejects any slot that did not settle.
fn finish_batch_outcomes(slots: Vec<BatchOutcomeSlot>) -> Vec<Result<RecordedCommit>> {
    slots
        .into_iter()
        .map(|slot| {
            match slot {
                BatchOutcomeSlot::Settled { outcome, .. } => Some(outcome),
                BatchOutcomeSlot::Accepted => None,
            }
            .expect("batch outcome should be settled")
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path::write::{CommitIntent, FilesystemOperation};

    use loonfs_objectstore::keys::wal_prefix;
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_objectstore::ObjectStoreExtension;
    use loonfs_types::{AbsolutePath, CommitId, CommitSeq, NamespaceId, MAX_PUBLIC_INTEGER};
    use std::assert_matches;
    use tempfile::tempdir;

    /// Checks that a batch whose candidate's content evidence expires
    /// between admission and the put sends no put, refuses that candidate
    /// with its own error, and leaves every other candidate for the next
    /// batch, and that the next batch publishes them in their order with its
    /// own commit time.
    ///
    /// `expired` puts `/expired`, so `same-path`, which creates a directory
    /// there, is refused against the batch's plan. That refusal depends on
    /// `expired`, which the batch doesn't publish, so `same-path` is left
    /// out too, and the next batch creates its directory. The evidence of
    /// `waits` expires while it waits, so the next batch refuses it with its
    /// own error.
    #[tokio::test]
    async fn an_expired_candidate_is_refused_and_the_batch_leaves_the_others_out() {
        use crate::storage::content_admission::PreparedContent;
        use loonfs_test_support::clock::ManualClock;
        use loonfs_test_support::stores::{KeyPredicate, OperationSelector, RecordingStore};

        let directory = tempdir().expect("directory");
        let store = RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        );
        let namespace_id = NamespaceId::parse("demo").expect("namespace id");
        let context = crate::test_support::writer_at("writer", 1_000);
        crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .create()
            .await
            .expect("bootstrap");
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let acquired = namespace
            .acquire_writer_epoch(&context.writer_id)
            .await
            .expect("acquire writer");
        let view = namespace
            .load_publish_metadata_view(
                acquired,
                crate::commit::publish_view::ViewStart::Load,
                crate::test_support::observed_now(),
            )
            .await
            .expect("publish view");
        let put = |name: &str, expires_at_ms: u64| {
            let content_ref = PreparedContent::inline(
                bytes::Bytes::from_static(b"content"),
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            )
            .content_ref()
            .clone();
            CommitCandidate::prepared(
                CommitIntent::single(
                    CommitId::parse(name).expect("commit id"),
                    loonfs_test_support::test_actor(),
                    None,
                    FilesystemOperation::PutFile {
                        path: AbsolutePath::parse(format!("/{name}")).expect("path"),
                        content: loonfs_types::FileContent::Ref(content_ref.clone()),
                        behavior: loonfs_types::DestinationBehavior::NoReplace,
                        expected_inode_id: None,
                        expected_revision_no: None,
                    },
                ),
                vec![PreparedContent::for_staged_content(
                    namespace_id.clone(),
                    content_ref,
                    expires_at_ms,
                )],
            )
        };
        let first = put("first", 2_000);
        let same_path = CommitCandidate::new(crate::test_support::create_directory_request(
            "same-path",
            "expired",
        ));
        let waits = put("waits", 1_002);
        let candidates = [
            first.clone(),
            put("expired", 1_001),
            same_path.clone(),
            waits.clone(),
        ];
        store.reset();
        // Admission checks the evidence at 1_000, and the check before the
        // put at 1_001.
        let timer = std::sync::Arc::new(ManualClock::new(0));
        let batch = OperationClock::start(context.now_ms, timer.clone());
        let attempt = batch.observe();
        timer.advance_ms(1);
        let result = publish_namespace_commits_batch_against_publish_view(
            &candidates,
            &view,
            PublicationClock {
                batch: &batch,
                attempt,
            },
            &crate::test_support::session_status(),
        )
        .await;

        assert_matches!(result.results[0], Err(CoreError::LeftForNextBatch));
        assert_eq!(
            result.results[1]
                .as_ref()
                .expect_err("expired content")
                .code(),
            loonfs_types::ErrorCode::ContentNotPrepared
        );
        assert_matches!(result.results[2], Err(CoreError::LeftForNextBatch));
        assert_matches!(result.results[3], Err(CoreError::LeftForNextBatch));
        assert_matches!(result.effect, PublishViewEffect::Unchanged);
        assert_eq!(store.count(OperationSelector::Put), 0);

        let next_at_ms = context.now_ms + 5;
        let next = OperationClock::start(next_at_ms, timer.clone());
        let result = publish_namespace_commits_batch_against_publish_view(
            &[first, same_path, waits],
            &view,
            PublicationClock {
                batch: &next,
                attempt: next.observe(),
            },
            &crate::test_support::session_status(),
        )
        .await;
        let committed = |index: usize| {
            let commit = result.results[index].as_ref().expect("committed").commit();
            (
                commit.commit_id.as_str(),
                commit.committed_seq,
                commit.committed_at_ms,
            )
        };
        assert_eq!(
            [committed(0), committed(1)],
            [
                ("first", CommitSeq(1), next_at_ms),
                ("same-path", CommitSeq(2), next_at_ms)
            ]
        );
        assert_eq!(
            result.results[2]
                .as_ref()
                .expect_err("the evidence expired while it waited")
                .code(),
            loonfs_types::ErrorCode::ContentNotPrepared
        );
        assert_matches!(result.effect, PublishViewEffect::Advanced { .. });
        assert_eq!(store.count(OperationSelector::Put), 1);
    }

    /// Checks that a batch whose put would start one millisecond more than
    /// the publication budget after its commit time fails with
    /// `MetadataPublicationBudgetExceeded` and sends no WAL put, and that
    /// the same batch exactly the budget after its commit time publishes
    /// with one WAL put and that commit time. The batch's clock starts
    /// before the plan, as the clock of a batch that waits for the engine
    /// does.
    #[tokio::test]
    async fn a_batch_publishes_until_the_budget_after_its_commit_time() {
        use loonfs_test_support::clock::ManualClock;
        use loonfs_test_support::stores::{write_keys, KeyPredicate, RecordingStore};

        let directory = tempdir().expect("directory");
        let store = RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        );
        let namespace_id = NamespaceId::parse("demo").expect("namespace id");
        let context = crate::test_support::writer_at("writer", 1_000);
        crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .create()
            .await
            .expect("bootstrap");
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let acquired = namespace
            .acquire_writer_epoch(&context.writer_id)
            .await
            .expect("acquire writer");
        let view = namespace
            .load_publish_metadata_view(
                acquired,
                crate::commit::publish_view::ViewStart::Load,
                crate::test_support::observed_now(),
            )
            .await
            .expect("publish view");
        let candidate = CommitCandidate::new(crate::test_support::create_directory_request(
            "at-the-deadline",
            "directory",
        ));
        let wal_puts = || {
            write_keys(
                &store.snapshot(),
                &KeyPredicate::prefix(wal_prefix(&namespace_id)),
            )
            .len()
        };
        for (waited_ms, publishes) in [
            (crate::limits::METADATA_PUBLICATION_BUDGET_MS + 1, false),
            (crate::limits::METADATA_PUBLICATION_BUDGET_MS, true),
        ] {
            let timer = std::sync::Arc::new(ManualClock::new(0));
            let batch = OperationClock::start(context.now_ms, timer.clone());
            timer.advance_ms(waited_ms);
            store.reset();
            let result = publish_namespace_commits_batch_against_publish_view(
                std::slice::from_ref(&candidate),
                &view,
                PublicationClock {
                    batch: &batch,
                    attempt: batch.observe(),
                },
                &crate::test_support::session_status(),
            )
            .await;
            if publishes {
                let commit = result.results[0].as_ref().expect("published");
                assert_eq!(commit.commit().committed_at_ms, context.now_ms);
                assert_eq!(wal_puts(), 1);
            } else {
                assert_matches!(
                    result.results[0],
                    Err(CoreError::MetadataPublicationBudgetExceeded { .. })
                );
                assert_matches!(result.effect, PublishViewEffect::Unchanged);
                assert_eq!(wal_puts(), 0);
            }
        }
    }

    /// Checks, with the two commits in each order, which refusal keeps its
    /// result when a batch stops at its budget check. B creates
    /// `/missing/b`, whose parent doesn't exist, so B is refused whatever A
    /// (which creates `/a`) does. Before any accepted commit, the batch plans
    /// against durable state only, so when B comes first it keeps
    /// `PathNotFound`. When A comes first, B's refusal was planned against a
    /// view that includes A, so it depends on the batch and fails with
    /// `MetadataPublicationBudgetExceeded`, as A does.
    #[tokio::test]
    async fn a_refusal_after_an_accepted_commit_fails_when_the_batch_stops() {
        use loonfs_test_support::clock::ManualClock;

        let (_directory, store, namespace_id, context) = crate::test_support::created_namespace(
            "demo",
            crate::test_support::writer_at("writer", 1_000),
        )
        .await;
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let acquired = namespace
            .acquire_writer_epoch(&context.writer_id)
            .await
            .expect("acquire writer");
        let view = namespace
            .load_publish_metadata_view(
                acquired,
                crate::commit::publish_view::ViewStart::Load,
                crate::test_support::observed_now(),
            )
            .await
            .expect("publish view");
        let accepted =
            CommitCandidate::new(crate::test_support::create_directory_request("a", "a"));
        let refused = CommitCandidate::new(crate::test_support::create_directory_request(
            "b",
            "missing/b",
        ));
        for (candidates, refused_index, refusal_kept) in [
            (vec![refused.clone(), accepted.clone()], 0, true),
            (vec![accepted.clone(), refused.clone()], 1, false),
        ] {
            let timer = std::sync::Arc::new(ManualClock::new(0));
            let batch = OperationClock::start(context.now_ms, timer.clone());
            timer.advance_ms(crate::limits::METADATA_PUBLICATION_BUDGET_MS + 1);
            let result = publish_namespace_commits_batch_against_publish_view(
                &candidates,
                &view,
                PublicationClock {
                    batch: &batch,
                    attempt: batch.observe(),
                },
                &crate::test_support::session_status(),
            )
            .await;
            assert_matches!(result.effect, PublishViewEffect::Unchanged);
            assert_matches!(
                result.results[1 - refused_index],
                Err(CoreError::MetadataPublicationBudgetExceeded { .. })
            );
            if refusal_kept {
                assert_eq!(
                    result.results[refused_index]
                        .as_ref()
                        .expect_err("the parent is missing")
                        .code(),
                    loonfs_types::ErrorCode::PathNotFound
                );
            } else {
                assert_matches!(
                    result.results[refused_index],
                    Err(CoreError::MetadataPublicationBudgetExceeded { .. })
                );
            }
        }
    }

    /// Checks that a candidate whose plan doesn't fit in the WAL object
    /// behind an accepted candidate ends the batch, though it fits in a WAL
    /// object by itself. A and B each put 3 MiB of inline content, and a WAL
    /// object stores at most 4 MiB. A commits, B fails with `LeftForNextBatch`,
    /// and so does C behind it, because the batch doesn't prepare C. (C's
    /// content preparation failed, so admission would have refused C with
    /// that error.) The WAL object contains A's record alone.
    #[tokio::test]
    async fn a_candidate_that_does_not_fit_behind_an_accepted_one_ends_the_batch() {
        use crate::storage::inline_content::InlineContent;
        use loonfs_types::format::wal::MAX_WAL_INLINE_CONTENT_BYTES;

        let (_directory, store, namespace_id, context) = crate::test_support::created_namespace(
            "demo",
            crate::test_support::writer_at("writer", 1_000),
        )
        .await;
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let acquired = namespace
            .acquire_writer_epoch(&context.writer_id)
            .await
            .expect("acquire writer");
        let view = namespace
            .load_publish_metadata_view(
                acquired,
                crate::commit::publish_view::ViewStart::Load,
                crate::test_support::observed_now(),
            )
            .await
            .expect("publish view");
        let values_per_commit =
            MAX_WAL_OBJECT_INLINE_CONTENT_BYTES / MAX_WAL_INLINE_CONTENT_BYTES * 3 / 4;
        let inline_put = |name: &str| {
            let values: Vec<_> = (0..values_per_commit)
                .map(|_| {
                    InlineContent::new(
                        loonfs_types::ContentId::generate(),
                        bytes::Bytes::from(vec![1; MAX_WAL_INLINE_CONTENT_BYTES]),
                        loonfs_types::ChecksumAlgorithm::Crc64nvme,
                    )
                })
                .collect();
            let intent = CommitIntent {
                commit_id: CommitId::parse(name).expect("commit id"),
                actor_id: loonfs_test_support::test_actor(),
                subject: None,
                message: None,
                preconditions: Vec::new(),
                operations: values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| FilesystemOperation::PutFile {
                        path: AbsolutePath::parse(format!("/{name}-{index}")).expect("path"),
                        content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
                        behavior: loonfs_types::DestinationBehavior::NoReplace,
                        expected_inode_id: None,
                        expected_revision_no: None,
                    })
                    .collect(),
            };
            CommitCandidate::with_inline_content(intent, Vec::new(), values)
        };
        let unprepared = CommitCandidate::rejected(
            crate::test_support::create_directory_request("c", "c"),
            crate::commit::engine::ContentPreparationError::ContentNotPrepared {
                content_id: loonfs_types::ContentId::generate(),
            },
        );
        let candidates = [inline_put("a"), inline_put("b"), unprepared];
        let batch = context.clock();
        let result = publish_namespace_commits_batch_against_publish_view(
            &candidates,
            &view,
            PublicationClock {
                batch: &batch,
                attempt: batch.observe(),
            },
            &crate::test_support::session_status(),
        )
        .await;

        let committed = result.results[0].as_ref().expect("A commits");
        assert_matches!(result.results[1], Err(CoreError::LeftForNextBatch));
        assert_matches!(result.results[2], Err(CoreError::LeftForNextBatch));
        let PublishViewEffect::Advanced {
            body: WalObjectBody::Commits(commits),
            ..
        } = &result.effect
        else {
            panic!("the batch should publish A");
        };
        assert_eq!(
            commits
                .iter()
                .map(|record| (record.committed_seq, record.commit_id.as_str()))
                .collect::<Vec<_>>(),
            [(committed.commit().committed_seq, "a")]
        );
    }

    #[tokio::test]
    async fn sequence_exhaustion_writes_no_wal_object() {
        let (_temp_dir, store, namespace_id, context) = crate::test_support::created_namespace(
            "demo",
            crate::test_support::writer_at("writer", 1_000),
        )
        .await;
        let acquired_writer = crate::test_support::namespace_store(&store, &namespace_id)
            .acquire_writer_epoch(&context.writer_id)
            .await
            .expect("acquire writer");
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let mut view = namespace
            .load_publish_metadata_view(
                acquired_writer,
                crate::commit::publish_view::ViewStart::Load,
                crate::test_support::observed_now(),
            )
            .await
            .expect("load publish view");

        let wal_before = store
            .list_prefix(&wal_prefix(&namespace_id))
            .await
            .expect("list WAL before");

        // Change only the in-memory head so this exercises the sequence limit
        // without modifying the stored metadata.
        view.position.basis.read_basis_mut().head.seq = CommitSeq(MAX_PUBLIC_INTEGER);
        let candidate = CommitCandidate::new(CommitIntent::single(
            CommitId::parse("past-sequence-limit").expect("commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::CreateDirectory {
                path: AbsolutePath::parse("/blocked").expect("path"),
                parents: false,
            },
        ));
        let batch = context.clock();
        let result = publish_namespace_commits_batch_against_publish_view(
            &[candidate],
            &view,
            PublicationClock {
                batch: &batch,
                attempt: batch.observe(),
            },
            &crate::test_support::session_status(),
        )
        .await;

        let error = result.results[0]
            .as_ref()
            .expect_err("exhausted sequence must reject the commit");
        assert_eq!(error.code(), loonfs_types::ErrorCode::NamespaceCorrupt);
        assert!(error.to_string().contains("largest sequence number"));
        assert_matches!(result.effect, PublishViewEffect::Unchanged);
        assert_eq!(
            store
                .list_prefix(&wal_prefix(&namespace_id))
                .await
                .expect("list WAL after"),
            wal_before
        );
    }
}
