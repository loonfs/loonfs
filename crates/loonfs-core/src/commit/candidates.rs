//! Per-candidate admission for publish batches: single-pass commit
//! preparation, commit-id validation, and duplicate resolution against
//! durable receipts and same-batch primaries.

use super::batch::BatchOutcomeSlot;
use super::engine::{CommitCandidate, ContentPreparation, ContentPreparationError};
use super::publish_view::PublishMetadataView;
use super::{CommitFingerprint, CommitPlan};
use crate::error::{CoreError, Result};
use crate::metadata::{CommitReceiptRecord, MetadataView};
use crate::path::write::{CommitIntent, FilesystemOperation, PublishPlanningSession};
use crate::storage::content_admission::PreparedContent;
use crate::storage::inline_content::InlineContent;
use futures::FutureExt as _;
use loonfs_objectstore::ObjectStore;
use loonfs_types::{ChecksumAlgorithm, CommitId, ContentId, NamespaceId};
use loonfs_types::{Commit, CommittedReceipt};
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;

/// How one batch candidate resolved during admission.
pub(super) enum CandidateAdmission {
    /// A new request ready for content validation and materialization.
    Prepared(CommitPlan),
    /// A result settled during admission.
    Settled(BatchOutcomeSlot),
}

impl CandidateAdmission {
    fn independent(outcome: Result<Commit>) -> Self {
        Self::Settled(BatchOutcomeSlot::Settled {
            outcome,
            depends_on_batch: false,
        })
    }
}

#[derive(Debug, Clone)]
struct InBatchRequest {
    primary_index: usize,
    semantic_identity: CommitFingerprint,
}

/// Tracks the first request for each commit ID in the batch.
#[derive(Default)]
pub(super) struct BatchDedup {
    in_batch_requests: HashMap<CommitId, InBatchRequest>,
}

impl BatchDedup {
    /// Returns an alias or conflict when the commit ID already exists in the batch.
    fn admit(
        &mut self,
        index: usize,
        commit_id: &CommitId,
        semantic_identity: &CommitFingerprint,
    ) -> Option<CandidateAdmission> {
        let Some(existing) = self.in_batch_requests.get(commit_id) else {
            self.in_batch_requests.insert(
                commit_id.clone(),
                InBatchRequest {
                    primary_index: index,
                    semantic_identity: semantic_identity.clone(),
                },
            );
            return None;
        };
        if existing.semantic_identity != *semantic_identity {
            // No commit was written, so the conflict has no sequence.
            return Some(CandidateAdmission::independent(Err(
                CoreError::CommitIdReuseConflict {
                    commit_id: commit_id.to_string(),
                    committed: None,
                },
            )));
        }
        Some(CandidateAdmission::Settled(BatchOutcomeSlot::AliasOf(
            existing.primary_index,
        )))
    }
}

/// Prepares a request and resolves commit-ID reuse.
///
/// `admission_now_ms` is the time that content evidence is checked at; the
/// commit time stays fixed across retries while the evidence ages.
pub(super) async fn prepare_candidate_request<S: ObjectStore + ?Sized>(
    view: &PublishMetadataView<'_, S>,
    session: &PublishPlanningSession<'_, S>,
    candidate: &CommitCandidate,
    index: usize,
    admission_now_ms: u64,
    dedup: &mut BatchDedup,
) -> CandidateAdmission {
    let namespace_id = &view.head().namespace_id;
    let authorizer = candidate.authorizer();
    if let Err(error) = candidate.validate_request_has_operations() {
        return CandidateAdmission::independent(Err(error));
    }
    let semantic_identity = candidate.semantic_identity(namespace_id);
    match resolve_commit_id_reuse(
        view,
        dedup,
        index,
        candidate.commit_id(),
        &semantic_identity,
    )
    .await
    {
        Ok(Some(admission)) => return admission,
        Ok(None) => {}
        Err(error) => return CandidateAdmission::independent(Err(error)),
    }
    if let Err(error) = candidate.validate_request_limits() {
        return CandidateAdmission::independent(Err(error));
    }
    if let Err(error) = validate_content_algorithm(
        candidate.intent(),
        view.content_writes().store.checksum_algorithm(),
    ) {
        return CandidateAdmission::independent(Err(error));
    }
    if let Some(write_stop) = view.write_stop() {
        return CandidateAdmission::independent(Err(CoreError::MaintenanceRequired {
            namespace_id: namespace_id.clone(),
            reason: write_stop.reason(),
        }));
    }
    if let Err(error) =
        validate_candidate_content_references(candidate, namespace_id, admission_now_ms)
    {
        return CandidateAdmission::independent(Err(error));
    }
    // A batch contains other callers' commits, so the batch is designed to
    // continue after a panic in one commit's preparation. That commit fails
    // with `server_error`, which no caller retries, and the batch prepares
    // the rest as if the commit had never been in it. (A later candidate
    // with the same commit ID gets the same error.) A merge's rights check
    // also prepares a commit, but in its caller's own task, so a panic there
    // fails that one request as a panic on a read path does.
    //
    // A panic here leaves nothing in the batch, because the batch applies a
    // commit's rows only after its preparation returns. Preparation calls
    // planning code, a store, or a callback only while it holds no std lock,
    // so a panic in that code can't poison a lock, and the code that takes
    // each lock still treats a poisoned lock as a bug. (A shared load keeps
    // a tokio mutex locked across its store call, but a panic doesn't
    // poison a tokio mutex.) A panic can leave behind cached durable rows
    // and blocks, which stay true, and content objects that no row refers
    // to, which garbage collection deletes.
    //
    // The error says that the server hit a bug, which stays true whatever
    // happens to the batch's WAL put, so the commit settles independently of
    // the batch. The put's failure never replaces the error, and a batch
    // published again doesn't prepare the commit again, so the runtime sees
    // the panic in exactly one attempt's results and records it there.
    match AssertUnwindSafe(session.prepare_commit(candidate, authorizer, semantic_identity))
        .catch_unwind()
        .await
    {
        Ok(Ok(plan)) => CandidateAdmission::Prepared(plan),
        Ok(Err(error)) => CandidateAdmission::Settled(BatchOutcomeSlot::Settled {
            outcome: Err(error),
            depends_on_batch: true,
        }),
        Err(payload) => CandidateAdmission::independent(Err(CoreError::CommitPreparationPanicked(
            loonfs_types::panic_message(payload.as_ref()).to_owned(),
        ))),
    }
}

pub(super) fn validate_candidate_content_references(
    candidate: &CommitCandidate,
    namespace_id: &NamespaceId,
    now_ms: u64,
) -> Result<()> {
    match candidate.content_preparation() {
        ContentPreparation::Ready(admissions) => validate_commit_content_references(
            candidate.intent(),
            admissions,
            candidate.inline_content(),
            namespace_id,
            now_ms,
        ),
        ContentPreparation::Rejected(error) => Err(error.clone().into()),
    }
}

/// Resolves a commit ID against durable receipts and earlier requests in the batch.
async fn resolve_commit_id_reuse<S: ObjectStore + ?Sized>(
    view: &PublishMetadataView<'_, S>,
    dedup: &mut BatchDedup,
    index: usize,
    commit_id: &CommitId,
    semantic_identity: &CommitFingerprint,
) -> Result<Option<CandidateAdmission>> {
    if let Some(existing) = view.find_commit_receipt(commit_id).await? {
        return Ok(Some(CandidateAdmission::independent(
            commit_response_from_commit_receipt(
                view.metadata_view(),
                &view.head().namespace_id,
                &existing,
                semantic_identity,
            )
            .await,
        )));
    }
    Ok(dedup.admit(index, commit_id, semantic_identity))
}

/// Builds a replay response from the commit receipt and its retained commit
/// row in `namespace_id`'s `metadata`.
pub(crate) async fn commit_response_from_commit_receipt<S: ObjectStore + ?Sized>(
    metadata: MetadataView<'_, '_, S>,
    namespace_id: &NamespaceId,
    record: &CommitReceiptRecord,
    semantic_identity: &CommitFingerprint,
) -> Result<Commit> {
    // Commits and receipts share a family group and floor rule, so the commit
    // remains while its receipt does.
    let commit = match metadata.commit_at_seq(record.committed_seq).await {
        Ok(Some(commit)) => commit,
        Ok(None) => {
            return Err(CoreError::NamespaceCorrupt(format!(
                "commit receipt for `{}` refers to sequence `{}`, where the change feed reports \
                 no commit",
                record.commit_id, record.committed_seq
            )))
        }
        Err(error) => return Err(error),
    };
    if commit.commit_id != record.commit_id {
        return Err(CoreError::NamespaceCorrupt(format!(
            "commit receipt for `{}` refers to sequence `{}`, where the change feed reports \
             commit `{}`",
            record.commit_id, record.committed_seq, commit.commit_id
        )));
    }
    if commit.semantic_commit_fingerprint != *semantic_identity {
        return Err(CoreError::CommitIdReuseConflict {
            commit_id: record.commit_id.to_string(),
            committed: Some(CommittedReceipt {
                committed_seq: record.committed_seq,
                committed_fingerprint: commit.semantic_commit_fingerprint.clone(),
            }),
        });
    }
    crate::changes::committed_change_from_wal_record(namespace_id, &commit)
}

pub(crate) fn validate_inline_content_references<'a>(
    request: &CommitIntent,
    inline_content: &'a [InlineContent],
) -> Result<HashMap<&'a ContentId, &'a loonfs_types::ContentRef>> {
    let references: HashSet<_> = request
        .operations
        .iter()
        .filter_map(FilesystemOperation::content_ref)
        .collect();
    let mut inline_by_content_id = HashMap::new();
    for value in inline_content {
        let reference = value.content_ref();
        let content_id = &reference.content_id;
        if !references.contains(reference) {
            return Err(CoreError::InvalidCommitRequest(format!(
                "inline content `{content_id}` is not referenced by an operation"
            )));
        }
        if inline_by_content_id
            .insert(&reference.content_id, reference)
            .is_some()
        {
            return Err(CoreError::InvalidCommitRequest(format!(
                "inline content `{content_id}` appears more than once"
            )));
        }
    }
    for reference in &references {
        if inline_by_content_id
            .get(&reference.content_id)
            .is_some_and(|inline| *inline != *reference)
        {
            return Err(CoreError::InvalidCommitRequest(format!(
                "inline content `{}` does not match every reference",
                reference.content_id
            )));
        }
    }
    Ok(inline_by_content_id)
}

/// Refuses a request that puts a content reference whose checksum uses an
/// algorithm other than the store's `algorithm`, inline or not. An append
/// combines the base's checksum with the checksum of the added bytes in the
/// store's algorithm, so it could never extend such a value. A request's
/// copies and restores name no reference, and a merge puts references of a
/// fork in the same pool, whose content the same store holds.
fn validate_content_algorithm(request: &CommitIntent, algorithm: ChecksumAlgorithm) -> Result<()> {
    for content_ref in request
        .operations
        .iter()
        .filter_map(FilesystemOperation::content_ref)
    {
        let used = content_ref.checksum.algorithm();
        if used != algorithm {
            return Err(CoreError::InvalidCommitRequest(format!(
                "content `{}` uses `{used}`; the store requires `{algorithm}`",
                content_ref.content_id
            )));
        }
    }
    Ok(())
}

/// Checks that each put's content is covered by a staged proof or an equal inline value.
fn validate_commit_content_references(
    request: &CommitIntent,
    admissions: &[PreparedContent],
    inline_content: &[InlineContent],
    namespace_id: &NamespaceId,
    now_ms: u64,
) -> Result<()> {
    let inline_by_content_id = validate_inline_content_references(request, inline_content)?;
    let mut admissions_by_content_id: HashMap<&ContentId, Vec<&PreparedContent>> =
        HashMap::with_capacity(admissions.len());
    for admission in admissions {
        admissions_by_content_id
            .entry(admission.content_id())
            .or_default()
            .push(admission);
    }
    for content_ref in request
        .operations
        .iter()
        .filter_map(FilesystemOperation::content_ref)
    {
        let content_id = &content_ref.content_id;
        if inline_by_content_id.contains_key(content_id) {
            continue;
        }
        let admitted = admissions_by_content_id
            .get(&content_ref.content_id)
            .is_some_and(|candidates| {
                candidates
                    .iter()
                    .any(|admission| admission.admits(namespace_id, content_ref, now_ms))
            });
        if !admitted {
            return Err(ContentPreparationError::ContentNotPrepared {
                content_id: content_ref.content_id.clone(),
            }
            .into());
        }
    }

    Ok(())
}
