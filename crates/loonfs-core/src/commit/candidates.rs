//! Per-candidate admission for publish batches: single-pass commit
//! preparation, commit-id validation, and commit-id reuse resolution against
//! durable receipts.

use super::batch::BatchOutcomeSlot;
use super::engine::{CommitCandidate, ContentPreparation, ContentPreparationError, RecordedCommit};
use super::publish_view::PublishMetadataView;
use super::{CommitFingerprint, CommitPlan};
use crate::error::{CoreError, Result};
use crate::metadata::{CommitReceiptRecord, MetadataView};
use crate::path::write::{CommitIntent, FilesystemOperation, PublishPlanningSession};
use crate::storage::content_admission::PreparedContent;
use crate::storage::inline_content::InlineContent;
use futures::FutureExt as _;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::wal::WalCommitPayload;
use loonfs_types::CommittedReceipt;
use loonfs_types::{ChecksumAlgorithm, CommitId, ContentId, NamespaceId};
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
    fn independent(outcome: Result<RecordedCommit>) -> Self {
        Self::Settled(BatchOutcomeSlot::Settled {
            outcome,
            depends_on_batch: false,
        })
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
    admission_now_ms: u64,
) -> CandidateAdmission {
    let namespace_id = &view.head().namespace_id;
    let authorizer = candidate.authorizer();
    if let Err(error) = candidate.validate_request_has_operations() {
        return CandidateAdmission::independent(Err(error));
    }
    let semantic_identity = candidate.semantic_identity(namespace_id);
    match resolve_commit_id_reuse(
        view,
        candidate.commit_id(),
        &semantic_identity,
        if candidate.is_merge() {
            RequestKind::Merge
        } else {
            RequestKind::Operations
        },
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
    // the rest as if the commit had never been in it. A merge's rights check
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

/// Resolves a commit ID against its durable receipt.
async fn resolve_commit_id_reuse<S: ObjectStore + ?Sized>(
    view: &PublishMetadataView<'_, S>,
    commit_id: &CommitId,
    semantic_identity: &CommitFingerprint,
    kind: RequestKind,
) -> Result<Option<CandidateAdmission>> {
    if let Some(existing) = view.find_commit_receipt(commit_id).await? {
        let metadata = view.metadata_view();
        let response = match receipt_commit(metadata, &existing).await {
            Ok(commit) => commit_response_from_receipt(
                &view.head().namespace_id,
                &existing,
                &commit,
                semantic_identity,
                kind,
            ),
            Err(error) => Err(error),
        };
        return Ok(Some(CandidateAdmission::independent(response)));
    }
    Ok(None)
}

/// What a request whose commit ID has a receipt asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestKind {
    /// A commit of the request's own operations.
    Operations,
    /// A merge or a rebase's replay commit, whose commit has a merge record.
    Merge,
}

/// Returns the retained commit row that the commit receipt `record` refers
/// to in `metadata`, after checking that it's the receipt's commit.
pub(crate) async fn receipt_commit<S: ObjectStore + ?Sized>(
    metadata: MetadataView<'_, '_, S>,
    record: &CommitReceiptRecord,
) -> Result<WalCommitPayload> {
    // Commits and receipts share a family group and floor rule, so the commit
    // remains while its receipt does.
    let Some(commit) = metadata.commit_at_seq(record.committed_seq).await? else {
        return Err(CoreError::NamespaceCorrupt(format!(
            "commit receipt for `{}` refers to sequence `{}`, where the change feed reports no \
             commit",
            record.commit_id, record.committed_seq
        )));
    };
    if commit.commit_id != record.commit_id {
        return Err(CoreError::NamespaceCorrupt(format!(
            "commit receipt for `{}` refers to sequence `{}`, where the change feed reports \
             commit `{}`",
            record.commit_id, record.committed_seq, commit.commit_id
        )));
    }
    Ok(commit)
}

/// Builds the response to a request with `semantic_identity` from `commit`,
/// the retained commit row of the commit receipt `record` in `namespace_id`.
/// A matching merge whose commit has no merge record returns
/// `namespace_corrupt`, because its response would have no range or conflict
/// report.
pub(crate) fn commit_response_from_receipt(
    namespace_id: &NamespaceId,
    record: &CommitReceiptRecord,
    commit: &WalCommitPayload,
    semantic_identity: &CommitFingerprint,
    kind: RequestKind,
) -> Result<RecordedCommit> {
    if commit.semantic_commit_fingerprint != *semantic_identity {
        return Err(commit_id_reuse_conflict(record, commit));
    }
    if kind == RequestKind::Merge && commit.merge.is_none() {
        return Err(CoreError::NamespaceCorrupt(format!(
            "commit `{}` at sequence `{}` of namespace `{namespace_id}` matches a merge, and has \
             no merge record",
            record.commit_id, record.committed_seq
        )));
    }
    RecordedCommit::from_wal_record(namespace_id, commit)
}

/// Returns the `commit_id_reuse_conflict` of a request that isn't the one
/// that committed `commit`, the retained commit row of the commit receipt
/// `record`.
pub(crate) fn commit_id_reuse_conflict(
    record: &CommitReceiptRecord,
    commit: &WalCommitPayload,
) -> CoreError {
    CoreError::CommitIdReuseConflict {
        commit_id: record.commit_id.to_string(),
        committed: CommittedReceipt {
            committed_seq: record.committed_seq,
            committed_fingerprint: commit.semantic_commit_fingerprint.clone(),
        },
    }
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
