//! Failures while publishing a numbered WAL object, and how a retry treats them.

use crate::error::{CoreError, Result};
use loonfs_objectstore::ObjectStoreErrorKind;
use loonfs_types::Commit;
use loonfs_types::ErrorCode;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum WalPublishError {
    /// The put found an object at its number. Only a writer's fence or a
    /// commit of the writer that a claim displaced can be there.
    #[error("WAL number was taken by another writer")]
    NumberTaken,
    #[error("WAL publication outcome unknown: {0}")]
    OutcomeUnknown(String),
    #[error("failed to write WAL object `{object_key}`: {message}")]
    Write {
        object_key: String,
        message: String,
        kind: ObjectStoreErrorKind,
    },
}

impl WalPublishError {
    pub fn code(&self) -> ErrorCode {
        match self {
            // The caller of the put settles a taken number, so no request
            // returns it: a claim puts its fence again at the new tip, and a
            // commit's session returns `writer_fenced`.
            Self::NumberTaken => ErrorCode::StoreContention,
            Self::OutcomeUnknown(_) => ErrorCode::OutcomeUnknown,
            Self::Write { kind, .. } => crate::error::classify_store_failure(*kind),
        }
    }
}

/// Returns whether a candidate with this result is published again.
///
/// An unknown outcome and a basis manifest that a newer manifest replaced are
/// published again, and the next attempt plans on the current manifest. The
/// retry keeps the commit ID, so a candidate that already committed replays
/// its receipt.
pub fn is_retryable_wal_publish(result: &Result<Commit>) -> bool {
    matches!(
        result,
        Err(CoreError::WalPublish(WalPublishError::OutcomeUnknown(_))
            | CoreError::ManifestReplaced { .. })
    )
}

/// Records one attempt's results and returns the candidates to publish again.
///
/// A candidate is published again only while its own result is retried. A
/// settled result is not attempted again, so a later failure cannot replace
/// it. A later failure also does not prove that an earlier put with an unknown
/// outcome failed; only a success or a receipt replay settles that.
pub fn settle_publish_attempt<C>(
    results: &mut [Option<Result<Commit>>],
    attempted: impl IntoIterator<Item = (usize, C)>,
    observed: Vec<Result<Commit>>,
) -> Vec<(usize, C)> {
    let mut pending = Vec::new();
    for ((index, candidate), current) in attempted.into_iter().zip(observed) {
        if is_retryable_wal_publish(&current) {
            pending.push((index, candidate));
        }
        let unknown = matches!(
            &results[index],
            Some(Err(CoreError::WalPublish(error))) if matches!(error, WalPublishError::OutcomeUnknown(_))
        );
        if !(unknown && current.is_err()) {
            results[index] = Some(current);
        }
    }
    pending
}
