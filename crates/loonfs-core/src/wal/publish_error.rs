//! Failures while publishing a numbered WAL object, and how a retry treats them.

use crate::commit::engine::RecordedCommit;
use crate::error::{CoreError, Result};
use loonfs_objectstore::ObjectStoreErrorKind;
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
/// A candidate whose basis manifest a newer manifest replaced is published
/// again, and the next attempt plans on the current manifest. A candidate
/// whose put had an unknown outcome isn't published again, because the store
/// already sent the put again for as long as its retry policy allows.
pub fn is_retryable_wal_publish(result: &Result<RecordedCommit>) -> bool {
    matches!(result, Err(CoreError::ManifestReplaced { .. }))
}

/// Records one attempt's results and returns the candidates to publish again.
///
/// A candidate is published again only while its own result is retried, and
/// a settled result isn't attempted again, so no later result replaces it.
pub fn settle_publish_attempt<C>(
    results: &mut [Option<Result<RecordedCommit>>],
    attempted: impl IntoIterator<Item = (usize, C)>,
    observed: Vec<Result<RecordedCommit>>,
) -> Vec<(usize, C)> {
    let mut pending = Vec::new();
    for ((index, candidate), current) in attempted.into_iter().zip(observed) {
        if is_retryable_wal_publish(&current) {
            pending.push((index, candidate));
        }
        results[index] = Some(current);
    }
    pending
}
