//! The upload sessions of a pool: listing them, and deciding what the pool's
//! collection does with each session's records.

use super::members::{PoolRoots, SessionNamespace};
use crate::error::{CoreError, Result};
use crate::gc::deletes::AgeWindow;
use crate::gc::session_cache::{CompletedUploadSession, CompletedUploadSessionCache};
use crate::heap_bytes::HeapBytes;
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::limits::{COMPLETED_CONTENT_GRACE_MS, GC_GRACE_WINDOW_MS};
use crate::pool_store::PoolStore;
use crate::time::OperationClock;
use crate::upload::abort::AbandonedUpload;
use crate::upload::records::{
    create_upload_outcome, load_upload_outcome, load_upload_session_record, UploadSessionState,
};
use futures::{Stream, StreamExt, TryStreamExt};
use loonfs_objectstore::keys::upload_session_prefix;
use loonfs_objectstore::layout::{upload_id_of, upload_outcome_id_of};
use loonfs_objectstore::{ListedObject, ObjectStore};
use loonfs_types::format::control::{UploadOutcome, UploadOutcomePayload, UploadSessionPayload};
use loonfs_types::{ContentId, UploadId};
use std::pin::pin;

/// One upload session's records, or one other key, as a listing of the
/// uploads prefix returned them.
pub(super) struct ListedUpload {
    pub(super) kind: ListedUploadKind,
    /// The bytes of the listed records, as the listing reported them.
    pub(super) size_bytes: u64,
}

/// The records in one [`ListedUpload`].
pub(super) enum ListedUploadKind {
    /// A session record, and whether the listing returned its outcome record.
    Session {
        upload_id: UploadId,
        outcome_listing: OutcomeListing,
    },
    /// An outcome record listed without its session record, with the
    /// listing's modification time. It's usually left over from a deletion
    /// that stopped between the two records, or from a completion or abort
    /// that found the session gone. But a listing isn't a snapshot, so it can
    /// also belong to a session that was created and ended while the listing
    /// ran, whose session record the listing missed.
    OrphanOutcome { entry: ListedObject },
    /// A key under the uploads prefix that isn't an upload record.
    Unrecognized,
}

impl HeapBytes for ListedUpload {
    fn heap_bytes(&self) -> usize {
        match &self.kind {
            ListedUploadKind::Session { upload_id, .. } => upload_id.heap_bytes(),
            ListedUploadKind::OrphanOutcome { entry } => entry.key.heap_bytes(),
            ListedUploadKind::Unrecognized => 0,
        }
    }
}

/// Whether a listing of the uploads prefix returned a session's outcome key
/// after its session key.
#[derive(Clone, Copy)]
pub(super) enum OutcomeListing {
    Listed,
    Absent,
}

impl<S: ObjectStore> PoolStore<S> {
    /// Lists the pool's uploads prefix, which stores the upload records of
    /// every member, and pairs each session record with its outcome record.
    ///
    /// An outcome key sorts directly after its session key, so the pairing
    /// looks one key ahead and keeps no other state across the listing.
    fn list_uploads(&self) -> impl Stream<Item = Result<ListedUpload>> + Send + 'static {
        let prefix = upload_session_prefix(&self.pool_id);
        let entries = self
            .store
            .list_entries_from_stream(&prefix, None)
            .map_err(move |error| CoreError::store(&prefix, &error))
            .boxed()
            .peekable();
        futures::stream::try_unfold(Box::pin(entries), |mut entries| async move {
            let Some(entry) = entries.next().await.transpose()? else {
                return Ok(None);
            };
            let mut size_bytes = entry.size_bytes;
            let kind = if let Some(upload_id) = upload_id_of(&entry.key) {
                let outcome = entries
                    .as_mut()
                    .next_if(|next| {
                        matches!(next, Ok(next) if upload_outcome_id_of(&next.key).as_ref() == Some(&upload_id))
                    })
                    .await
                    .transpose()?;
                let outcome_listing = match outcome {
                    Some(outcome) => {
                        size_bytes += outcome.size_bytes;
                        OutcomeListing::Listed
                    }
                    None => OutcomeListing::Absent,
                };
                ListedUploadKind::Session {
                    upload_id,
                    outcome_listing,
                }
            } else if upload_outcome_id_of(&entry.key).is_some() {
                ListedUploadKind::OrphanOutcome { entry }
            } else {
                ListedUploadKind::Unrecognized
            };
            Ok(Some((ListedUpload { kind, size_bytes }, entries)))
        })
    }

    /// Lists the uploads prefix and calls `each` with each listed entry, and
    /// with what the collection read of each listed session, so the caller
    /// can keep the entry and charge both to its budget as they arrive.
    ///
    /// A completed session that `session_cache` has costs no store request.
    /// The collection reads one record of every other session, and both
    /// records of an aborted one, with at most `STORE_READS_IN_FLIGHT` reads
    /// in flight. A session that another collection deleted after the listing
    /// isn't handed to `each`. An outcome record without its session record
    /// isn't a root, because nothing can issue admission evidence from it.
    /// Returns the number of entries that the listing returned, including
    /// the entries that aren't handed to `each`.
    pub(super) async fn load_upload_sessions(
        &self,
        session_cache: Option<&CompletedUploadSessionCache>,
        mut each: impl FnMut(ListedUpload, Option<ListedUploadSession>) -> Result<()>,
    ) -> Result<u64> {
        let mut uploads = pin!(self
            .list_uploads()
            .map_ok(|listed| async move {
                let ListedUploadKind::Session {
                    upload_id,
                    outcome_listing,
                } = &listed.kind
                else {
                    return Ok((listed, None));
                };
                let lookup = match session_cache.and_then(|cache| cache.get(upload_id)) {
                    Some(session) => SessionLookup::Cached(ListedUploadSession::Completed {
                        upload_id: upload_id.clone(),
                        session,
                    }),
                    None => SessionLookup::Read(
                        self.load_listed_session(upload_id.clone(), *outcome_listing)
                            .await?,
                    ),
                };
                Ok((listed, Some(lookup)))
            })
            .try_buffer_unordered(STORE_READS_IN_FLIGHT));
        let mut hits = 0_u64;
        let mut misses = 0_u64;
        let mut listed_entries = 0_u64;
        while let Some((listed, lookup)) = uploads.try_next().await? {
            listed_entries += 1;
            let session = match lookup {
                None => None,
                Some(SessionLookup::Cached(session)) => {
                    hits += 1;
                    Some(session)
                }
                Some(SessionLookup::Read(session)) => {
                    misses += 1;
                    let Some(session) = session else {
                        continue;
                    };
                    Some(session)
                }
            };
            each(listed, session)?;
        }
        tracing::debug!(
            pool_id = %self.pool_id,
            session_cache_hits = hits,
            session_cache_misses = misses,
            "listed upload sessions"
        );
        Ok(listed_entries)
    }

    /// Reads what a collection needs from one listed session: the outcome record if
    /// the listing included one, and the session record unless a completed
    /// outcome already identifies the content.
    async fn load_listed_session(
        &self,
        upload_id: UploadId,
        outcome_listing: OutcomeListing,
    ) -> Result<Option<ListedUploadSession>> {
        if let OutcomeListing::Listed = outcome_listing {
            if let Some(UploadOutcomePayload {
                namespace_id,
                outcome:
                    UploadOutcome::Completed {
                        completed_at_ms,
                        content_ref,
                    },
                ..
            }) = load_upload_outcome(&self.store, &self.pool_id, &upload_id).await?
            {
                return Ok(Some(ListedUploadSession::Completed {
                    upload_id,
                    session: CompletedUploadSession {
                        namespace_id,
                        content_id: content_ref.content_id,
                        completed_at_ms,
                    },
                }));
            }
        }
        Ok(
            load_upload_session_record(&self.store, &self.pool_id, &upload_id)
                .await?
                .map(|session| ListedUploadSession::Incomplete {
                    content_id: session.content_id,
                }),
        )
    }

    /// Reads the records of a listed session that the collection hasn't already read
    /// to be completed, or returns `None` if the session record is gone.
    ///
    /// A session listed without an outcome is read as open, without reading the
    /// outcome key. If the session ended since the listing, the sweep's abort of
    /// an expired session finds that outcome, because its own create of the
    /// outcome record fails.
    pub(super) async fn load_swept_session(
        &self,
        upload_id: &UploadId,
        outcome_listing: OutcomeListing,
    ) -> Result<Option<UploadSessionState>> {
        let outcome = match outcome_listing {
            OutcomeListing::Listed => load_upload_outcome(&self.store, &self.pool_id, upload_id)
                .await?
                .map(|record| record.outcome),
            OutcomeListing::Absent => None,
        };
        Ok(
            load_upload_session_record(&self.store, &self.pool_id, upload_id)
                .await?
                .map(|session| UploadSessionState { session, outcome }),
        )
    }

    /// Determines what to do with a session whose records the sweep read.
    ///
    /// The collection first checks what it knows of the session's namespace,
    /// and keeps the session when the namespace requires that (see
    /// [`SessionNamespace::KeepsSessions`]).
    /// An open or aborted session follows the same rules in a namespace that
    /// is being created, an active namespace, and a retired one, and its
    /// provider cleanup runs after the retirement, because the records and
    /// the content are under the pool's prefix.
    pub(super) async fn sweep_upload_session(
        &self,
        roots: &PoolRoots,
        clock: &OperationClock,
        state: &UploadSessionState,
    ) -> Result<UploadSessionSweep> {
        if let SessionNamespace::KeepsSessions { reclaimable_at_ms } =
            roots.find_session_namespace(&state.session.namespace_id)
        {
            return Ok(UploadSessionSweep::Retain { reclaimable_at_ms });
        }
        match &state.outcome {
            None => self.abort_expired_session(clock, &state.session).await,
            Some(UploadOutcome::Aborted { aborted_at_ms }) => {
                let window = AgeWindow::after(*aborted_at_ms, GC_GRACE_WINDOW_MS);
                if !window.has_passed(clock.request_at_ms()) {
                    return Ok(retain_until(window.ends_at_ms));
                }
                // Repeat provider cleanup so a later collection completes work left by a crash
                // after the abort.
                if !AbandonedUpload::of(&self.pool_id, &state.session)
                    .release(&self.store)
                    .await
                {
                    return Ok(retain_undated());
                }
                // Abort cleanup runs even when no content object was written.
                Ok(UploadSessionSweep::Delete)
            }
            // The collection read this session as open or aborted when it listed
            // the sessions, and the sweep reads an outcome only when the
            // listing returned one. An outcome record never changes, so a
            // completed outcome here contradicts the earlier read, and the
            // collection keeps the session for the completed-content grace,
            // whatever the namespace's status.
            Some(UploadOutcome::Completed {
                completed_at_ms, ..
            }) => Ok(completed_content_grace(
                clock.request_at_ms(),
                *completed_at_ms,
            )),
        }
    }

    /// Aborts a session once its expiry is the grace window old, then cleans up
    /// its unpublished content.
    ///
    /// The collection waits the grace window after a session's expiry, as it
    /// does after a user snapshot's expiry, and no safety rule depends on the
    /// wait. The outcome record is created with put-if-absent, so this abort
    /// can't replace a completion that was recorded first, and a completion
    /// checks the session record after its own outcome put. An object written
    /// after the abort is deleted by the aborted session's second cleanup, or
    /// by pool collection's content sweep if it's written after that cleanup.
    /// By the end of the wait, every host whose clock is within the clock
    /// allowance refuses new staging, part signing, and completion requests
    /// for the session, and every part URL signed before the expiry admits no
    /// new request. The
    /// cost of the wait is that an abandoned session's object, parts, and
    /// records are kept a day longer. When the session ended in an abort, the
    /// collection deletes its content, because no commit can reference it. If
    /// the other request also deletes the content, the second delete finds
    /// nothing.
    async fn abort_expired_session(
        &self,
        clock: &OperationClock,
        session: &UploadSessionPayload,
    ) -> Result<UploadSessionSweep> {
        let window = AgeWindow::after(session.expires_at_ms, GC_GRACE_WINDOW_MS);
        if !window.has_passed(clock.request_at_ms()) {
            return Ok(retain_until(window.ends_at_ms));
        }
        let aborted = UploadOutcome::Aborted {
            aborted_at_ms: clock.request_at_ms(),
        };
        match create_upload_outcome(&self.store, &self.pool_id, session, &aborted).await {
            // Keep the aborted session until its post-abort grace period expires.
            Ok(UploadOutcome::Aborted { aborted_at_ms }) => {
                let _ = AbandonedUpload::of(&self.pool_id, session)
                    .release(&self.store)
                    .await;
                Ok(retain_until(
                    AgeWindow::after(aborted_at_ms, GC_GRACE_WINDOW_MS).ends_at_ms,
                ))
            }
            // A completion recorded first keeps the session for the
            // completed-content grace, as the sweep does for a session it
            // finds completed.
            Ok(UploadOutcome::Completed {
                completed_at_ms, ..
            }) => Ok(completed_content_grace(
                clock.request_at_ms(),
                completed_at_ms,
            )),
            // Another collection deleted the session after this one listed it.
            Err(CoreError::UploadNotFound { .. }) => Ok(retain_undated()),
            Err(error) => Err(error),
        }
    }
}

/// One upload session that a collection listed, with what the collection needs from it.
pub(super) enum ListedUploadSession {
    /// A completed session, from the cache or from its outcome record.
    Completed {
        upload_id: UploadId,
        session: CompletedUploadSession,
    },
    /// An open or aborted session, whose records the sweep reads again.
    Incomplete { content_id: ContentId },
}

/// Where a collection found one listed upload session.
enum SessionLookup {
    /// The cache had the session.
    Cached(ListedUploadSession),
    /// The collection read the records. `None` means that another collection deleted the
    /// session after this collection listed it.
    Read(Option<ListedUploadSession>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UploadSessionSweep {
    /// The collection keeps the session's records. It might have aborted the session.
    Retain {
        /// Earliest time this session may be reconsidered when retention is
        /// time-based. `None` means the collection must retry later for a non-time-based
        /// reason, such as a lost race or failed cleanup.
        reclaimable_at_ms: Option<u64>,
    },
    /// No later collection needs the session, so its records can be deleted.
    Delete,
}

/// Returns whether a completed session's records are kept or deleted, from
/// what the collection knows of the session's `namespace` and the session's
/// completion time.
///
/// The collection keeps a completed session of a namespace that is being
/// created for the completed-content grace, as it does for an active
/// namespace, because a retried create or fork can make the namespace
/// active, and a writer can then commit the session's content. The
/// collection deletes a completed session of a namespace that it treats as
/// retired without the grace.
pub(super) fn sweep_completed_session(
    namespace: SessionNamespace,
    now_ms: u64,
    completed_at_ms: u64,
) -> UploadSessionSweep {
    match namespace {
        SessionNamespace::KeepsSessions { reclaimable_at_ms } => {
            UploadSessionSweep::Retain { reclaimable_at_ms }
        }
        SessionNamespace::Live => completed_content_grace(now_ms, completed_at_ms),
        SessionNamespace::Retired => UploadSessionSweep::Delete,
    }
}

/// Keeps a completed session's records until the completed-content grace
/// after `completed_at_ms` has passed at `now_ms`, and deletes them after
/// that.
fn completed_content_grace(now_ms: u64, completed_at_ms: u64) -> UploadSessionSweep {
    let window = AgeWindow::after(completed_at_ms, COMPLETED_CONTENT_GRACE_MS);
    if window.has_passed(now_ms) {
        UploadSessionSweep::Delete
    } else {
        retain_until(window.ends_at_ms)
    }
}

/// A session kept for a wait that ends at `at_ms`.
fn retain_until(at_ms: u64) -> UploadSessionSweep {
    UploadSessionSweep::Retain {
        reclaimable_at_ms: Some(at_ms),
    }
}

/// A session kept for a reason no clock resolves.
fn retain_undated() -> UploadSessionSweep {
    UploadSessionSweep::Retain {
        reclaimable_at_ms: None,
    }
}
