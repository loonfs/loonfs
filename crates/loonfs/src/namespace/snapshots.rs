//! Snapshot reads and mutations.

use super::lifecycle::AdministratorRead;
use crate::pagers::SnapshotsPager;
use crate::publisher::WalTailState;
use crate::trace::{self, operation_span};
use crate::{
    CoreError, CreateSnapshotOptions, DeleteSnapshotResponse, Error, ListSnapshotsResponse,
    Namespace, Result, Snapshot, Writable,
};
use loonfs_core::limits::MAX_CONTENTION_ATTEMPTS;
use loonfs_core::RuntimeReadContext;
use loonfs_core::SnapshotPageCursor;
use loonfs_types::PageRequest;
use loonfs_types::SnapshotId;
use std::num::NonZeroU64;

/// Returns the expiry of a snapshot whose lifetime of `ttl_ms` starts at
/// `now_ms`.
fn expires_at_ms(now_ms: u64, ttl_ms: NonZeroU64) -> u64 {
    now_ms.saturating_add(ttl_ms.get())
}

impl<M: crate::Mode> Namespace<M> {
    /// Returns one snapshot, as the listing returns it. A missing id, or the id
    /// of an expired or deleted snapshot, returns `snapshot_not_found`. A
    /// deleted namespace returns `namespace_deleted`.
    pub async fn get_snapshot(&self, snapshot_id: &SnapshotId) -> Result<Snapshot> {
        trace::in_operation(
            operation_span!(self.core, "get_snapshot", self.namespace_id),
            async {
                let _permit = self.core.read_permit().await;
                let AdministratorRead {
                    pinned,
                    administrator,
                } = self.administrator_read().await?;
                pinned
                    .engine
                    .get_snapshot(&administrator, &pinned.context, snapshot_id)
                    .await
                    .map_err(Error::from)
            },
        )
        .await
    }

    /// Lists the snapshots that haven't expired or been deleted, in ascending
    /// id order. A deleted namespace returns `namespace_deleted`.
    pub fn list_snapshots(&self) -> SnapshotsPager {
        loonfs_types::Pager::with_state(self.read_only(), |reader, request| async move {
            reader
                .snapshots_page(crate::pagers::decode_page_request(request)?)
                .await
        })
    }

    async fn snapshots_page(
        &self,
        request: PageRequest<SnapshotPageCursor>,
    ) -> Result<ListSnapshotsResponse> {
        trace::in_operation(
            operation_span!(self.core, "list_snapshots", self.namespace_id),
            async {
                let _permit = self.core.read_permit().await;
                let AdministratorRead {
                    pinned,
                    administrator,
                } = self.administrator_read().await?;
                let page = pinned
                    .engine
                    .list_snapshots_page(&administrator, &pinned.context, request)
                    .await
                    .map_err(Error::from)?;
                Ok(ListSnapshotsResponse {
                    namespace_id: self.namespace_id.clone(),
                    snapshots: page.items,
                    next_cursor: crate::pagers::encode_next_cursor(page.next_cursor.as_ref())?,
                })
            },
        )
        .await
    }

    /// Runs [`Self::create_snapshot_if_folded_with_options`] for a snapshot
    /// that has no label and doesn't expire.
    pub async fn create_snapshot_if_folded(&self) -> Result<Option<Snapshot>> {
        self.create_snapshot_if_folded_with_options(&CreateSnapshotOptions::default())
            .await
    }

    /// Creates a snapshot of the namespace's current manifest without a
    /// writer session, when that manifest covers the namespace's head.
    ///
    /// Returns `None` when the WAL tail above the current manifest has a
    /// commit. A snapshot of the head then needs a fold of the tail, which
    /// only the namespace's writer session publishes (see
    /// [`Namespace::<Writable>::create_snapshot_with_options`](Namespace::create_snapshot_with_options)).
    /// A tail of only fences counts as empty.
    ///
    /// The call reads the manifest and the tail as a read does, under a
    /// read permit that also covers the check of the subject's rights,
    /// writes the snapshot's record on that manifest and verifies it, and
    /// claims nothing. When this runtime has the namespace's writer session,
    /// each attempt keeps the session's publication lane from that read to
    /// the verification, so the session's own publications wait for the
    /// attempt and don't replace its manifest. The attempt still starts from
    /// its own read, not from the session's position, and doesn't fail with
    /// the session's end. A verification that finds the manifest replaced,
    /// by another process's publication, reads the manifest and the tail
    /// again, up to `MAX_CONTENTION_ATTEMPTS` attempts
    /// in all, and then returns `store_contention` (format spec, "Creating
    /// and verifying a snapshot"). Each attempt checks that the handle's
    /// subject administers the namespace at the head that the attempt read,
    /// which is the head that the snapshot captures, so a subject that a
    /// commit before that head replaced as administrator is refused with
    /// `forbidden`. `options` are those of
    /// [`Namespace::<Writable>::create_snapshot_with_options`](Namespace::create_snapshot_with_options).
    pub async fn create_snapshot_if_folded_with_options(
        &self,
        options: &CreateSnapshotOptions,
    ) -> Result<Option<Snapshot>> {
        trace::in_operation(
            operation_span!(self.core, "create_snapshot_if_folded", self.namespace_id),
            async {
                let expires_at_ms = options
                    .ttl_ms
                    .map(|ttl_ms| expires_at_ms(self.core.now_ms(), ttl_ms));
                let store = self.core.namespace_store(&self.namespace_id);
                let engine = self.core.reader_engine(&self.namespace_id);
                let core = &self.core;
                let mut attempts = 1;
                loop {
                    // One read permit covers the load and the check of the
                    // subject's rights, which reads metadata at the same
                    // head. The permit goes before the record is written.
                    // It comes before the session's lane, in the order of a
                    // read that settles the session's position, because no
                    // holder of the lane waits for a read permit.
                    let permit = core.read_permit().await;
                    let attempt = async {
                        let anchor = store.load_live_read_anchor(core.observation()).await?;
                        let administrator = match engine.find_administrator_without_read() {
                            Some(administrator) => administrator,
                            None => {
                                let head = RuntimeReadContext::new(&anchor.held_basis(), None)?;
                                engine.verify_administrator(&head).await?
                            }
                        };
                        drop(permit);
                        if WalTailState::from(&anchor).has_commit() {
                            return Ok(None);
                        }
                        let created = engine
                            .create_snapshot(
                                &administrator,
                                options.name.clone(),
                                expires_at_ms,
                                anchor.held().clone(),
                            )
                            .await;
                        Ok::<_, Error>(Some(created))
                    };
                    let created = self
                        .core
                        .run_in_writer_session_lane(&self.namespace_id, attempt)
                        .await?;
                    match created {
                        None => return Ok(None),
                        Some(Err(CoreError::HeadMoved(_)))
                            if attempts < MAX_CONTENTION_ATTEMPTS =>
                        {
                            attempts += 1;
                            self.core
                                .invalidate_namespace_read_cache(&self.namespace_id);
                        }
                        Some(created) => return Ok(Some(created?)),
                    }
                }
            },
        )
        .await
    }

    /// Moves an unexpired snapshot's expiry to `ttl_ms` from now. The expiry
    /// never moves earlier, so a snapshot without an expiry is returned
    /// unchanged. An expired or missing snapshot returns
    /// `snapshot_not_found`, and a deleted namespace returns
    /// `namespace_deleted`.
    pub async fn extend_snapshot(
        &self,
        snapshot_id: &SnapshotId,
        ttl_ms: NonZeroU64,
    ) -> Result<Snapshot> {
        trace::in_operation(operation_span!(self.core, "extend_snapshot", self.namespace_id, snapshot_id = %snapshot_id), async {
        let requested_expires_at_ms = expires_at_ms(self.core.now_ms(), ttl_ms);
        let AdministratorRead {
            pinned,
            administrator,
        } = self.administrator_read().await?;
        let result = self.core.reader_engine(&self.namespace_id)
            .extend_snapshot(&administrator, &pinned.context, snapshot_id, requested_expires_at_ms)
            .await
            .map_err(Error::from);
        self.core.finish_namespace_mutation(&self.namespace_id, result)
    }).await
    }

    /// Deletes a snapshot. Deleting a missing snapshot succeeds, so a retry
    /// returns the same response. The id of a fork snapshot returns
    /// `snapshot_not_found`.
    ///
    /// In the service context, deletion works after the namespace is deleted,
    /// so a snapshot without an expiry can still be released. A handle with
    /// a subject gets `namespace_deleted` on a deleted namespace. A namespace
    /// that is missing or initializing returns `namespace_not_found`.
    pub async fn delete_snapshot(
        &self,
        snapshot_id: &SnapshotId,
    ) -> Result<DeleteSnapshotResponse> {
        trace::in_operation(operation_span!(self.core, "delete_snapshot", self.namespace_id, snapshot_id = %snapshot_id), async {
        // A subject's check reads the head and returns `namespace_not_found`
        // or `namespace_deleted` for a namespace that isn't active. The
        // service context's check reads nothing, so the call reads the head
        // to return `namespace_not_found` for a namespace that was never
        // created.
        if self
            .core
            .reader_engine(&self.namespace_id)
            .find_administrator_without_read()
            .is_some()
        {
            self.core
                .current_head_of_created_namespace(&self.namespace_id)
                .await?;
        }
        let administrator = self.administrator().await?;
        let result = self.core.reader_engine(&self.namespace_id)
            .delete_snapshot(&administrator, snapshot_id)
            .await
            .map_err(Error::from);
        self.core.finish_namespace_mutation(&self.namespace_id, result)
    }).await
    }
}

impl Namespace<Writable> {
    /// Creates a snapshot of the current namespace state that has no label and
    /// doesn't expire.
    ///
    /// See [`Self::create_snapshot_with_options`].
    pub async fn create_snapshot(&self) -> Result<Snapshot> {
        self.create_snapshot_with_options(&CreateSnapshotOptions::default())
            .await
    }

    /// Creates a snapshot of the current namespace state. `options.name` is an
    /// optional label that doesn't need to be unique, and every call creates a
    /// new snapshot with a new id.
    ///
    /// A snapshot created with `options.ttl_ms` expires that many
    /// milliseconds from now. After that it can't be read or forked, and it
    /// stays listed until garbage collection deletes it. A snapshot without a
    /// TTL doesn't expire.
    ///
    /// A session with a position, or a namespace whose head has a commit
    /// above its manifest's head, folds the WAL tail first, as this session,
    /// and waits for
    /// a fold permit from the runtime's execution budget. The fold is the
    /// namespace's one fold path, so it waits for a fold in progress, such as
    /// the session's own, and it starts from the session's position. A tail
    /// of only fences counts as empty. Otherwise the snapshot's record is
    /// written on the current manifest and verified, and the call claims
    /// nothing. Either way the record's put and its verification are one
    /// publication of the session's lane, so no publication of the session
    /// replaces the snapshot's manifest before the verification. A
    /// verification that finds the manifest replaced tries again, up to
    /// `MAX_CONTENTION_ATTEMPTS` attempts in all, and then returns
    /// `store_contention` (format spec, "Creating and verifying a
    /// snapshot").
    ///
    /// The call checks that the handle's subject administers the namespace
    /// before it folds, and again at the manifest that each attempt
    /// captures. A subject that a commit under that manifest replaced as
    /// administrator is refused with `forbidden`, and no record is written.
    pub async fn create_snapshot_with_options(
        &self,
        options: &CreateSnapshotOptions,
    ) -> Result<Snapshot> {
        trace::in_operation(
            operation_span!(self.core, "create_snapshot", self.namespace_id),
            async {
                let expires_at_ms = options
                    .ttl_ms
                    .map(|ttl_ms| expires_at_ms(self.core.now_ms(), ttl_ms));
                // This check refuses a subject that isn't the administrator
                // before the session folds or claims for the snapshot.
                self.administrator().await?;
                self.session()
                    .admit()?
                    .snapshot_after_fold(|basis| {
                        let engine = self.engine();
                        async move {
                            // The fold covers commits that arrived after the
                            // check above, so each attempt checks the
                            // subject's rights again, at the manifest that
                            // it captures. The attempt keeps the session's
                            // publication lane, so it takes no read permit:
                            // a read that settles its position waits for the
                            // lane with its permit.
                            let administrator =
                                engine.verify_administrator_at_manifest(&basis).await?;
                            engine
                                .create_snapshot(
                                    &administrator,
                                    options.name.clone(),
                                    expires_at_ms,
                                    basis,
                                )
                                .await
                        }
                    })
                    .await
            },
        )
        .await
    }
}
