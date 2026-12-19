//! Snapshot reads and mutations.

use super::lifecycle::AdministratorRead;
use crate::pagers::SnapshotsPager;
use crate::publisher::WalTailState;
use crate::runtime_core::RuntimeCore;
use crate::trace::{self, operation_span};
use crate::{
    CoreError, CreateSnapshotOptions, DeleteSnapshotResponse, Error, ListSnapshotsResponse,
    Namespace, Result, Snapshot, Writable,
};
use loonfs_core::control::{Held, LoadedManifest, ReadBasis};
use loonfs_core::limits::MAX_CONTENTION_ATTEMPTS;
use loonfs_core::SnapshotPageCursor;
use loonfs_core::{Administrator, NamespaceEngine, RuntimeReadContext, VerifiedSnapshot};
use loonfs_types::{NamespaceId, PageRequest, SnapshotId};
use std::future::Future;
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
    /// claims nothing. A verification, or a check of the subject's rights,
    /// that finds the manifest replaced reads the manifest and the tail
    /// again, up to `MAX_CONTENTION_ATTEMPTS` attempts in all, and then
    /// returns `store_contention` (format spec, "Creating and verifying a
    /// snapshot"). Each attempt checks that the handle's subject administers
    /// the namespace at the head that the attempt read, which is the head
    /// that the snapshot captures, so a subject that a commit before that
    /// head replaced as administrator is refused with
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
                let engine = || self.core.reader_engine(&self.namespace_id);
                let created = snapshot_if_folded(
                    &self.core,
                    &self.namespace_id,
                    |basis| {
                        let engine = engine();
                        async move { administrator_at(&engine, basis).await }
                    },
                    |administrator, basis| {
                        let engine = engine();
                        let name = options.name.clone();
                        async move {
                            engine
                                .create_verified_snapshot_for(
                                    &administrator,
                                    name,
                                    expires_at_ms,
                                    basis,
                                )
                                .await
                        }
                    },
                )
                .await?;
                Ok(created.map(|created| created.snapshot()))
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
                let created = self
                    .session()
                    .admit()?
                    .snapshot_after_fold(|basis| {
                        administered_snapshot(
                            self.engine(),
                            options.name.clone(),
                            expires_at_ms,
                            basis,
                        )
                    })
                    .await?;
                Ok(created.snapshot())
            },
        )
        .await
    }
}

/// Checks that `engine`'s subject administers the namespace at `basis`, the
/// manifest that the snapshot captures, and creates the snapshot of `basis`
/// with the label `name` that expires at `expires_at_ms`. A subject that a
/// commit under `basis` replaced as administrator is refused with
/// `forbidden`, and no record is written.
///
/// A snapshot taken after a fold checks the subject's rights this way,
/// because the fold covers commits that arrived after the caller's first
/// check. Such a snapshot keeps the session's publication lane, so the
/// check takes no read permit: a read that settles its position waits for
/// the lane with its permit.
async fn administered_snapshot<M>(
    engine: NamespaceEngine<crate::SharedObjectStore, M>,
    name: Option<String>,
    expires_at_ms: Option<u64>,
    basis: Held<LoadedManifest>,
) -> loonfs_core::Result<VerifiedSnapshot> {
    let administrator = administrator_at(&engine, basis.manifest_head()).await?;
    engine
        .create_verified_snapshot_for(&administrator, name, expires_at_ms, basis)
        .await
}

/// Checks that `engine`'s subject administers the namespace at `head`, and
/// returns the proof. The check first refuses a namespace that isn't live at
/// `head`. The service context then passes without a read, and any other
/// subject that isn't the administrator at `head` is refused with
/// `forbidden`.
pub(crate) async fn administrator_at<M>(
    engine: &NamespaceEngine<crate::SharedObjectStore, M>,
    head: Held<ReadBasis>,
) -> loonfs_core::Result<Administrator> {
    engine
        .verify_administrator(&RuntimeReadContext::new(&head, None)?)
        .await
}

/// Runs `check` and then `create` at `namespace_id`'s current manifest when
/// that manifest covers the namespace's head, without a writer session, and
/// returns `None` when the WAL tail above the manifest has a commit. A tail
/// of only fences counts as empty.
///
/// Each attempt reads the manifest and the tail as a read does, and runs
/// `check` at the head that it read, under one read permit. An error from `check`
/// comes before the tail's `None`, so a caller whose `check` refuses learns
/// nothing about the tail. The permit goes before `create` writes the
/// record. When `check` or `create` finds the manifest replaced, the call
/// reads the manifest and the tail again, up to `MAX_CONTENTION_ATTEMPTS`
/// attempts in all (format spec, "Creating and verifying a snapshot").
async fn snapshot_if_folded<Checked, CheckFuture, SnapshotFuture>(
    core: &RuntimeCore,
    namespace_id: &NamespaceId,
    check: impl Fn(Held<ReadBasis>) -> CheckFuture,
    create: impl Fn(Checked, Held<LoadedManifest>) -> SnapshotFuture,
) -> Result<Option<VerifiedSnapshot>>
where
    CheckFuture: Future<Output = loonfs_core::Result<Checked>>,
    SnapshotFuture: Future<Output = loonfs_core::Result<VerifiedSnapshot>>,
{
    let store = core.namespace_store(namespace_id);
    let mut attempts = 1;
    loop {
        let (anchor, checked) = {
            let _permit = core.read_permit().await;
            let anchor = store.load_live_read_anchor(core.observation()).await?;
            let checked = check(anchor.held_basis()).await;
            (anchor, checked)
        };
        let created = match checked {
            Ok(_) if WalTailState::from(&anchor).has_commit() => return Ok(None),
            Ok(checked) => create(checked, anchor.held().clone()).await,
            Err(error) => Err(error),
        };
        match created {
            Err(CoreError::HeadMoved(_) | CoreError::ManifestReplaced { .. })
                if attempts < MAX_CONTENTION_ATTEMPTS =>
            {
                attempts += 1;
                core.invalidate_namespace_read_cache(namespace_id);
            }
            created => return Ok(Some(created?)),
        }
    }
}

impl Writable {
    /// Takes a snapshot of `namespace_id`'s head in `core`'s runtime: runs
    /// `check` and then `create`, which writes and verifies the snapshot's
    /// record, at a manifest that covers the namespace's head. A fork of the
    /// head checks the subject's administrator rights in `check`, and a
    /// merge's snapshot of its fork checks nothing there.
    ///
    /// When the namespace's WAL tail has no commit, `check` runs at the head
    /// and `create` at the current manifest without a writer session (see
    /// [`snapshot_if_folded`]), and the call claims nothing. Otherwise the
    /// namespace's writer session in this runtime folds the tail and runs
    /// both at the manifest that covers the fold, in its publication lane
    /// (see
    /// [`AdmittedMaintenance::snapshot_after_fold`](crate::publisher::AdmittedMaintenance::snapshot_after_fold)).
    /// A runtime whose session of the namespace has a position with a commit
    /// folds without reading the namespace first. The open of the session
    /// claims the namespace when this runtime isn't its writer, and fails
    /// with the session's refusal when this runtime's session of the
    /// namespace is fenced or closing (see
    /// [`PublisherRegistry::open_session_for_fold`](crate::publisher::PublisherRegistry::open_session_for_fold)).
    pub(crate) async fn snapshot_head<Checked, CheckFuture, SnapshotFuture>(
        &self,
        core: &RuntimeCore,
        namespace_id: &NamespaceId,
        check: impl Fn(Held<ReadBasis>) -> CheckFuture,
        create: impl Fn(Checked, Held<LoadedManifest>) -> SnapshotFuture,
    ) -> Result<VerifiedSnapshot>
    where
        CheckFuture: Future<Output = loonfs_core::Result<Checked>>,
        SnapshotFuture: Future<Output = loonfs_core::Result<VerifiedSnapshot>>,
    {
        let position_has_commit = self
            .publisher
            .current_position(namespace_id)
            .is_some_and(|position| WalTailState::from(&position).has_commit());
        if !position_has_commit {
            if let Some(created) = snapshot_if_folded(core, namespace_id, &check, &create).await? {
                return Ok(created);
            }
        }
        let session = self.publisher.open_session_for_fold(namespace_id).await?;
        let (check, create) = (&check, &create);
        let created = session
            .admit()?
            .snapshot_after_fold(move |basis| async move {
                let checked = check(basis.manifest_head()).await?;
                create(checked, basis).await
            })
            .await?;
        Ok(created)
    }
}
