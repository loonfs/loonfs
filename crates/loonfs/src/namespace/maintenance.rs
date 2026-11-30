//! The maintenance that a namespace's writer session publishes: WAL folds,
//! metadata compaction, retention, and the installs of an extension's
//! entry.
//!
//! Derived indexes aren't in this module or this crate. `loonfs-grep` builds
//! its own segments through the runtime's public reads and snapshot calls,
//! installs its entry through [`Namespace::install_extension`], and its
//! hosts drive it.

use crate::publisher::AdmittedMaintenance;
use crate::publisher::{FoldWhen, NamespaceFold};
use crate::trace::{self, operation_span};
use crate::{
    AdvanceRetentionFloorOptions, AdvanceRetentionResponse, Error, FoldWalResponse,
    MaintainMetadataOptions, MaintenanceCancellation, MetadataMaintenanceOutcome,
    MetadataMaintenanceResponse, Namespace, ReadOnly, Result, RetentionWindow,
    SetRetentionWindowResponse, Writable,
};
use loonfs_core::control::LoadedManifest;
use loonfs_core::{
    ExtensionBasis, ExtensionBuild, ExtensionPublication, PlannedFloor, RetentionTail,
};
use loonfs_types::CommitSeq;

impl Namespace<Writable> {
    /// Runs [`Self::maintain_metadata_while_due_with_options`] with the
    /// default thresholds.
    pub async fn maintain_metadata_while_due(
        &self,
        cancellation: &MaintenanceCancellation,
    ) -> Result<MetadataMaintenanceResponse> {
        self.maintain_metadata_while_due_with_options(
            cancellation,
            &MaintainMetadataOptions::default(),
        )
        .await
    }

    /// Folds the WAL tail when a fold is due, and then runs size-tiered
    /// compaction units while a unit is due.
    ///
    /// A fold is due at `max_wal_tail_objects` WAL objects, at
    /// [`FOLD_AT_WAL_BYTES`](loonfs_core::limits::FOLD_AT_WAL_BYTES) of
    /// unfolded WAL bytes, at a quarter of the inline tail limit in inline
    /// content bytes (see
    /// [`fold_at_inline_bytes`](loonfs_core::limits::fold_at_inline_bytes)),
    /// or once the tail's oldest commit reaches the runtime's fold age (see
    /// [`RuntimeConfig::fold_age_ms`](crate::RuntimeConfig::fold_age_ms)).
    /// A unit is due when the namespace's run policy selects a window,
    /// whatever the number of rows the window lists. The checks read this
    /// session's position when it has one, and otherwise the current
    /// manifest and the tail from the store, and they claim nothing. A fold
    /// or a unit that is due runs as this session, so a session without its
    /// writer epoch claims it first (format spec, "Writer ownership"). A fold
    /// waits for a fold permit from the runtime's execution budget, and a
    /// unit that finds work waits for a compaction permit from it. The fold
    /// waits for a fold of the namespace in progress, such as the session's
    /// own, and each unit waits for a unit in progress, so the call never
    /// repeats that work.
    ///
    /// Stops when nothing is due, when `cancellation` is set, when this
    /// session is closed or its namespace deleted, after three abandoned
    /// units in a row, or after it publishes 16 compaction units. Work still
    /// due after the 16th unit waits for the next call. Each unit puts its
    /// manifest once, in its turn in the session's publication lane, and a
    /// unit whose put loses to another writer's claim returns
    /// `writer_fenced`. Setting
    /// `cancellation` ends a wait for a lock or a permit and drops a fold in
    /// progress at once, a running compaction unit stops at its build's next
    /// block, and a unit's install stops at once while it checks its outputs
    /// or waits for its turn in the publication lane. A close, a fence or the
    /// runtime's shutdown sets the session's stop, which ends the same waits
    /// and stops a running unit in the same places, but lets a fold that has
    /// its fold permit run to its end, and the call then returns the session's refusal: `writer_fenced`,
    /// `writer_session_closed` or `shutting_down`. The close and the
    /// runtime's drain wait for the call to end. A unit whose position's
    /// manifest or segments a collection deleted drops the session's
    /// position and loads it again, so a session that another writer
    /// displaced returns `writer_fenced`. A dropped call leaves what a crash would: unreferenced
    /// segments, or a manifest the runtime loads as it loads another
    /// process's. Fails with the first error. Keeps no state between
    /// calls.
    ///
    /// The response reports the compaction units the call published, and an
    /// outcome. The outcome is [`MetadataMaintenanceOutcome::CaughtUp`] when
    /// nothing is due now and nothing can become due without a new commit
    /// under `options`, based on the state this call read. A result that
    /// nothing is due is computed from the session's position and isn't
    /// confirmed against the store, so a held session with nothing due costs
    /// no request. A session that another writer displaced therefore returns
    /// that result until its next put, its next result that is confirmed (a
    /// window change, an index change or a retention advance), or its close,
    /// and the server closes an idle session after
    /// `idle_session_close_after_ms`. It is
    /// [`MetadataMaintenanceOutcome::Due`] at a work limit, after refused units,
    /// on cancellation, when a compaction unit does not finish,
    /// or while a tail waits for the fold age. When the wait for the fold
    /// age is the only work left, the response's `next_due_at_ms` is the time
    /// on the runtime's wall clock at which the tail's oldest commit reaches
    /// the fold age, its `committed_at_ms` plus
    /// [`RuntimeConfig::fold_age_ms`](crate::RuntimeConfig::fold_age_ms).
    pub async fn maintain_metadata_while_due_with_options(
        &self,
        cancellation: &MaintenanceCancellation,
        options: &MaintainMetadataOptions,
    ) -> Result<MetadataMaintenanceResponse> {
        let maintained = async {
            let admitted = self.session().admit()?;
            // Only the host's token drops a fold in progress. The session's
            // stop ends the fold's waits, and a fold that has its permit runs
            // to its end (see `AdmittedMaintenance::fold`).
            let fold = tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    return Ok(MetadataMaintenanceResponse {
                        namespace_id: self.namespace_id.clone(),
                        outcome: MetadataMaintenanceOutcome::Due,
                        compaction_units: 0,
                        skipped: Vec::new(),
                        next_due_at_ms: None,
                    });
                }
                fold = fold_when_due(&admitted, options) => fold?,
            };
            let (fold_due_at_ms, observed) = match fold {
                NamespaceFold::NotDue {
                    fold_due_at_ms,
                    observed,
                } => (fold_due_at_ms, observed),
                NamespaceFold::Folded(_) => (None, None),
            };
            let mut response = admitted.compact_namespace(observed, cancellation).await?;
            response.next_due_at_ms =
                fold_due_at_ms.filter(|_| response.outcome == MetadataMaintenanceOutcome::CaughtUp);
            if fold_due_at_ms.is_some() {
                response.outcome = MetadataMaintenanceOutcome::Due;
            }
            Ok(response)
        };
        // Boxing erases the loop's nested unit futures. Without it, a host
        // that awaits this call inside its own scheduling futures exceeds
        // rustc's type-recursion depth.
        Box::pin(trace::in_operation(
            operation_span!(self.core, "maintain_metadata_while_due", self.namespace_id),
            maintained,
        ))
        .await
    }

    /// Folds the visible WAL tail into a new manifest as this session, which
    /// claims the writer epoch first when it has none.
    ///
    /// A namespace with no unfolded tail reports
    /// [`FoldWalOutcome::AlreadyCurrent`](crate::FoldWalOutcome::AlreadyCurrent)
    /// and publishes nothing. The fold waits for a fold permit from the
    /// runtime's execution budget. This runs no compaction, and
    /// [`Self::maintain_metadata_while_due`] folds and then runs compaction
    /// units while one is due.
    ///
    /// The runtime runs one fold of a namespace at a time, so this fold waits
    /// for a fold in progress, such as the session's own, instead of folding
    /// the same tail. It starts from the session's position when the session
    /// has one, so it reads no WAL objects.
    pub async fn fold_wal(&self) -> Result<FoldWalResponse> {
        trace::in_operation(
            operation_span!(self.core, "fold_wal", self.namespace_id),
            async {
                let folded = self.session().admit()?.fold(FoldWhen::Always).await?;
                Ok(folded.folded().expect("a fold of any tail runs").response)
            },
        )
        .await
    }

    /// Runs [`Self::advance_retention_floor_with_options`] toward the folded
    /// manifest head.
    pub async fn advance_retention_floor(&self) -> Result<AdvanceRetentionResponse> {
        self.advance_retention_floor_with_options(&AdvanceRetentionFloorOptions::default())
            .await
    }

    /// Advances the namespace retention floor toward `options.target`, and
    /// records the new floor in a manifest that this session publishes.
    ///
    /// Whatever the target, the floor doesn't pass a commit dated less than
    /// the grace window ([`GC_GRACE_WINDOW_MS`](crate::GC_GRACE_WINDOW_MS))
    /// before the runtime's wall clock (format spec, "Advancing the retention
    /// floor"), and the response includes the floor that the advance reached.
    /// Advancing the floor abandons the replay history below it, and a later
    /// base compaction keeps, for each file, every revision above the floor
    /// and the newest revision at or below it, and removes the rows that an
    /// expired deletion hides. The runtime doesn't schedule an advance. The
    /// reference server's maintenance round sends one toward
    /// [`RetentionTarget::Window`](crate::RetentionTarget::Window) when the
    /// server sends operations, so a namespace without a window keeps its
    /// whole history.
    ///
    /// When the session has a position, the call plans the floor from the
    /// position, and then the session's check, the check that a strong read
    /// makes (one HEAD of the position manifest's successor and one read of
    /// the manifest boundary), confirms the position. When the check finds a
    /// newer manifest, the session settles its position and plans once more,
    /// and when another writer has claimed the namespace, the settle returns
    /// `writer_fenced`.
    /// Without a position, it plans from the current manifest's floor and
    /// head, and claims nothing to plan.
    ///
    /// A floor that moves is recorded by this session. The call takes the
    /// namespace's fold lock and a fold permit, and then checks that every
    /// segment of the manifest it planned from exists (one HEAD each), so a
    /// fold of the namespace waits for the check, and commits don't. When
    /// the session's position already has a floor at or above the target
    /// once the call has the lock, such as after another advance, the call
    /// sends no segment request and publishes nothing. Otherwise it folds the
    /// tail as an ordinary fold while commits continue, and then keeps the
    /// session's publication lane and pauses its commit queue, folds what
    /// arrived, and publishes one manifest that includes that fold and whose
    /// floor is the higher of the old floor and the target, even when
    /// nothing arrived. So commits pause only for the fold of what arrived
    /// and one manifest put, and the session's later commits are validated
    /// against the new floor. A session without its writer epoch claims it
    /// first ([Advancing the retention
    /// floor](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#101-advancing-the-retention-floor)).
    ///
    /// The manifest that the advance plans from may be replaced, and its
    /// segments collected, after the check that found it. When the advance
    /// finds a segment of the manifest it planned from missing and that
    /// manifest isn't the current one, the call drops the cached head and
    /// plans again, a session's position behind such a manifest is loaded
    /// again from the store, and the call plans from the newest manifest, up to
    /// `MAX_CONTENTION_ATTEMPTS` plans, after which it returns
    /// `store_contention`. A missing segment of the current manifest returns
    /// `namespace_corrupt`.
    ///
    /// The response's floor is the floor of the manifest that records the
    /// advance, or, when the plan leaves the floor where it is, the floor
    /// that the call planned from (without a writer position, the current
    /// manifest's floor).
    ///
    /// Whatever the target, the response's `next_due_at_ms` is the earliest
    /// time on the runtime's wall clock at which an advance toward
    /// [`RetentionTarget::Window`](crate::RetentionTarget::Window) would move
    /// the floor above the floor that the call reached, from the reads that
    /// the call makes anyway. Such an advance passes the first commit above
    /// the floor once that commit is folded and older than both the
    /// namespace's window and the grace window, so the time is that commit's
    /// `committed_at_ms` plus the longer of the two windows:
    ///
    /// - When the cutoff walk stopped at that commit, the time is exact.
    /// - When the floor is at the planned manifest's head, the first commit
    ///   above it is in the WAL tail, and the time comes from the earliest
    ///   commit of the session position's tail. It is early by as much as
    ///   the first commit is younger than the earliest one, and an advance at
    ///   that time moves nothing until a fold publishes the commit. A session
    ///   without a position reads no tail, so the time is `None` when the
    ///   floor stays, because no advance moves it before a fold, and the
    ///   runtime's clock when the advance folded the tail.
    /// - When the call didn't read the commit above the floor (a sequence
    ///   target below the head, a target at or below the floor, a floor that
    ///   another advance raised past the target, or commits that arrived
    ///   during the advance and that its folds published), the time is the
    ///   runtime's clock, so the next advance reads that commit.
    ///
    /// The time is `None` when the namespace has no window, and when the call
    /// read no commit above the floor, so nothing becomes due before a later
    /// commit is folded.
    ///
    /// The time is about an advance toward
    /// [`RetentionTarget::Window`](crate::RetentionTarget::Window), whatever
    /// this call's target was, so the caller makes that advance at the time
    /// (over HTTP, a `retention` job with `window`), not this call again. A call toward
    /// [`RetentionTarget::Head`](crate::RetentionTarget::Head) advances as
    /// far as the grace window allows, past commits that the window keeps,
    /// and a call toward a fixed [`RetentionTarget::Seq`](crate::RetentionTarget::Seq)
    /// can report a time that isn't in the future on every call. A time that
    /// isn't in the future means the window advance is due now, and when
    /// that advance moved nothing, the commit above the floor is still in the
    /// WAL tail, so the caller runs [`Self::maintain_metadata_while_due`],
    /// whose fold publishes it, before the next advance. Without a time, the
    /// caller advances again only after the namespace has new commits or a
    /// window.
    pub async fn advance_retention_floor_with_options(
        &self,
        options: &AdvanceRetentionFloorOptions,
    ) -> Result<AdvanceRetentionResponse> {
        trace::in_operation(
            operation_span!(self.core, "advance_retention_floor", self.namespace_id),
            async {
                let admitted = self.session().admit()?;
                let raised = self
                    .core
                    .run_again_after_replaced_manifest(|| {
                        self.raise_retention_floor(&admitted, options)
                    })
                    .await?;
                Ok(AdvanceRetentionResponse {
                    namespace_id: self.namespace_id.clone(),
                    retention_floor_seq: raised.retention_floor_seq,
                    next_due_at_ms: raised.next_due_at_ms,
                })
            },
        )
        .await
    }

    /// Plans the retention floor of [`Self::advance_retention_floor_with_options`],
    /// raises it through the session when it moves, and returns the floor
    /// after the advance with the time of the next advance toward the window
    /// target.
    ///
    /// The plan and the check of the planned manifest's segments read the
    /// manifest that the advance plans from. That manifest can be the
    /// session's position's, which a newer manifest may have replaced, and a
    /// collection may then have deleted its segments. A read that finds a
    /// segment missing then returns `manifest_replaced`, and the caller plans
    /// again from the newest manifest. A missing segment of the current
    /// manifest stays `namespace_corrupt`.
    async fn raise_retention_floor(
        &self,
        admitted: &AdmittedMaintenance<'_>,
        options: &AdvanceRetentionFloorOptions,
    ) -> Result<RaisedFloor> {
        let store = self.core.namespace_store(&self.namespace_id);
        let (planned, tail) = self.load_retention_manifest(admitted).await?;
        let plan = store
            .plan_retention_floor(&planned, tail, options.target)
            .await?;
        let target = match plan.floor {
            PlannedFloor::Stays(retention_floor_seq) => {
                return Ok(RaisedFloor {
                    retention_floor_seq,
                    next_due_at_ms: plan.next_advance_at_ms,
                })
            }
            PlannedFloor::Moves(target) => target,
        };
        let retention_floor_seq = admitted.advance_retention_floor(&planned, target).await?;
        let planned = planned.payload();
        // The plan didn't read the commit above the floor that the session
        // reached when another advance raised the floor past the target while
        // this one waited for the fold lock, or when the plan found no commit
        // in the position's tail and the advance's folds published commits
        // that arrived after the plan.
        let unread = retention_floor_seq != target
            || (plan.next_advance_at_ms.is_none()
                && self.last_published_seq() > Some(planned.head_seq));
        let next_due_at_ms = if unread {
            planned.retention_window_ms.map(|_| self.core.now_ms())
        } else {
            plan.next_advance_at_ms
        };
        Ok(RaisedFloor {
            retention_floor_seq,
            next_due_at_ms,
        })
    }

    /// Returns the manifest that a retention advance plans from, with the
    /// earliest commit of the WAL tail above it when the advance has read
    /// that tail: the manifest of the
    /// session's position after the check that confirms it (see
    /// [`AdmittedMaintenance::load_confirmed`]), with the position's tail, or
    /// the current manifest of a live namespace for a session without a
    /// position, whose tail the advance doesn't read.
    async fn load_retention_manifest(
        &self,
        admitted: &AdmittedMaintenance<'_>,
    ) -> Result<(LoadedManifest, RetentionTail)> {
        let store = self.core.namespace_store(&self.namespace_id);
        let newest = async {
            let manifest = store
                .load_live_basis(self.core.observation())
                .await?
                .into_manifest();
            Ok((manifest, RetentionTail::Unread))
        };
        admitted
            .load_confirmed(
                |position| {
                    let store = &store;
                    async move {
                        let tail = RetentionTail::Read {
                            oldest_commit_at_ms: position.wal_tail_oldest_commit_at_ms(),
                        };
                        let manifest = store
                            .load_publication_basis(&position)
                            .await?
                            .into_manifest();
                        Ok((manifest, tail))
                    }
                },
                newest,
            )
            .await
    }

    /// Installs `build`, an extension's build result, as this session, which
    /// claims the writer epoch first when it has none and the build's
    /// outputs pass their checks.
    ///
    /// The install sends one HEAD for each segment that the build's new
    /// entry lists with a descriptor that its starting entry doesn't list,
    /// and refuses the build
    /// when one of them is missing, has another checksum or owner than its
    /// descriptor records, or has no modification time. It then publishes
    /// the new entry as the extension's entry and changes nothing else. The
    /// publication is one of the session's lane, so it builds on the
    /// session's newest published manifest, such as the session's own fold,
    /// with one put. When that manifest has another entry than the one that
    /// the build started from, the install publishes nothing, and the
    /// session's check confirms its position before the call returns
    /// [`ExtensionPublication::Refused`]. When a manifest that another writer
    /// published is in the way, the call returns `writer_fenced`. A build
    /// planned from another namespace returns `invalid_request` before
    /// anything is claimed. A close, a fence or the runtime's shutdown ends
    /// the HEADs and the wait for the lane at once, and the call returns the
    /// session's refusal (`writer_session_closed`, `writer_fenced` or
    /// `shutting_down`). After a publication, this runtime's next read of
    /// the namespace starts from the published manifest or a newer one. See
    /// [Extensions](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#124-extensions).
    pub async fn install_extension(&self, build: ExtensionBuild) -> Result<ExtensionPublication> {
        trace::in_operation(
            operation_span!(self.core, "install_extension", self.namespace_id),
            async {
                match self.session().admit() {
                    Ok(admitted) => admitted.install_extension(build).await,
                    Err(error) => Err(error.into()),
                }
            },
        )
        .await
    }

    /// Sets the namespace's retention window as this session, which claims
    /// the writer epoch first when it has none and the window changes.
    ///
    /// `None` clears the window, and a host doesn't advance the floor of a
    /// namespace without a window on a schedule.
    ///
    /// The call publishes a manifest over the session's position that
    /// changes nothing else. If the position's manifest already has the
    /// window, it publishes nothing, and the session's check, the check that
    /// a strong read makes, confirms its position before the call returns, so
    /// a session that another writer displaced returns `writer_fenced`. A session without a
    /// position first reads the newest manifest, and when that manifest
    /// already has the window, it returns the window without a claim or a
    /// put. A session that is fenced, closed or shutting down returns its
    /// error before it sends anything.
    /// See [Advancing the retention
    /// floor](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#101-advancing-the-retention-floor).
    pub async fn set_retention_window(
        &self,
        retention_window_ms: Option<RetentionWindow>,
    ) -> Result<SetRetentionWindowResponse> {
        trace::in_operation(
            operation_span!(self.core, "set_retention_window", self.namespace_id),
            async {
                match self.session().admit() {
                    Ok(admitted) => admitted.set_retention_window(retention_window_ms).await,
                    Err(error) => Err(error.into()),
                }
            },
        )
        .await
    }
}

impl Namespace<Writable> {
    /// Loads the manifest of this session's position as the basis of an
    /// extension's change.
    ///
    /// The extension plans its change from the basis's entry, writes its
    /// segments, and then installs the change with
    /// [`Self::install_extension`], which builds on the same position, so the
    /// change and its publication start from the same manifest. The extension
    /// can return a result from the basis without a put, such as a refusal,
    /// so the session's check, the check that a strong read makes, confirms
    /// the position before the load returns, and a session that another
    /// writer displaced returns `writer_fenced`. A
    /// session without a position loads the newest manifest with a read, as
    /// a read-only handle does, and claims nothing: the publication claims
    /// the writer epoch first when there is something to publish. Returns
    /// `namespace_deleted` for a deleted namespace.
    pub async fn load_extension_basis(&self) -> Result<ExtensionBasis> {
        trace::in_operation(
            operation_span!(self.core, "load_extension_basis", self.namespace_id),
            async {
                let store = self.core.namespace_store(&self.namespace_id);
                self.session()
                    .admit()?
                    .load_confirmed(
                        |position| {
                            let store = &store;
                            async move { store.load_position_extension_basis(&position).await }
                        },
                        self.load_newest_extension_basis(),
                    )
                    .await
            },
        )
        .await
    }
}

impl Namespace<ReadOnly> {
    /// Loads the namespace's current manifest as the basis of an extension's
    /// change that a read plans. The load is a read, so it claims nothing.
    ///
    /// A change that a writer session publishes loads its basis from the
    /// session's position instead when the session has one (see
    /// [`Namespace::<Writable>::load_extension_basis`](Namespace::load_extension_basis)).
    /// Returns `namespace_deleted` for a deleted namespace.
    pub async fn load_extension_basis(&self) -> Result<ExtensionBasis> {
        trace::in_operation(
            operation_span!(self.core, "load_extension_basis", self.namespace_id),
            self.load_newest_extension_basis(),
        )
        .await
    }
}

impl<M: crate::Mode> Namespace<M> {
    /// Loads the namespace's current manifest as an extension's basis with a
    /// read permit, which claims nothing.
    async fn load_newest_extension_basis(&self) -> Result<ExtensionBasis> {
        let _permit = self.core.read_permit().await;
        loonfs_core::NamespaceReaderEngine::reader(self.core.namespace_store(&self.namespace_id))
            .load_extension_basis()
            .await
            .map_err(Error::from)
    }
}

/// The floor that a retention advance reached, and when an advance toward
/// the window target next moves it.
struct RaisedFloor {
    retention_floor_seq: CommitSeq,
    next_due_at_ms: Option<u64>,
}

/// Folds the namespace's WAL tail when a fold is due under `options`,
/// through the namespace's one fold path, as `admitted` maintenance.
async fn fold_when_due(
    admitted: &AdmittedMaintenance<'_>,
    options: &MaintainMetadataOptions,
) -> Result<NamespaceFold> {
    let when = FoldWhen::Due {
        max_wal_tail_objects: options.max_wal_tail_objects.get(),
    };
    admitted.fold(when).await
}
