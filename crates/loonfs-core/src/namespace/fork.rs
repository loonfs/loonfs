//! Forks a namespace from a snapshot of it: the fork publishes its manifest 1
//! with the status `initializing`, built from the snapshot's manifest, writes
//! its fork point snapshot, its member entry, and its fork snapshot on the
//! source, and then publishes its active manifest. A fork of the source's
//! head into a free target is built from a snapshot of the head that the
//! caller takes first. A later fork call with the same request finishes a
//! fork that stopped before its active manifest while the snapshot that
//! manifest 1 records lives, and never finishes a fork that older code made
//! by folding the source's WAL tail into it. No segment or content object of the source is copied.

use crate::engine::{Administrator, NamespaceEngine, RuntimeReadContext, Writable};
use crate::error::{CoreError, Result};
use crate::manifest::load_namespace_manifest_envelope;
use crate::manifest::publish::ExistingNamespace;
use crate::merge::merge_start;
use crate::namespace::control::LoadedManifest;
use crate::namespace::control::NewestManifest;
use crate::namespace::held::Held;
use crate::namespace::state::NamespaceReadState;
use crate::namespace::store::NamespaceStore;
use crate::snapshot::record::write_snapshot_record;
use crate::snapshot::{ensure_live, ensure_record_live, VerifiedSnapshot};
use crate::time::{Observation, OperationClock};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::{ForkBasis, RebasedFrom, SnapshotOwner, SnapshotPayload};
use loonfs_types::format::manifest::NamespaceManifestPayload;
use loonfs_types::{CommitSeq, ManifestNo, NamespaceId, NamespaceMetadata, SnapshotId};
use std::sync::Arc;

/// The fork whose commits a rebase replays into the new fork that it
/// creates, and the sequence of the forked namespace that the fork was made
/// at.
#[derive(Clone, Copy)]
struct Rebase<'a> {
    source_namespace_id: &'a NamespaceId,
    fork_point_seq: CommitSeq,
}

/// A fork of a namespace's head, with the state that the caller found at the
/// fork's target.
///
/// A free target comes with the snapshot of the head that the fork is built
/// from, and an initializing target's manifest 1 records the snapshot that
/// the fork finishes from.
#[allow(
    clippy::large_enum_variant,
    reason = "one value per fork call: indirection would buy an allocation and save nothing"
)]
#[derive(Debug)]
pub enum ForkHead {
    /// A fork into `target` from `snapshot`, a snapshot of the head that the
    /// caller took and verified (see
    /// [`NamespaceEngine::create_verified_snapshot`]).
    ///
    /// The caller guarantees that `snapshot` is a temporary snapshot that it
    /// took for this fork, expiring `OPERATION_SNAPSHOT_TTL_MS` after a time
    /// no later than its creation: the fork's protection from a collection
    /// assumes that lifetime, and the call reads neither the snapshot's
    /// record nor its manifest again before it writes manifest 1. The runtime
    /// is the only caller. The fork panics before its first write when
    /// `snapshot` is a snapshot of another namespace.
    Start {
        target: FreeTarget,
        snapshot: VerifiedSnapshot,
    },
    /// The fork into `target` that an earlier call started, finished from
    /// the snapshot that its manifest 1 records, so the caller takes no
    /// snapshot.
    Finish(InitializingTarget),
}

/// A fork call's request: a fork of this namespace's head, which a rebase's
/// new fork makes with `rebase`, or a fork of the unexpired user snapshot
/// `snapshot_id` of this namespace.
enum ForkRequest<'a> {
    Head {
        head: &'a ForkHead,
        rebase: Option<Rebase<'a>>,
    },
    Snapshot {
        target: &'a ForkTarget,
        snapshot_id: &'a SnapshotId,
    },
}

impl<'a> ForkRequest<'a> {
    fn rebase(&self) -> Option<Rebase<'a>> {
        match self {
            Self::Head { rebase, .. } => *rebase,
            Self::Snapshot { .. } => None,
        }
    }

    /// Returns the target's ID, and for a free target, the snapshot that the
    /// new fork is built from. An initializing target has no such snapshot,
    /// because the call finishes the fork from the one that manifest 1
    /// records.
    fn target(&self) -> (&'a NamespaceId, Option<BuiltFrom<'a>>) {
        match *self {
            Self::Head {
                head: ForkHead::Start { target, snapshot },
                ..
            } => (&target.0, Some(BuiltFrom::Head(snapshot))),
            Self::Head {
                head: ForkHead::Finish(target),
                ..
            }
            | Self::Snapshot {
                target: ForkTarget::Initializing(target),
                ..
            } => (&target.0, None),
            Self::Snapshot {
                target: ForkTarget::Free(target),
                snapshot_id,
            } => (&target.0, Some(BuiltFrom::Snapshot(snapshot_id))),
        }
    }
}

/// The namespace ID that a fork creates, and the state that the fork found
/// at that ID before its first write
/// ([design note](https://github.com/loonfs/loonfs/blob/main/docs/design/namespace-creation.md#forking-a-namespace)).
///
/// A caller finds the target once with
/// [`NamespaceEngine::find_fork_target`], before it reads the source, and
/// passes it to the fork. If another call creates the target after the caller
/// found it, the fork's manifest 1 put fails, and the fork then finds the
/// target again. A fork that finishes an initializing target finds the target
/// again after its publication budget starts, because the budget that protects
/// its fork snapshot has to start before the fork reads the target.
#[derive(Clone, Debug)]
pub enum ForkTarget {
    /// The ID had no manifest when the caller found it.
    Free(FreeTarget),
    /// The ID's newest manifest was initializing when the caller found it.
    Initializing(InitializingTarget),
}

/// A fork's target that had no manifest when the caller found it.
#[derive(Clone, Debug)]
pub struct FreeTarget(NamespaceId);

/// A fork's target whose newest manifest was initializing when the caller
/// found it.
#[derive(Clone, Debug)]
pub struct InitializingTarget(NamespaceId);

/// The snapshot that a new fork is built from.
enum BuiltFrom<'a> {
    /// A snapshot of the head that the caller took and verified.
    Head(&'a VerifiedSnapshot),
    /// An unexpired user snapshot.
    Snapshot(&'a SnapshotId),
}

/// A fork whose manifest 1 this call published.
struct StartedFork {
    manifest_1: Held<LoadedManifest>,
    /// The source's newest manifest as the call read it.
    source: Held<LoadedManifest>,
}

impl<S: ObjectStore> NamespaceEngine<S, Writable> {
    /// Finds the newest manifest of `new_namespace_id` for a fork of this
    /// namespace, the first step of a fork.
    ///
    /// Returns `namespace_exists` for an active namespace, and
    /// `namespace_deleted` for a tombstone or a retired ID, so a caller that
    /// finds the target first reads nothing of the source for a taken ID.
    /// For an initializing namespace, whose earlier fork stopped before its
    /// active manifest, it returns a target that the fork finishes.
    pub async fn find_fork_target(&self, new_namespace_id: &NamespaceId) -> Result<ForkTarget> {
        let target = self.namespace.with_namespace(new_namespace_id.clone());
        let observed = Observation::now(Arc::clone(&self.namespace.timer));
        let id = new_namespace_id.clone();
        match target.find_existing_namespace(observed).await? {
            None => Ok(ForkTarget::Free(FreeTarget(id))),
            Some(ExistingNamespace::Initializing(_)) => {
                Ok(ForkTarget::Initializing(InitializingTarget(id)))
            }
            Some(ExistingNamespace::Active) => Err(CoreError::NamespaceExists { namespace_id: id }),
        }
    }

    /// Creates a new namespace at this namespace's head, as `head` says: into
    /// a free target from a snapshot of the head that the caller took and
    /// verified, or into an initializing target from the snapshot that the
    /// target's manifest 1 records.
    ///
    /// The fork shares immutable file bytes but gets its own metadata
    /// history, and this namespace publishes nothing. Returns the target's
    /// state after its active manifest. `administrator` proves the caller
    /// administers this namespace, because forking it is only for the
    /// administrator.
    pub async fn fork_namespace(
        &self,
        administrator: &Administrator,
        head: ForkHead,
        actor_id: &loonfs_types::ActorId,
    ) -> Result<NamespaceMetadata> {
        administrator.assert_for(&self.namespace.namespace_id);
        let request = ForkRequest::Head {
            head: &head,
            rebase: None,
        };
        self.install_fork(request, actor_id).await
    }

    /// Creates a new namespace at the unexpired snapshot `snapshot_id`, as
    /// [`Self::fork_namespace`] does at the head, with the same proof.
    pub async fn fork_namespace_at_snapshot(
        &self,
        administrator: &Administrator,
        target: ForkTarget,
        actor_id: &loonfs_types::ActorId,
        snapshot_id: &SnapshotId,
    ) -> Result<NamespaceMetadata> {
        administrator.assert_for(&self.namespace.namespace_id);
        let request = ForkRequest::Snapshot {
            target: &target,
            snapshot_id,
        };
        self.install_fork(request, actor_id).await
    }

    /// Creates a new namespace at this namespace's head for a rebase of
    /// `source_namespace_id`, a fork of this namespace made at
    /// `fork_point_seq`, as [`Self::fork_namespace`] does
    /// ([design note](https://github.com/loonfs/loonfs/blob/main/docs/design/merge.md#rebasing)).
    ///
    /// The new fork's fork basis records `rebased_from`, with the fork
    /// sequence that the fork's next merge into this namespace would start
    /// after, read from the manifest of the snapshot of the head that the new
    /// fork starts from. A fork point below the retention floor of that
    /// manifest returns `below_retention_floor`, and the call then creates no
    /// namespace. It takes the proof and the head that
    /// [`Self::fork_namespace`] takes.
    pub async fn fork_namespace_for_rebase(
        &self,
        administrator: &Administrator,
        head: ForkHead,
        actor_id: &loonfs_types::ActorId,
        source_namespace_id: &NamespaceId,
        fork_point_seq: CommitSeq,
    ) -> Result<NamespaceMetadata> {
        administrator.assert_for(&self.namespace.namespace_id);
        let rebase = Rebase {
            source_namespace_id,
            fork_point_seq,
        };
        let request = ForkRequest::Head {
            head: &head,
            rebase: Some(rebase),
        };
        self.install_fork(request, actor_id).await
    }

    /// Forks this namespace as `request` says, or finishes a fork into the
    /// request's target that stopped before its active manifest
    /// ([format spec](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#92-forking-a-namespace)).
    ///
    /// 1. The caller finds the newest manifest of the target's ID with
    ///    [`Self::find_fork_target`], which returns `namespace_exists` for an
    ///    active namespace, and `namespace_deleted` for a tombstone or a
    ///    retired ID. For an initializing namespace, the call finds the
    ///    target's newest manifest again after its publication budget starts,
    ///    and finishes the fork (see [`Self::finish_initializing_fork`]).
    /// 2. Takes the snapshot that the fork is built from: the user snapshot
    ///    that `at` identifies, or the snapshot of this namespace's head that
    ///    the caller took, which has to be unexpired when the call's clock
    ///    starts. The fork point is the snapshot's head.
    /// 3. For a rebase, checks the fork point against the retention floor of
    ///    the snapshot's manifest.
    /// 4. Publishes manifest 1 with the status `initializing`, whose fork
    ///    basis records the fork point, the snapshot of step 2, and generated
    ///    IDs for the fork snapshot and the fork point snapshot. When another
    ///    call's manifest 1 put succeeded first, the call finds the target
    ///    again and continues as step 1 describes.
    /// 5. Writes the fork point snapshot on manifest 1, the fork's member
    ///    entry, and the fork snapshot on this namespace, checks this
    ///    namespace and the snapshot of step 2, and publishes the active
    ///    manifest (see [`Self::finish_fork`]).
    ///
    /// The source's collection keeps every fork snapshot, the target's
    /// collection keeps its fork point snapshot, and the target's retirement
    /// deletes both. The call never deletes a snapshot.
    async fn install_fork(
        &self,
        request: ForkRequest<'_>,
        actor_id: &loonfs_types::ActorId,
    ) -> Result<NamespaceMetadata> {
        let clock = self.namespace.start_clock();
        let (new_namespace_id, built_from) = request.target();
        let target_store = self.namespace.with_namespace(new_namespace_id.clone());
        let newest = match built_from {
            None => load_initializing_target(&target_store, &clock).await?,
            Some(built_from) => match self
                .publish_fork_manifest_1(
                    &target_store,
                    actor_id,
                    built_from,
                    request.rebase(),
                    &clock,
                )
                .await
            {
                Ok(started) => {
                    return self
                        .finish_fork(&target_store, started.manifest_1, started.source, &clock)
                        .await;
                }
                Err(CoreError::NamespaceExists { .. }) => {
                    load_initializing_target(&target_store, &clock).await?
                }
                Err(error) => return Err(error),
            },
        };
        self.finish_initializing_fork(&target_store, newest, &request, &clock)
            .await
    }

    /// Finishes the fork into `target`, whose newest manifest `newest` is
    /// initializing, from the step after that manifest
    /// ([format spec](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#finishing-an-initializing-namespace)).
    ///
    /// The call returns `namespace_exists` when the fork basis doesn't match
    /// the request, or when the fork point is above the head of the source
    /// manifest that the fork basis records, as in a fork from older code
    /// that stopped before its active manifest, which is deleted and forked
    /// again. It then checks that this namespace is active and that the
    /// snapshot that the fork was built from hasn't ended, and returns
    /// `namespace_deleted` or `snapshot_not_found` otherwise. It writes
    /// nothing in each of these cases. So a half-made fork can be finished
    /// while the snapshot that its manifest 1 records lives.
    async fn finish_initializing_fork(
        &self,
        target: &NamespaceStore<&S>,
        newest: Held<LoadedManifest>,
        request: &ForkRequest<'_>,
        clock: &OperationClock,
    ) -> Result<NamespaceMetadata> {
        let fork_basis = self.ensure_fork_request_matches(newest.manifest().payload(), request)?;
        if fork_basis.fork_point_seq > fork_basis.manifest.head_seq {
            return Err(CoreError::NamespaceExists {
                namespace_id: target.namespace_id().clone(),
            });
        }
        let forked_from_snapshot_id = fork_basis.forked_from_snapshot_id.clone();
        let source = self.namespace.load_current_basis(clock.origin()).await?;
        // The call that wrote manifest 1 found the snapshot of step 2 live
        // after it started, and the budget of the fork snapshot write runs
        // from that observation. This call made no such observation, so it
        // checks that this namespace is active and reads the snapshot before
        // its writes.
        self.namespace
            .load_snapshot_fork_basis(&forked_from_snapshot_id, &source, clock)
            .await?;
        self.finish_fork(target, newest, source, clock).await
    }

    /// Writes the fork point snapshot on `newest`, the fork's manifest 1, the
    /// member entry, and the fork snapshot on this namespace that `newest`
    /// records, and publishes the active manifest. `source` is a manifest of
    /// this namespace that the call read, from which the checks after the
    /// fork snapshot start.
    ///
    /// When another call already made the fork active, the function returns
    /// the state of the active manifest that this call found, and installs
    /// no cached head (see
    /// [`NamespaceStore::publish_active_manifest`]).
    async fn finish_fork(
        &self,
        target: &NamespaceStore<&S>,
        newest: Held<LoadedManifest>,
        source: Held<LoadedManifest>,
        clock: &OperationClock,
    ) -> Result<NamespaceMetadata> {
        let payload = newest.manifest().payload();
        target.write_fork_point_snapshot(&newest, clock).await?;
        target.write_member_entry(&payload.pool_id, clock).await?;
        if let Err(error) = self.write_fork_snapshot(payload, source, clock).await {
            // Another call that finished the fork may have used the same fork
            // snapshot, so the call deletes nothing.
            return match target.find_newest_manifest(clock.origin()).await {
                Ok(NewestManifest::Manifest(current))
                    if current.manifest().payload().status.is_active() =>
                {
                    crate::namespace::status::created_namespace(current.manifest().payload())
                }
                _ => Err(error),
            };
        }
        let active = target.publish_active_manifest(newest, clock).await?;
        crate::namespace::status::created_namespace(active.manifest().payload())
    }

    /// Takes the snapshot that a new fork is built from, and publishes the
    /// fork's manifest 1 (steps 2 to 4 of [`Self::install_fork`]).
    ///
    /// Returns manifest 1 and this namespace's newest manifest as the call
    /// read it, or `namespace_exists` when another call's manifest 1 won the
    /// put.
    async fn publish_fork_manifest_1(
        &self,
        target: &NamespaceStore<&S>,
        actor_id: &loonfs_types::ActorId,
        built_from: BuiltFrom<'_>,
        rebase: Option<Rebase<'_>>,
        clock: &OperationClock,
    ) -> Result<StartedFork> {
        let (built_from, source) = match built_from {
            BuiltFrom::Head(created) => {
                assert_eq!(
                    created.record().namespace_id,
                    self.namespace.namespace_id,
                    "a fork of a namespace's head is built from a snapshot of that namespace"
                );
                // The fork snapshot's budget runs from the clock's start, so
                // the check that the snapshot of the head is unexpired at
                // that start keeps the fork snapshot's write within the
                // snapshot's lifetime and the budget of its creation, as a
                // read of the record does for a user snapshot.
                ensure_record_live(created.record(), clock.now_ms())?;
                (created.record().clone(), created.verified().clone())
            }
            BuiltFrom::Snapshot(snapshot_id) => {
                let source = self.namespace.load_current_basis(clock.origin()).await?;
                let built_from = self
                    .namespace
                    .load_snapshot_fork_basis(snapshot_id, &source, clock)
                    .await?;
                (built_from, source)
            }
        };
        let rebased_from = match rebase {
            Some(rebase) => Some(self.rebased_from(&source, rebase).await?),
            None => None,
        };
        // A fork of the head, or of a user snapshot of the newest manifest,
        // copies the manifest that the call holds. A fork of an older user
        // snapshot reads the snapshot's manifest.
        let source_manifest =
            if source.manifest().payload().manifest_no == built_from.snapshot_id.manifest_no() {
                source.manifest().envelope().clone()
            } else {
                Arc::new(
                    load_namespace_manifest_envelope(
                        &self.namespace.store,
                        &self.namespace.namespace_id,
                        &built_from.snapshot_id.manifest_no(),
                    )
                    .await?,
                )
            };
        crate::manifest::ensure_manifest_reference_matches(
            "snapshot",
            &built_from.manifest(),
            &source_manifest,
        )?;
        let fork_basis = ForkBasis {
            manifest: built_from.manifest(),
            fork_point_seq: built_from.head_seq,
            source_snapshot_id: SnapshotId::generate(built_from.snapshot_id.manifest_no()),
            forked_from_snapshot_id: built_from.snapshot_id.clone(),
            fork_point_snapshot_id: SnapshotId::generate(ManifestNo(1)),
            rebased_from,
        };
        let manifest_1 = NamespaceManifestPayload::initial_fork(
            target.namespace_id.clone(),
            clock.request_at_ms(),
            actor_id.clone(),
            fork_basis,
            source_manifest.payload(),
        );
        let manifest_1 = target.publish_first_manifest(manifest_1, clock).await?;
        Ok(StartedFork { manifest_1, source })
    }

    /// Returns the `rebased_from` of a rebase's new fork that starts from
    /// `source`, the manifest of the snapshot that the new fork is built
    /// from, with the fork sequence that the next merge of `rebase`'s fork
    /// into this namespace starts after (see [`merge_start`]), or
    /// `below_retention_floor` when the fork point is below the retention
    /// floor of `source`, or `invalid_request` when a rebase's new fork
    /// already merged the fork's work into this namespace.
    ///
    /// The new fork's state at its fork point is `source`, so the floor check
    /// and the merge index read describe exactly the history that the new
    /// fork inherits.
    async fn rebased_from(
        &self,
        source: &Held<LoadedManifest>,
        rebase: Rebase<'_>,
    ) -> Result<RebasedFrom> {
        let head = source.with_head(NamespaceReadState::from(source.manifest().payload()));
        let view = self
            .namespace
            .load_metadata_view(&RuntimeReadContext::new(&head, None)?)
            .await?;
        let resume_after_seq = merge_start(
            &view.metadata_view(),
            view.head(),
            rebase.source_namespace_id,
            rebase.fork_point_seq,
        )
        .await??
        .after_seq;
        Ok(RebasedFrom {
            source_namespace_id: rebase.source_namespace_id.clone(),
            resume_after_seq,
        })
    }

    /// Checks that `manifest`, the newest manifest of an initializing
    /// namespace, is a fork that a call with this request finishes, and
    /// returns its fork basis, or `namespace_exists` otherwise.
    ///
    /// The request matches when the manifest records this namespace as the
    /// source, the snapshot that `request` identifies (any snapshot for a fork of
    /// the head), and the same rebased fork. The creator and the creation
    /// time aren't compared.
    fn ensure_fork_request_matches<'m>(
        &self,
        manifest: &'m NamespaceManifestPayload,
        request: &ForkRequest<'_>,
    ) -> Result<&'m ForkBasis> {
        let fork_basis = manifest.fork_basis.as_ref().filter(|fork_basis| {
            let same_snapshot = match request {
                ForkRequest::Head { .. } => true,
                ForkRequest::Snapshot { snapshot_id, .. } => {
                    fork_basis.forked_from_snapshot_id == **snapshot_id
                }
            };
            let rebased_fork = fork_basis
                .rebased_from
                .as_ref()
                .map(|rebased_from| &rebased_from.source_namespace_id);
            fork_basis.manifest.owner_namespace_id == self.namespace.namespace_id
                && same_snapshot
                && rebased_fork == request.rebase().map(|rebase| rebase.source_namespace_id)
        });
        fork_basis.ok_or_else(|| CoreError::NamespaceExists {
            namespace_id: manifest.namespace_id.clone(),
        })
    }

    /// Writes the fork snapshot on this namespace that `fork`, a fork's
    /// manifest, records, and then checks that this namespace is active and
    /// that the snapshot the fork was built from hasn't ended.
    ///
    /// The write checks the call's publication budget first, as a manifest
    /// put does, so the fork snapshot is written while the record of the
    /// snapshot the fork was built from still keeps the source manifest: that
    /// record is deleted no earlier than the grace window after the snapshot
    /// ends, and the grace window is at least the publication completion
    /// bound. A call that stalled past its budget writes nothing.
    ///
    /// The check finds this namespace's newest manifest from `source`, the
    /// manifest that the call holds, with a HEAD request for the successor
    /// and a read of the manifest boundary (see
    /// [`NamespaceStore::find_current_above`]). A fork snapshot that another
    /// call wrote counts as written.
    async fn write_fork_snapshot(
        &self,
        fork: &NamespaceManifestPayload,
        source: Held<LoadedManifest>,
        clock: &OperationClock,
    ) -> Result<()> {
        let fork_basis = fork
            .fork_basis
            .as_ref()
            .expect("a fork's manifest records its fork basis");
        write_snapshot_record(
            &self.namespace.store,
            &SnapshotPayload {
                snapshot_id: fork_basis.source_snapshot_id.clone(),
                namespace_id: self.namespace.namespace_id.clone(),
                head_seq: fork_basis.manifest.head_seq,
                payload_digest: fork_basis.manifest.payload_digest.clone(),
                created_at_ms: clock.request_at_ms(),
                owner: SnapshotOwner::Fork {
                    target_namespace_id: fork.namespace_id.clone(),
                },
            },
            clock,
        )
        .await?;
        let source = self
            .namespace
            .find_current_above(source.manifest(), source.boundary().clone(), clock.origin())
            .await?;
        self.namespace
            .load_snapshot_fork_basis(&fork_basis.forked_from_snapshot_id, &source, clock)
            .await?;
        Ok(())
    }
}

/// Loads the newest manifest of `target`, and returns that manifest while the
/// target is still initializing. A fork calls this when its caller found the
/// target initializing, or when another call's manifest 1 put succeeded before
/// the fork's put.
///
/// Returns `namespace_exists` for an active namespace, and
/// `namespace_deleted` for a tombstone or a retired ID.
async fn load_initializing_target<S: ObjectStore>(
    target: &NamespaceStore<S>,
    clock: &OperationClock,
) -> Result<Held<LoadedManifest>> {
    match target.find_existing_namespace(clock.origin()).await? {
        Some(ExistingNamespace::Initializing(newest)) => Ok(newest),
        Some(ExistingNamespace::Active) => Err(CoreError::NamespaceExists {
            namespace_id: target.namespace_id().clone(),
        }),
        None => Err(CoreError::NamespaceCorrupt(format!(
            "namespace `{}` has no manifest after a call found its manifest 1",
            target.namespace_id()
        ))),
    }
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Writes the fork point snapshot on `newest`, this namespace's manifest
    /// at its fork point, with the ID that its fork basis records and this
    /// namespace as the target. A fork point snapshot that another call wrote
    /// counts as written.
    ///
    /// The write checks the call's publication budget first, as the fork
    /// snapshot's write does, so a call that stalled past its budget writes
    /// nothing. Within the budget, a manifest that this call published can't
    /// have been deleted: a collection deletes a manifest of an initializing
    /// namespace only after a tombstone replaced it and the manifest is older
    /// than the grace window, and the grace window is longer than the budget.
    /// A call that finishes a fork can find a manifest that's already that
    /// old, and write this snapshot on a manifest that a delete and a
    /// collection removed during the call. The namespace is deleted then, and
    /// its collection leaves the snapshot to retirement
    /// (`NamespaceRoots::missing_manifest` in `gc/roots.rs`).
    pub(crate) async fn write_fork_point_snapshot(
        &self,
        newest: &Held<LoadedManifest>,
        clock: &OperationClock,
    ) -> Result<()> {
        let payload = newest.manifest().payload();
        let fork_basis = payload
            .fork_basis
            .as_ref()
            .expect("a fork's manifest records its fork basis");
        // Every fork that a call finishes records its fork point snapshot on
        // manifest 1, its newest manifest: a call refuses the forks from
        // older code that record it on manifest 2 before it writes.
        if fork_basis.fork_point_snapshot_id.manifest_no() != payload.manifest_no {
            return Err(CoreError::NamespaceCorrupt(format!(
                "the fork point snapshot of fork `{}` isn't on its manifest {}",
                self.namespace_id, payload.manifest_no
            )));
        }
        let manifest = newest.manifest().manifest();
        write_snapshot_record(
            &self.store,
            &SnapshotPayload {
                snapshot_id: fork_basis.fork_point_snapshot_id.clone(),
                namespace_id: self.namespace_id.clone(),
                head_seq: manifest.head_seq,
                payload_digest: manifest.payload_digest,
                created_at_ms: clock.request_at_ms(),
                owner: SnapshotOwner::Fork {
                    target_namespace_id: self.namespace_id.clone(),
                },
            },
            clock,
        )
        .await?;
        Ok(())
    }

    /// Loads the unexpired snapshot `snapshot_id` of this namespace, and
    /// checks that `source`, a manifest of this namespace that the caller
    /// read, is live. The caller decides when to read `source` again.
    async fn load_snapshot_fork_basis(
        &self,
        snapshot_id: &SnapshotId,
        source: &Held<LoadedManifest>,
        clock: &OperationClock,
    ) -> Result<SnapshotPayload> {
        let source = source.manifest().payload();
        crate::namespace::control::ensure_namespace_live(&source.namespace_id, source.status)?;
        let snapshot = self.load_user_snapshot(snapshot_id).await?;
        Ok(ensure_live(snapshot, clock.now_ms())?.state)
    }
}
