//! Creates a verified snapshot of a manifest that a caller's fold published or
//! found current, or that a caller's read of the namespace's head found.

use super::record::{write_snapshot_record, SnapshotBasisVerification};
use crate::engine::{Administrator, NamespaceEngine, RuntimeReadContext};
use crate::error::CoreError;
use crate::error::Result;
use crate::namespace::boundary::KeptBoundary;
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::namespace::store::NamespaceStore;
use crate::time::OperationClock;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::{SnapshotOwner, SnapshotPayload};
use loonfs_types::{Snapshot, SnapshotId};

/// Longest accepted snapshot name. A label bound, not a durable format
/// limit.
const MAX_SNAPSHOT_NAME_CHARS: usize = 128;

/// A user snapshot whose verification the call that holds it completed.
///
/// It holds the snapshot's record, and the newest manifest with the manifest
/// boundary that the verification read after the record write (format spec,
/// "Creating and verifying a snapshot"). Only the verification makes one, so
/// a record and a manifest that another call read can't be paired.
#[derive(Clone, Debug)]
pub struct VerifiedSnapshot {
    record: SnapshotPayload,
    verified: Held<LoadedManifest>,
}

impl VerifiedSnapshot {
    /// Returns the snapshot as the API returns it.
    pub fn snapshot(&self) -> Snapshot {
        super::snapshot_summary(self.record.clone())
    }

    /// Returns the snapshot's record.
    pub fn record(&self) -> &SnapshotPayload {
        &self.record
    }

    /// Returns the newest manifest with the manifest boundary that the
    /// verification read.
    pub fn verified(&self) -> &Held<LoadedManifest> {
        &self.verified
    }
}

impl<S: ObjectStore, M> NamespaceEngine<S, M> {
    /// Creates a snapshot of `basis`, the manifest that the caller's fold of
    /// the WAL tail published or found current, with the manifest boundary
    /// that the fold read.
    ///
    /// Every call generates a fresh `SnapshotId`, and `name` is an optional
    /// label, not a key. A manifest that stopped being current before the
    /// snapshot's verification returns `store_contention`, so the caller folds and
    /// snapshots again. A snapshot with `expires_at_ms` can't be read
    /// after that time, and it stays listed until collection deletes it.
    /// `None` keeps the snapshot until it's deleted. `administrator` proves
    /// the caller administers the namespace, because snapshots are only for
    /// the administrator.
    pub async fn create_snapshot(
        &self,
        administrator: &Administrator,
        name: Option<String>,
        expires_at_ms: Option<u64>,
        basis: Held<LoadedManifest>,
    ) -> Result<Snapshot> {
        self.create_verified_snapshot_for(administrator, name, expires_at_ms, basis)
            .await
            .map(|created| created.snapshot())
    }

    /// Creates a snapshot as [`Self::create_snapshot`] does, with the same
    /// proof, and returns it as [`Self::create_verified_snapshot`] does.
    pub async fn create_verified_snapshot_for(
        &self,
        administrator: &Administrator,
        name: Option<String>,
        expires_at_ms: Option<u64>,
        basis: Held<LoadedManifest>,
    ) -> Result<VerifiedSnapshot> {
        administrator.assert_for(&self.namespace.namespace_id);
        self.create_verified_snapshot(name, expires_at_ms, basis)
            .await
    }

    /// Creates a snapshot as [`Self::create_snapshot`] does, and returns it
    /// with the newest manifest and the manifest boundary that its
    /// verification read.
    ///
    /// A merge calls this function to snapshot its fork, so the function
    /// makes no administrator check. A merge isn't only for the
    /// administrator, because it needs the subject's rights on the inodes it
    /// applies, and its snapshot keeps the fork's manifest safe from garbage
    /// collection while the merge plans and commits. The record that this
    /// call writes is a user snapshot like any other, so the merge sets an
    /// expiry on the record, and garbage collection deletes the record the
    /// grace window after it expires.
    pub async fn create_verified_snapshot(
        &self,
        name: Option<String>,
        expires_at_ms: Option<u64>,
        basis: Held<LoadedManifest>,
    ) -> Result<VerifiedSnapshot> {
        self.namespace
            .create_verified_snapshot_record(
                name,
                expires_at_ms,
                basis.manifest(),
                basis.boundary().clone(),
                &self.namespace.start_clock(),
            )
            .await
    }

    /// Creates an unnamed snapshot that expires at `expires_at_ms` of the
    /// manifest that `context` reads, without folding the WAL tail first
    /// (format spec, "Creating and verifying a snapshot"), and returns the
    /// record.
    ///
    /// The manifest comes from the segment cache or from the store. If a
    /// collection deleted the manifest before the load, or the manifest
    /// stopped being current before the snapshot's verification, the call
    /// returns `store_contention`, and the caller reads the namespace's head again
    /// and takes another snapshot.
    ///
    /// A merge calls this function to snapshot a fork that needs no fold, so
    /// the function makes no administrator check, for the reason that
    /// [`Self::create_verified_snapshot`] describes.
    pub async fn create_verified_snapshot_of_view(
        &self,
        expires_at_ms: Option<u64>,
        context: &RuntimeReadContext,
    ) -> Result<SnapshotPayload> {
        let decoded = self
            .namespace
            .load_held_manifest(
                self.namespace.context_read_basis(context).basis.manifest(),
                context.boundary().clone(),
            )
            .await?
            .ok_or_else(manifest_replaced)?;
        self.namespace
            .create_verified_snapshot_record(
                None,
                expires_at_ms,
                &decoded.manifest,
                context.boundary().clone(),
                &self.namespace.start_clock(),
            )
            .await
            .map(|created| created.record)
    }
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Creates a snapshot of `basis`'s manifest for `owner`, and returns the
    /// snapshot record with the newest manifest and the manifest boundary that
    /// the verification read (see [`Self::create_verified_snapshot_record`]).
    /// A fork snapshot is written without verification, as a fork writes
    /// its fork snapshot, and the call returns `basis`.
    #[cfg(test)]
    pub(crate) async fn create_snapshot_record(
        &self,
        owner: SnapshotOwner,
        basis: Held<LoadedManifest>,
        clock: &OperationClock,
    ) -> Result<(SnapshotPayload, Held<LoadedManifest>)> {
        let SnapshotOwner::User {
            name,
            expires_at_ms,
            deleted_at_ms,
        } = owner
        else {
            let record = self.new_snapshot_record(owner, basis.manifest(), clock);
            write_snapshot_record(&self.store, &record, clock).await?;
            return Ok((record, basis));
        };
        assert_eq!(deleted_at_ms, None, "a created snapshot isn't deleted");
        self.create_verified_snapshot_record(
            name,
            expires_at_ms,
            basis.manifest(),
            basis.boundary().clone(),
            clock,
        )
        .await
        .map(|created| (created.record, created.verified))
    }

    /// Creates a verified user snapshot of `manifest`, with the label `name`
    /// and the expiry `expires_at_ms`.
    ///
    /// `manifest` is the manifest that the caller's fold published or found
    /// current, or, for a snapshot without a fold, the manifest of the
    /// namespace's head. `kept` is the manifest boundary as the caller last
    /// read it (format spec, "Creating and verifying a snapshot"). The call
    /// returns `store_contention` when the manifest stopped being current before
    /// the snapshot's verification, so the caller can read a fresh basis and
    /// take a snapshot again. Returns the snapshot with the newest manifest
    /// and the manifest boundary that the verification read, checked at the
    /// start of `clock`. A call that fails after it starts
    /// writing the record leaves the record deleted at its key (see
    /// `delete_failed_snapshot`).
    pub(crate) async fn create_verified_snapshot_record(
        &self,
        name: Option<String>,
        expires_at_ms: Option<u64>,
        manifest: &LoadedManifest,
        kept: KeptBoundary,
        clock: &OperationClock,
    ) -> Result<VerifiedSnapshot> {
        validate_snapshot_request(name.as_deref(), expires_at_ms)?;
        let record = self.new_snapshot_record(
            SnapshotOwner::User {
                name,
                expires_at_ms,
                deleted_at_ms: None,
            },
            manifest,
            clock,
        );
        let verification = async {
            write_snapshot_record(&self.store, &record, clock).await?;
            self.verify_snapshot_basis(manifest, kept, clock.origin())
                .await
        }
        .await;
        let error = match verification {
            Ok(SnapshotBasisVerification::Verified(verified)) => {
                return Ok(VerifiedSnapshot { record, verified })
            }
            Ok(SnapshotBasisVerification::Invalid) => manifest_replaced(),
            // Only the record's write returns this error, and only when the
            // budget was spent before its first put, so a call that returns
            // it sent no put and has no record to delete. A write that sent a
            // put and then ran out of budget returns that put's store error,
            // and the cleanup below runs.
            Err(error @ CoreError::MetadataPublicationBudgetExceeded { .. }) => return Err(error),
            Err(error) => error,
        };
        self.delete_failed_snapshot(&record, clock, &error).await;
        Err(error)
    }

    /// Returns a record for `owner` of `manifest`, under a freshly generated
    /// [`SnapshotId`].
    fn new_snapshot_record(
        &self,
        owner: SnapshotOwner,
        manifest: &LoadedManifest,
        clock: &OperationClock,
    ) -> SnapshotPayload {
        let manifest = manifest.manifest();
        SnapshotPayload {
            snapshot_id: SnapshotId::generate(manifest.manifest_no),
            namespace_id: self.namespace_id.clone(),
            head_seq: manifest.head_seq,
            payload_digest: manifest.payload_digest,
            created_at_ms: clock.request_at_ms(),
            owner,
        }
    }
}

fn manifest_replaced() -> CoreError {
    CoreError::HeadMoved(
        "the snapshot's manifest stopped being current before the snapshot record was verified"
            .to_owned(),
    )
}

fn validate_snapshot_request(name: Option<&str>, expires_at_ms: Option<u64>) -> Result<()> {
    if let Some(name) = name {
        validate_snapshot_name(name)?;
    }
    if expires_at_ms == Some(0) {
        return Err(CoreError::InvalidSnapshotRequest(
            "snapshot expiry must not be zero".to_owned(),
        ));
    }
    Ok(())
}

fn validate_snapshot_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(CoreError::InvalidSnapshotRequest(
            "snapshot name must not be empty".to_owned(),
        ));
    }
    if name.chars().count() > MAX_SNAPSHOT_NAME_CHARS {
        return Err(CoreError::InvalidSnapshotRequest(format!(
            "snapshot name exceeds {MAX_SNAPSHOT_NAME_CHARS} characters"
        )));
    }
    Ok(())
}
