//! Writer acquisition through a manifest epoch and a numbered fence WAL object.

use crate::control_object::ControlObjectLoadError;
use crate::error::{CoreError, Result};
use crate::limits::MAX_CONTENTION_ATTEMPTS;
use crate::manifest::publish::{AddedSegments, ManifestPublicationOutcome};
use crate::namespace::control::{ensure_namespace_live, LoadedManifest};
use crate::namespace::held::Checked;
use crate::namespace::held::Held;
use crate::namespace::read_anchor::{ensure_stored_writer_epoch, WriterAnchor};
use crate::namespace::store::NamespaceStore;
use crate::time::OperationClock;
use crate::wal::{extend_tail, prepare_wal_object, publish_wal_object};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::WriterBlock;
use loonfs_types::format::wal::WalObjectBody;
use loonfs_types::{ManifestNo, WriterEpoch, WriterId};

/// Captures the writer identity and fencing epoch a session must retain while publishing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcquiredWriter {
    /// Stable writer label copied into the manifest's writer block.
    pub writer_id: WriterId,
    /// Fencing epoch every commit publication from this session must match.
    pub writer_epoch: WriterEpoch,
}

/// A writer epoch that a session acquired: the epoch, and the read anchor
/// whose tip is the fence and whose manifest is the claim manifest, which
/// the next unit starts from.
#[derive(Debug)]
pub struct WriterAcquisition {
    pub(crate) writer: AcquiredWriter,
    pub(crate) anchor: Box<WriterAnchor>,
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Acquires the namespace's writer epoch for `writer_id`: publishes
    /// a claim manifest with the next epoch, then writes a fence at the next WAL
    /// number (format spec, "Writer ownership").
    ///
    /// The claim builds on the manifest of the namespace's cached head when
    /// no writer has claimed the namespace at that head (see
    /// [`Self::unclaimed_head_basis`]), and otherwise on the newest manifest,
    /// which it finds from the manifest boundary. A claim is the one
    /// publication of an active namespace that builds again after a lost
    /// put: it builds its claim on the manifest that won, for at most
    /// [`MAX_CONTENTION_ATTEMPTS`] puts, after which it returns
    /// `store_contention`. A tombstone returns `namespace_deleted`. After the
    /// fence's put succeeds, the call checks that the claim manifest is still
    /// the newest (see [`Self::put_fence`]). A newer manifest with a higher
    /// writer epoch returns `writer_fenced`, and any other newer manifest
    /// returns `namespace_corrupt`.
    pub(crate) async fn acquire_writer(&self, writer_id: &WriterId) -> Result<WriterAcquisition> {
        let clock = self.start_clock();
        let acquired_at_ms = clock.request_at_ms();
        let mut basis = match self.unclaimed_head_basis().await? {
            Some(basis) => basis,
            None => self.load_current_basis(clock.origin()).await?,
        };
        for _ in 0..MAX_CONTENTION_ATTEMPTS {
            let mut payload = basis.manifest().payload().clone();
            ensure_namespace_live(&payload.namespace_id, payload.status)?;
            payload.writer_epoch = payload.writer_epoch.successor().map_err(|_| {
                CoreError::NamespaceCorrupt(format!(
                    "manifest {} records writer epoch {}, the largest writer epoch, so no writer \
                     can acquire the namespace",
                    payload.manifest_no, payload.writer_epoch
                ))
            })?;
            payload.writer = Some(WriterBlock {
                writer_id: writer_id.clone(),
                acquired_at_ms,
            });
            let acquired = AcquiredWriter {
                writer_id: writer_id.clone(),
                writer_epoch: payload.writer_epoch,
            };
            let claim = match self
                .publish_manifest_from(
                    payload,
                    AddedSegments::WrittenUnderClock,
                    &clock,
                    Some(&basis),
                )
                .await?
            {
                ManifestPublicationOutcome::Published(claim) => claim,
                ManifestPublicationOutcome::Lost(winner) => {
                    basis = winner;
                    continue;
                }
            };
            // The tail read before the fence put doesn't check the manifest,
            // because the check after the put does.
            let anchor = self
                .load_unchecked_writer_anchor(claim.clone(), &acquired)
                .await?;
            let anchor = self
                .put_fence(&acquired, claim.manifest_no(), anchor, &clock)
                .await?;
            return Ok(WriterAcquisition {
                writer: acquired,
                anchor: Box::new(anchor),
            });
        }
        Err(CoreError::contention_exhausted(
            &basis.manifest().object_key,
        ))
    }

    /// Puts a fence with `acquired`'s epoch at the tip of `anchor`, and
    /// checks after the put that manifest `claim_no`, the claim manifest, is
    /// still the newest (format spec, "Writer ownership"). Returns the writer
    /// anchor whose view includes the fence.
    ///
    /// When a manifest newer than the claim manifest exists, the call loads
    /// the newest manifest. A higher writer epoch returns `writer_fenced`,
    /// and any other epoch returns `namespace_corrupt`, whatever that
    /// manifest folds, because the claim's session publishes nothing between
    /// its claim and its fence and no other process publishes under the
    /// claim's epoch. Every put after the first checks the publication
    /// budget first, and the call returns `store_contention` when the budget
    /// or the attempts run out.
    ///
    /// A put that finds its number taken, by a commit of the writer that the
    /// claim displaced, puts the fence again at the new tip. The displaced
    /// writer's commits continue the anchor's tail, so the call reads the WAL
    /// objects above the tip, appends them to the anchor's tail and moves its
    /// head to the last of them (see [`extend_tail`]). When that read fails
    /// validation or finds nothing above the tip, the call loads the writer
    /// anchor again, which returns `writer_fenced` when another writer has
    /// claimed since (such as a writer whose fence took the number), and,
    /// after a validation failure, the corruption error when the anchor's
    /// manifest is still the newest. A store error is returned to the caller.
    ///
    /// A retry doesn't check the manifest. The check after the fence put that
    /// succeeds does, so an acquisition whose puts all lose returns the
    /// budget's error or `store_contention` whether or not another writer has
    /// claimed. A newer writer is found where it can change the outcome, by
    /// the read above the tip when its fence is in the tail, and by the check
    /// after a put that succeeds. A claim that never puts its fence has
    /// written nothing to the WAL, and once another claim is published, the
    /// displaced writer's next fold is fenced, so that writer stops and the
    /// next put succeeds.
    async fn put_fence(
        &self,
        acquired: &AcquiredWriter,
        claim_no: ManifestNo,
        anchor: WriterAnchor,
        clock: &OperationClock,
    ) -> Result<WriterAnchor> {
        let mut anchor = anchor.0;
        // Each retry that reads WAL objects above its tip moves the tip past
        // at least one object of the displaced writer, whose folds lose to
        // the claim, so that writer stops at `MAX_UNFOLDED_WAL_OBJECTS`
        // objects above the claim manifest's `folded_wal_no`, and a healthy
        // acquisition puts its fence at most `MAX_UNFOLDED_WAL_OBJECTS + 1`
        // times. The cap also stops a store that keeps refusing the put with
        // nothing new above the tip, as the publication budget does unless the
        // clock is frozen.
        for attempt in 0..=crate::limits::MAX_UNFOLDED_WAL_OBJECTS {
            let head = &anchor.read_state;
            let prepared = prepare_wal_object(head, acquired.writer_epoch, WalObjectBody::Fence)?;
            if attempt > 0 {
                clock.ensure_metadata_publication_budget(&self.namespace_id)?;
            }
            match publish_wal_object(&self.store, &prepared).await {
                Ok(()) => {}
                Err(CoreError::WalPublish(crate::wal::WalPublishError::NumberTaken)) => {
                    let tip = anchor.read_state.wal_no;
                    match extend_tail(&self.store, &mut anchor.read_state, &mut anchor.tail).await {
                        Ok(()) if anchor.read_state.wal_no > tip => continue,
                        Ok(()) | Err(ControlObjectLoadError::Codec { .. }) => {}
                        Err(error) => return Err(error.into()),
                    }
                    // The old anchor's decoded WAL tail is dropped before the
                    // next anchor's load, so the retry keeps one decoded tail
                    // in memory.
                    drop(anchor);
                    anchor = self
                        .load_writer_read_anchor(acquired, clock.observe())
                        .await?
                        .0;
                    continue;
                }
                Err(error) => return Err(error),
            }
            let put_head = head.after_wal_object(prepared.envelope().payload());
            let checked = self.check_newest(&mut anchor.held, clock.origin()).await?;
            if checked == Checked::Newest && anchor.held.manifest_no() == claim_no {
                anchor.read_state = put_head;
                anchor
                    .tail
                    .push_published(prepared.envelope().clone(), prepared.as_bytes().len());
                return Ok(WriterAnchor(anchor));
            }
            let newest = self.load_current_basis(clock.observe()).await?;
            let newest = newest.manifest().payload();
            ensure_stored_writer_epoch(newest, acquired)?;
            let wal_no = put_head.wal_no;
            if newest.manifest_no > claim_no {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "manifest {} of writer epoch {} was published after the claim manifest \
                     {claim_no} of that epoch and before the claim's fence at WAL number {wal_no}",
                    newest.manifest_no, acquired.writer_epoch
                )));
            }
            return Err(CoreError::NamespaceCorrupt(format!(
                "the check after the fence of writer epoch {} at WAL number {wal_no} found the \
                 claim manifest {claim_no} replaced, but the newest manifest is manifest {}",
                acquired.writer_epoch, newest.manifest_no
            )));
        }
        Err(CoreError::contention_exhausted(
            &anchor.current_manifest().object_key,
        ))
    }

    /// Returns the manifest of the namespace's cached head, with the manifest
    /// boundary that the head keeps, when the head is active and no writer has
    /// claimed the namespace at that head, such as the head that a create or a
    /// fork installs when it publishes the active manifest (see
    /// [`Self::publish_active_manifest`]). Returns `None` when
    /// there's no such head, or when the manifest is missing from the store
    /// and at or below the boundary.
    ///
    /// A claim raises the writer epoch above 0 and writes a writer block in
    /// the same manifest, so a head whose writer epoch is 0 is a head that no
    /// writer has claimed. A load refuses a manifest whose writer epoch is
    /// above 0 and that has no writer block (`validate_manifest`).
    ///
    /// A claim builds on this manifest without a request first. If another
    /// process published past the manifest, the claim's put is lost and the
    /// claim builds on the manifest that won (see [`Self::acquire_writer`]).
    async fn unclaimed_head_basis(&self) -> Result<Option<Held<LoadedManifest>>> {
        let Some(head) = self.head_and_wal_tail_cache.get_head(&self.namespace_id) else {
            return Ok(None);
        };
        let state = &head.read_basis().head;
        if state.writer_epoch > WriterEpoch(0) || !state.status.is_active() {
            return Ok(None);
        }
        let decoded = self
            .load_held_manifest(
                head.read_basis().basis.manifest(),
                head.basis().boundary().clone(),
            )
            .await?;
        Ok(decoded.map(|decoded| head.basis().decoded(decoded.manifest)))
    }
}
