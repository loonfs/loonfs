//! Reads numbered WAL objects: one at a time after a position, or a bounded tail between two heads.

use super::frame::ReplayedWalTail;
use super::replay::{project_validated_wal_tail, validate_wal_object_for_replay};
use super::wal_object_key;
use super::{
    ValidatedWalObject, ValidatedWalTail, WalObjectError, WalTailLoadError, WalTailLoadRequest,
};
use crate::error::MetadataProjectionLoadError;
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::metadata::MetadataState;
use crate::namespace::state::NamespaceReadState;
use futures::{stream, StreamExt};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::wal::{decode_wal_object_envelope_zstd, WalObjectEnvelope};
use loonfs_types::{CommitSeq, NamespaceId, WalNo, WriterEpoch};
use std::sync::Arc;

// Missing and malformed objects still need their numbered key in caller diagnostics.
pub(super) struct LoadedWalObject {
    pub(super) object_key: String,
    pub(super) envelope: Result<Option<StoredWalEnvelope>, WalTailLoadError>,
}

/// A decoded WAL object with its size in the store.
pub(super) struct StoredWalEnvelope {
    pub(super) envelope: Arc<WalObjectEnvelope>,
    pub(super) stored_bytes: usize,
}

/// Loads the WAL object at `wal_no`, if it exists, and checks that it
/// decodes and matches the number and namespace of its key.
pub(super) async fn load_wal_object<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    wal_no: WalNo,
) -> LoadedWalObject {
    let object_key = wal_object_key(namespace_id, &wal_no);
    let envelope = async {
        let Some(bytes) =
            store
                .get(&object_key, None)
                .await
                .map_err(|error| WalTailLoadError::ReadWal {
                    object_key: object_key.clone(),
                    message: error.public_message().into_owned(),
                    kind: error.kind(),
                })?
        else {
            return Ok(None);
        };
        let envelope =
            decode_wal_object_envelope_zstd(&bytes).map_err(|error| WalTailLoadError::Replay {
                object_key: object_key.clone(),
                error: WalObjectError::Codec {
                    object_key: object_key.clone(),
                    message: error.to_string(),
                },
            })?;
        if envelope.payload().wal_no != wal_no {
            return Err(WalTailLoadError::NumberMismatch {
                object_key: object_key.clone(),
            });
        }
        if envelope.payload().namespace_id != *namespace_id {
            return Err(WalTailLoadError::Replay {
                object_key: object_key.clone(),
                error: WalObjectError::NamespaceMismatch {
                    expected: namespace_id.clone(),
                    actual: envelope.payload().namespace_id.clone(),
                },
            });
        }
        Ok(Some(StoredWalEnvelope {
            envelope: Arc::new(envelope),
            stored_bytes: bytes.len(),
        }))
    }
    .await;
    LoadedWalObject {
        object_key,
        envelope,
    }
}

/// Reads consecutive numbered objects after a position, each validated as
/// the contiguous successor of the one before.
pub(super) struct WalWalk<'a> {
    namespace_id: &'a NamespaceId,
    wal_no: WalNo,
    seq: CommitSeq,
    epoch: WriterEpoch,
    epoch_bound: WriterEpoch,
}

impl<'a> WalWalk<'a> {
    /// Reads until the first absent number.
    pub(super) fn after(
        namespace_id: &'a NamespaceId,
        wal_no: WalNo,
        seq: CommitSeq,
        epoch_bound: WriterEpoch,
    ) -> Self {
        Self {
            namespace_id,
            wal_no,
            seq,
            epoch: WriterEpoch(0),
            epoch_bound,
        }
    }

    /// Returns a walk in the state that the walk that validated `tail` had
    /// after its last object, with the writer epoch of `head` as the bound.
    pub(super) fn after_tail(
        namespace_id: &'a NamespaceId,
        head: &NamespaceReadState,
        tail: &ValidatedWalTail,
    ) -> Self {
        Self {
            epoch: tail.objects().last().map_or(WriterEpoch(0), |object| {
                object.envelope().payload().writer_epoch
            }),
            ..Self::after(namespace_id, head.wal_no, head.seq, head.writer_epoch)
        }
    }

    pub(super) fn seq(&self) -> CommitSeq {
        self.seq
    }

    pub(super) fn object_key(&self) -> String {
        wal_object_key(self.namespace_id, &self.wal_no)
    }

    pub(super) fn validate(
        &mut self,
        object_key: String,
        stored: StoredWalEnvelope,
    ) -> Result<ValidatedWalObject, WalTailLoadError> {
        self.validate_envelope(&object_key, &stored.envelope)?;
        Ok(ValidatedWalObject::new(
            object_key,
            stored.envelope,
            stored.stored_bytes,
        ))
    }

    /// Validates `object`, which a walk above an earlier manifest validated,
    /// as the next object of this walk.
    pub(super) fn validate_again(
        &mut self,
        object: &ValidatedWalObject,
    ) -> Result<(), WalTailLoadError> {
        self.validate_envelope(object.object_key(), object.envelope())
    }

    fn validate_envelope(
        &mut self,
        object_key: &str,
        envelope: &WalObjectEnvelope,
    ) -> Result<(), WalTailLoadError> {
        let payload = envelope.payload();
        if payload.writer_epoch < self.epoch || payload.writer_epoch > self.epoch_bound {
            return Err(WalTailLoadError::Replay {
                object_key: object_key.to_owned(),
                error: WalObjectError::WriterEpochMismatch {
                    expected_max: self.epoch_bound,
                    actual: payload.writer_epoch,
                },
            });
        }
        validate_wal_object_for_replay(self.seq, envelope).map_err(|error| {
            WalTailLoadError::Replay {
                object_key: object_key.to_owned(),
                error,
            }
        })?;
        self.wal_no = payload.wal_no;
        self.seq = payload.head_seq;
        self.epoch = payload.writer_epoch;
        Ok(())
    }
}

pub(super) async fn load_wal_tail<S: ObjectStore + ?Sized>(
    store: &S,
    request: WalTailLoadRequest<'_>,
) -> Result<ValidatedWalTail, WalTailLoadError> {
    let mut walk = WalWalk::after(
        request.namespace_id,
        request.base_wal_no,
        request.base_seq,
        request.writer_epoch,
    );
    let mut loaded = stream::iter(request.base_wal_no.0..request.tip_wal_no.0)
        .map(|number| load_wal_object(store, request.namespace_id, WalNo(number + 1)))
        .buffered(STORE_READS_IN_FLIGHT);
    let mut objects = Vec::new();
    while let Some(LoadedWalObject {
        object_key,
        envelope,
    }) = loaded.next().await
    {
        let envelope = envelope?.ok_or_else(|| WalTailLoadError::MissingWalObject {
            object_key: object_key.clone(),
        })?;
        objects.push(walk.validate(object_key, envelope)?);
    }
    if walk.seq() != request.head_seq {
        return Err(WalTailLoadError::HeadSeqMismatch {
            object_key: walk.object_key(),
            expected: request.head_seq,
            actual: walk.seq(),
        });
    }
    Ok(ValidatedWalTail::new(objects))
}

pub(crate) async fn load_replayed_wal_tail<S: ObjectStore + ?Sized>(
    store: &S,
    base_head: &NamespaceReadState,
    current_head: &NamespaceReadState,
    base_metadata_state: &MetadataState,
) -> Result<ReplayedWalTail, MetadataProjectionLoadError> {
    let tail = load_wal_tail(
        store,
        WalTailLoadRequest {
            namespace_id: &current_head.namespace_id,
            base_seq: base_head.seq,
            head_seq: current_head.seq,
            base_wal_no: base_head.wal_no,
            tip_wal_no: current_head.wal_no,
            writer_epoch: current_head.writer_epoch,
        },
    )
    .await?;
    replay_discovered_tail(base_head, base_metadata_state, &tail)
}

/// Loads and replays the WAL objects after `base_head` through the first
/// whose head is `through_seq`, a head that a reader found earlier, with
/// each object validated as the contiguous successor of the one before and
/// a writer epoch at most `epoch_bound`.
///
/// A missing number returns `MissingWalObject`. The walk reads one object at
/// a time, because it doesn't know the WAL number whose head is
/// `through_seq`, and it reads no further than the tail that the earlier
/// reader read.
pub(crate) async fn load_replayed_wal_tail_through_seq<S: ObjectStore + ?Sized>(
    store: &S,
    base_head: &NamespaceReadState,
    base_metadata_state: &MetadataState,
    through_seq: CommitSeq,
    epoch_bound: WriterEpoch,
) -> Result<ReplayedWalTail, MetadataProjectionLoadError> {
    let mut walk = WalWalk::after(
        &base_head.namespace_id,
        base_head.wal_no,
        base_head.seq,
        epoch_bound,
    );
    let mut objects = Vec::new();
    while walk.seq() < through_seq {
        let LoadedWalObject {
            object_key,
            envelope,
        } = load_wal_object(store, &base_head.namespace_id, WalNo(walk.wal_no.0 + 1)).await;
        let envelope = envelope?.ok_or_else(|| WalTailLoadError::MissingWalObject {
            object_key: object_key.clone(),
        })?;
        objects.push(walk.validate(object_key, envelope)?);
    }
    if walk.seq() != through_seq {
        return Err(WalTailLoadError::HeadSeqMismatch {
            object_key: walk.object_key(),
            expected: through_seq,
            actual: walk.seq(),
        }
        .into());
    }
    replay_discovered_tail(
        base_head,
        base_metadata_state,
        &ValidatedWalTail::new(objects),
    )
}

pub(crate) fn replay_discovered_tail(
    base_head: &NamespaceReadState,
    base_metadata_state: &MetadataState,
    tail: &ValidatedWalTail,
) -> Result<ReplayedWalTail, MetadataProjectionLoadError> {
    let _span = crate::phase_span!(crate::Phase::ProjectMetadataState).entered();
    project_validated_wal_tail(
        base_head,
        super::ProjectedWalTail::from_rows(base_metadata_state.clone()),
        tail,
    )
}
