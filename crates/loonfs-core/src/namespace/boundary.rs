//! Loads and raises a namespace's manifest boundary.

use crate::control_object::{
    decode_control_object_body, expect_namespace, load_control_object, present, store_load_error,
    ControlObjectLoadError, LoadedControl,
};
use crate::control_update::{retry_while_contended, CasOutcome};
use crate::error::CoreError;
use crate::heap_bytes::HeapBytes;
use crate::namespace::store::NamespaceStore;
use bytes::Bytes;
use loonfs_objectstore::keys::boundary;
use loonfs_objectstore::{
    GetIfChangedOutcome, ObjectStore, ObjectStoreError, ObjectStoreExtension,
};
use loonfs_types::format::control::{
    encode_control_state, BoundaryPayload, ControlObjectKind, ManifestBoundary, RetiredNamespace,
};
use loonfs_types::{ManifestNo, NamespaceId};

/// A namespace's manifest boundary as a process last read it, with its ETag.
pub type LoadedBoundary = LoadedControl<BoundaryPayload>;

impl HeapBytes for LoadedBoundary {
    fn heap_bytes(&self) -> usize {
        let retired = match &self.state.boundary {
            ManifestBoundary::Manifest { .. } => 0,
            ManifestBoundary::Retired(retired) => {
                std::mem::size_of::<RetiredNamespace>() + retired.heap_bytes()
            }
        };
        self.object_key.heap_bytes()
            + self.etag.heap_bytes()
            + self.state.namespace_id.heap_bytes()
            + retired
    }
}

/// The manifest boundary object that this process last read, or nothing when
/// the process keeps no boundary object.
///
/// A process keeps nothing when its last read found no boundary object, and
/// also before it has read one. Both cases behave the same way. Nothing kept
/// is below every manifest number, so the next check of a manifest reads the
/// boundary object with an unconditional read. When the process keeps an
/// object, that read is conditional on the object's ETag, and the check skips
/// the read when the kept boundary is already at or above the manifest's
/// number (see [`NamespaceStore::above_boundary`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeptBoundary(Option<LoadedBoundary>);

impl KeptBoundary {
    /// Returns the boundary that a read of the boundary object returned:
    /// the object, or nothing when the object is missing.
    pub(crate) fn read(loaded: Option<LoadedBoundary>) -> Self {
        Self(loaded)
    }

    /// Returns the boundary object that the process keeps, or `None` when it
    /// keeps nothing.
    pub(crate) fn object(&self) -> Option<&LoadedBoundary> {
        self.0.as_ref()
    }

    /// Returns whether manifest `manifest_no` is at or below this boundary. A
    /// retired boundary is above every manifest number, and nothing kept is
    /// below every manifest number.
    pub(crate) fn covers(&self, manifest_no: ManifestNo) -> bool {
        reaches(self.object(), &ManifestBoundary::Manifest { manifest_no })
    }

    /// Returns the higher of this boundary and `other`, two boundaries of one
    /// namespace. Because the boundary only rises, the higher one is the
    /// newer.
    pub(crate) fn higher(self, other: Self) -> Self {
        if self.is_below(&other) {
            other
        } else {
            self
        }
    }

    /// Returns whether `other`, a boundary of the same namespace, is above
    /// this one.
    pub(crate) fn is_below(&self, other: &Self) -> bool {
        other
            .object()
            .is_some_and(|other| !reaches(self.object(), &other.state.boundary))
    }
}

impl HeapBytes for KeptBoundary {
    fn heap_bytes(&self) -> usize {
        self.0.heap_bytes()
    }
}

/// Returns whether `boundary` is at or above `target`, where a missing
/// boundary object is below every target and a retired boundary is above
/// every manifest number.
fn reaches(boundary: Option<&LoadedBoundary>, target: &ManifestBoundary) -> bool {
    match (boundary.map(|loaded| &loaded.state.boundary), target) {
        (Some(ManifestBoundary::Retired(_)), _) => true,
        (
            Some(ManifestBoundary::Manifest {
                manifest_no: stored,
            }),
            ManifestBoundary::Manifest { manifest_no },
        ) => manifest_no <= stored,
        (None, _) | (Some(ManifestBoundary::Manifest { .. }), ManifestBoundary::Retired(_)) => {
            false
        }
    }
}

/// Checks the boundary at `object_key` that names `namespace_id`: the
/// namespace that its payload embeds and a number of at least one.
fn check_boundary(
    object_key: &str,
    namespace_id: &NamespaceId,
    state: &BoundaryPayload,
) -> Result<(), ControlObjectLoadError> {
    expect_namespace(object_key, namespace_id, &state.namespace_id)?;
    if state.boundary
        == (ManifestBoundary::Manifest {
            manifest_no: ManifestNo(0),
        })
    {
        return Err(ControlObjectLoadError::Codec {
            object_key: object_key.to_owned(),
            message: "manifest boundary must be at least one".to_owned(),
        });
    }
    Ok(())
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Loads the namespace's manifest boundary, or returns `None` when the
    /// object is missing, which means that no manifest is at or below the
    /// boundary.
    pub(crate) async fn load_boundary(&self) -> crate::error::Result<Option<LoadedBoundary>> {
        present(
            load_control_object(
                &self.store,
                boundary(&self.namespace_id),
                ControlObjectKind::Boundary,
                |object_key, state| check_boundary(object_key, &self.namespace_id, state),
            )
            .await,
        )
    }

    /// Returns the namespace's manifest boundary as it is now, where `last`
    /// is the boundary as last loaded.
    ///
    /// When `last` is an object, the call reads the object only if its ETag
    /// isn't the one that `last` has, and returns `last` when it is. A
    /// boundary object that `last` found and that's now missing is a corrupt
    /// store, because nothing deletes the object. When `last` keeps nothing,
    /// the call loads the boundary.
    pub(crate) async fn reload_boundary(
        &self,
        last: KeptBoundary,
    ) -> crate::error::Result<KeptBoundary> {
        let Some(last) = last.0 else {
            return self.load_boundary().await.map(KeptBoundary);
        };
        let object_key = last.object_key.clone();
        let read = self
            .store
            .get_if_changed(&object_key, &last.etag)
            .await
            .map_err(|error| store_load_error(&object_key, &error))?;
        let reloaded = match read {
            Some(GetIfChangedOutcome::Unchanged) => return Ok(KeptBoundary(Some(last))),
            Some(GetIfChangedOutcome::Changed(body)) => decode_control_object_body(
                object_key,
                body,
                ControlObjectKind::Boundary,
                |object_key, state| check_boundary(object_key, &self.namespace_id, state),
            )?,
            None => {
                return Err(ControlObjectLoadError::Codec {
                    object_key,
                    message: "the manifest boundary is missing after a read found it".to_owned(),
                }
                .into())
            }
        };
        Ok(KeptBoundary(Some(reloaded)))
    }

    /// Returns whether `manifest_no` is above the namespace's manifest
    /// boundary, with the boundary as it is now, where `kept` is the
    /// boundary as the caller last read it (format spec, "Replaying the
    /// visible WAL").
    ///
    /// When `kept` is at or above `manifest_no`, the call sends no request
    /// and answers that the number is at or below the boundary, because the
    /// boundary only rises. Otherwise the call reads the boundary with
    /// [`Self::reload_boundary`], a conditional read when `kept` is an
    /// object. The caller keeps the returned boundary for its next check.
    pub async fn above_boundary(
        &self,
        manifest_no: ManifestNo,
        kept: KeptBoundary,
    ) -> crate::error::Result<(bool, KeptBoundary)> {
        if kept.covers(manifest_no) {
            return Ok((false, kept));
        }
        let boundary = self.reload_boundary(kept).await?;
        Ok((!boundary.covers(manifest_no), boundary))
    }

    /// Raises the namespace's manifest boundary to at least `manifest_no`
    /// (format spec, "One complete collection"), with
    /// [`Self::raise_boundary_to`]. A retired boundary stays retired.
    pub(crate) async fn raise_boundary(&self, manifest_no: ManifestNo) -> crate::error::Result<()> {
        self.raise_boundary_to(ManifestBoundary::Manifest { manifest_no })
            .await
    }

    /// Raises the namespace's manifest boundary to retired (format spec,
    /// "Retiring an eligible tombstone"), with [`Self::raise_boundary_to`].
    ///
    /// The boundary keeps `retired`, the fields of the namespace's
    /// tombstone. A boundary that is already retired is left as it is.
    pub(crate) async fn retire_boundary(
        &self,
        retired: RetiredNamespace,
    ) -> crate::error::Result<()> {
        self.raise_boundary_to(ManifestBoundary::Retired(Box::new(retired)))
            .await
    }

    /// Raises the namespace's manifest boundary to at least `target`.
    ///
    /// Each attempt loads the boundary and writes nothing when the stored
    /// boundary is already that high. Otherwise the attempt creates a missing
    /// object with put-if-absent, or writes `target` with a compare-and-swap
    /// on the loaded ETag, so no write lowers the boundary. An attempt that
    /// loses its write, or whose write has an unknown outcome, leaves the
    /// next attempt to load the boundary again.
    async fn raise_boundary_to(&self, target: ManifestBoundary) -> crate::error::Result<()> {
        let object_key = boundary(&self.namespace_id);
        let raised = BoundaryPayload {
            namespace_id: self.namespace_id.clone(),
            boundary: target,
        };
        let encoded = Bytes::from(
            encode_control_state(ControlObjectKind::Boundary, &raised)
                .expect("a manifest boundary should encode"),
        );
        retry_while_contended(|| async {
            let written = match self.load_boundary().await? {
                Some(loaded) => {
                    if reaches(Some(&loaded), &raised.boundary) {
                        return Ok(CasOutcome::Settled(()));
                    }
                    self.store
                        .compare_and_swap(&object_key, &loaded.etag, encoded.clone())
                        .await
                }
                None => self.store.put_if_absent(&object_key, encoded.clone()).await,
            };
            match written {
                Ok(_) => Ok(CasOutcome::Settled(())),
                Err(ObjectStoreError::PreconditionFailed { .. }) => Ok(CasOutcome::Contended(
                    CoreError::contention_exhausted(&object_key),
                )),
                // The next attempt loads the boundary again. If this write was
                // applied, that attempt finds the number and writes nothing.
                Err(error @ ObjectStoreError::Transport { .. }) => {
                    Ok(CasOutcome::Contended(CoreError::store(&object_key, &error)))
                }
                Err(error) => Err(CoreError::store(&object_key, &error)),
            }
        })
        .await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_test_support::stores::RecordingStore;
    use loonfs_test_support::stores::{BlockingStore, KeyPredicate, OperationSelector};

    async fn stored<S: ObjectStore>(namespace: &NamespaceStore<S>) -> Option<ManifestNo> {
        namespace
            .load_boundary()
            .await
            .expect("load the boundary")
            .and_then(|loaded| match loaded.state.boundary {
                ManifestBoundary::Manifest { manifest_no } => Some(manifest_no),
                ManifestBoundary::Retired(_) => None,
            })
    }

    /// Checks that a raise creates a missing boundary, and that a raise to a
    /// lower number writes nothing and leaves the higher number.
    #[tokio::test]
    async fn a_raise_creates_a_missing_boundary_and_never_lowers_it() {
        let directory = tempfile::tempdir().expect("directory");
        let namespace_id = loonfs_test_support::ids::namespace_id("boundary");
        let store = RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        );
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        assert_eq!(stored(&namespace).await, None);

        namespace
            .raise_boundary(ManifestNo(5))
            .await
            .expect("raise to 5");
        let counts = store.counts();
        assert_eq!(
            (counts.create_if_absent_puts, counts.compare_and_swaps),
            (1, 0)
        );
        store.reset();
        namespace
            .raise_boundary(ManifestNo(3))
            .await
            .expect("raise to 3");
        assert_eq!(store.counts().puts, 0);
        assert_eq!(stored(&namespace).await, Some(ManifestNo(5)));
    }

    /// Checks that a check of a number against a kept boundary at or above it
    /// sends no request, that a kept boundary below the number is read again
    /// and the raised boundary returned, and that no kept boundary sends a
    /// read too.
    #[tokio::test]
    async fn a_check_reads_the_boundary_unless_the_kept_one_answers() {
        let directory = tempfile::tempdir().expect("directory");
        let namespace_id = loonfs_test_support::ids::namespace_id("boundary-check");
        let store = RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        );
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        namespace
            .raise_boundary(ManifestNo(2))
            .await
            .expect("raise to 2");
        store.reset();
        let (above, kept) = namespace
            .above_boundary(ManifestNo(3), KeptBoundary::default())
            .await
            .expect("check without a kept boundary");
        assert!(above);
        assert_eq!(
            kept.object().map(|loaded| loaded.state.boundary.clone()),
            Some(ManifestBoundary::Manifest {
                manifest_no: ManifestNo(2)
            })
        );
        assert_eq!(store.take().len(), 1);

        let (above, unchanged) = namespace
            .above_boundary(ManifestNo(2), kept.clone())
            .await
            .expect("check at the kept boundary");
        assert!(!above);
        assert_eq!(unchanged, kept);
        assert_eq!(store.take().len(), 0);

        namespace
            .raise_boundary(ManifestNo(4))
            .await
            .expect("raise to 4");
        store.reset();
        let (above, raised) = namespace
            .above_boundary(ManifestNo(3), kept)
            .await
            .expect("check above the kept boundary");
        assert!(!above);
        assert_eq!(
            raised.object().map(|loaded| loaded.state.boundary.clone()),
            Some(ManifestBoundary::Manifest {
                manifest_no: ManifestNo(4)
            })
        );
        assert_eq!(store.counts().gets_with_metadata, 1);
    }

    /// Checks that a raise whose compare-and-swap loses to a higher raise
    /// loads the boundary again and ends without a second write.
    #[tokio::test]
    async fn a_raise_that_loses_to_a_higher_raise_writes_once() {
        let directory = tempfile::tempdir().expect("directory");
        let namespace_id = loonfs_test_support::ids::namespace_id("boundary-race");
        let blocked = std::sync::Arc::new(BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::exact(boundary(&namespace_id)),
            OperationSelector::CompareAndSwap,
        ));
        crate::test_support::namespace_store(blocked.inner(), &namespace_id)
            .raise_boundary(ManifestNo(2))
            .await
            .expect("create the boundary");
        let store = RecordingStore::new(std::sync::Arc::clone(&blocked), KeyPredicate::any());
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        blocked.block_next();
        let (raised, ()) = tokio::join!(namespace.raise_boundary(ManifestNo(5)), async {
            blocked.wait_until_blocked().await;
            crate::test_support::namespace_store(blocked.inner(), &namespace_id)
                .raise_boundary(ManifestNo(7))
                .await
                .expect("the higher raise");
            blocked.release();
        },);
        raised.expect("the raise ends once the boundary is that high");
        let counts = store.counts();
        assert_eq!(
            (counts.gets_with_metadata, counts.compare_and_swaps),
            (2, 1)
        );
        assert_eq!(
            stored(&crate::test_support::namespace_store(
                blocked.inner(),
                &namespace_id
            ))
            .await,
            Some(ManifestNo(7))
        );
    }
}
