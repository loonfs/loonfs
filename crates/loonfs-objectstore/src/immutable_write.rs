//! Creates that are sent again after a transport failure, and that settle
//! an occupied key by the object stored there.

use crate::object_store::Result;
use crate::retry::TransportRetry;
use crate::{ObjectMetadata, ObjectStore, ObjectStoreError};
use bytes::Bytes;
use loonfs_types::Checksum;
use std::future::Future;

/// Creates an immutable object through `create`, sent again under `retry`
/// while it fails with a retryable transport error, and accepts an occupied
/// key only when its stored checksum equals the checksum of `bytes`.
pub(crate) async fn put_with<S, F, Fut>(
    store: &S,
    retry: &TransportRetry,
    key: &str,
    bytes: &Bytes,
    create: F,
) -> Result<ObjectMetadata>
where
    S: ObjectStore + ?Sized,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<ObjectMetadata>>,
{
    let written = retry
        .run(key, "put_immutable_verified", bytes.len() as u64, create)
        .await;
    match written {
        Err(conflict @ ObjectStoreError::PreconditionFailed { .. }) => {
            verify_occupied(
                store,
                key,
                &Checksum::compute(store.checksum_algorithm(), bytes),
                conflict,
            )
            .await
        }
        written => written,
    }
}

/// Creates an object through `create`, sent again under `retry` while it
/// fails with a retryable transport error, and settles a create that was
/// sent again and then refused by the bytes stored at the key.
///
/// An earlier send may have written the object, so the refusal of a later
/// send, whether it is an occupied key or any other refusal, doesn't say
/// what the create did. Stored bytes equal to `bytes` are the create's own
/// write. Any other object returns the refusal. An empty key, or a read that
/// fails, returns a transport failure, because an earlier send can still
/// write the object, so the write's outcome isn't known.
pub(crate) async fn create_retried<S, F, Fut>(
    store: &S,
    retry: &TransportRetry,
    key: &str,
    bytes: &Bytes,
    mut create: F,
) -> Result<ObjectMetadata>
where
    S: ObjectStore + ?Sized,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<ObjectMetadata>>,
{
    let mut sends = 0_u32;
    let created = retry
        .run(key, "put_if_absent_retried", bytes.len() as u64, || {
            sends += 1;
            create()
        })
        .await;
    let refusal = match created {
        Err(refusal) if sends > 1 && !matches!(refusal, ObjectStoreError::Transport { .. }) => {
            refusal
        }
        created => return created,
    };
    match store.get_with_metadata(key).await {
        Ok(Some(stored)) if stored.bytes == *bytes => Ok(stored.metadata),
        Ok(Some(_)) => Err(refusal),
        Ok(None) => Err(ObjectStoreError::transport(
            key,
            format!(
                "the create was sent again and refused ({}), and the key is empty",
                refusal.public_message()
            ),
        )),
        Err(error) => Err(ObjectStoreError::transport(
            key,
            format!(
                "the create was sent again and refused ({}), and the read of the key failed: {}",
                refusal.public_message(),
                error.public_message()
            ),
        )),
    }
}

/// Creates `key` as a provider store's retried create does.
///
/// Each send is `store`'s own `put`, so a test double that scripts its puts
/// gets the provider store's retry loop and settlement.
#[cfg(feature = "test-support")]
pub async fn create_retried_through_put<S: ObjectStore + ?Sized>(
    store: &S,
    key: &str,
    bytes: Bytes,
) -> Result<ObjectMetadata> {
    let retry = TransportRetry::new(std::sync::Arc::new(
        loonfs_types::StdMonotonicTimer::default(),
    ));
    create_retried(store, &retry, key, &bytes, || {
        store.put(key, bytes.clone(), crate::PutMode::CreateIfAbsent)
    })
    .await
}

pub(crate) async fn verify_created<S: ObjectStore + ?Sized>(
    store: &S,
    key: &str,
    expected: &Checksum,
    created: Result<ObjectMetadata>,
) -> Result<ObjectMetadata> {
    match created {
        Err(conflict @ ObjectStoreError::PreconditionFailed { .. }) => {
            verify_occupied(store, key, expected, conflict).await
        }
        created => created,
    }
}

pub(crate) async fn verify_occupied<S: ObjectStore + ?Sized>(
    store: &S,
    key: &str,
    expected: &Checksum,
    conflict: ObjectStoreError,
) -> Result<ObjectMetadata> {
    match store.head(key).await? {
        Some(existing) => verify_stored_checksum(key, expected, existing),
        None => Err(conflict),
    }
}

pub(crate) fn verify_stored_checksum(
    key: &str,
    expected: &Checksum,
    existing: ObjectMetadata,
) -> Result<ObjectMetadata> {
    match &existing.checksum {
        Some(actual) if actual == expected => Ok(existing),
        Some(_) => Err(ObjectStoreError::DifferentObject {
            object_key: key.to_owned(),
        }),
        None => Err(ObjectStoreError::StoredChecksumMissing {
            object_key: key.to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    /// Checks that a create which was sent again and then refused returns a
    /// transport failure when the key is empty at the read, whatever the
    /// refusal, because an earlier send can still write the object.
    #[tokio::test(start_paused = true)]
    async fn a_retried_create_whose_occupied_key_is_empty_at_the_read_has_an_unknown_outcome() {
        let directory = tempfile::tempdir().expect("directory");
        let store = crate::local_fs_store::LocalFsStore::new(directory.path()).expect("store");
        let retry = TransportRetry::new(std::sync::Arc::new(
            loonfs_types::StdMonotonicTimer::default(),
        ));
        let key = "namespaces/demo/wal/0000000002.json";
        for refusal in [
            ObjectStoreError::PreconditionFailed {
                object_key: key.to_owned(),
            },
            ObjectStoreError::PermissionDenied {
                object_key: key.to_owned(),
                message: "denied".to_owned(),
            },
        ] {
            let mut answers = vec![
                refusal,
                ObjectStoreError::retryable_transport(key, "timed out"),
            ];

            let error = create_retried(&store, &retry, key, &Bytes::from_static(b"commit"), || {
                let answer = answers.pop().expect("two sends");
                async move { Err(answer) }
            })
            .await
            .expect_err("the outcome is unknown");

            assert_matches!(error, ObjectStoreError::Transport { .. });
            assert!(answers.is_empty());
        }
    }

    #[test]
    fn occupied_keys_require_an_equal_stored_checksum_in_the_same_algorithm() {
        let expected = Checksum::crc64nvme(b"bytes");
        let metadata = |checksum| ObjectMetadata {
            etag: None,
            version: None,
            size_bytes: 5,
            last_modified_at_ms: None,
            checksum,
        };
        assert!(verify_stored_checksum("key", &expected, metadata(Some(expected.clone()))).is_ok());
        for actual in [Checksum::crc64nvme(b"other"), Checksum::crc32c(b"bytes")] {
            assert_matches!(
                verify_stored_checksum("key", &expected, metadata(Some(actual))),
                Err(ObjectStoreError::DifferentObject { .. })
            );
        }
        assert_matches!(
            verify_stored_checksum("key", &expected, metadata(None)),
            Err(ObjectStoreError::StoredChecksumMissing { .. })
        );
    }
}
