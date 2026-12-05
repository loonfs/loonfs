//! The [`ObjectStore`] contract every provider implements, the
//! [`ObjectStoreExtension`] conveniences built on it, and their shared value and
//! error types.

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use loonfs_types::{Checksum, ChecksumAlgorithm, EffectiveLimit, Page};
use std::borrow::Cow;
use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;
use thiserror::Error;

/// Shares one provider client across handles without changing its storage semantics.
pub type SharedObjectStore = Arc<dyn ObjectStore>;

/// A payload delivered in pieces, for writes that must not hold it whole.
///
/// Chunk boundaries carry no meaning: an implementation regroups them into
/// whatever units the provider wants. A chunk error ends the write, and the
/// implementation cleans up whatever it had started.
pub type ByteStream = BoxStream<'static, Result<Bytes>>;

/// The objects that a store reads and writes, identified by the store's
/// provider, its bucket or endpoint, and its key prefix.
///
/// Two stores with the same identity read the same objects, in this process
/// and in any other, so a cache that outlives the process can key its
/// entries by the identity. For example, an AWS S3 store of the bucket
/// `tenants` under the prefix `prod` has the provider `aws_s3`, the location
/// `tenants`, and the key prefix `prod`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StoreIdentity {
    /// The provider's config kind, such as `aws_s3` or `local_fs`.
    pub provider: &'static str,
    /// The bucket, with the endpoint when the provider has one, or the
    /// absolute root directory of a local store.
    pub location: String,
    /// The prefix that the store adds to every key, if any.
    pub key_prefix: Option<String>,
}

/// One object a listing reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    /// Object key relative to the store's configured prefix.
    pub key: String,
    /// Provider modification time, when the listing reports one.
    pub last_modified_at_ms: Option<u64>,
    /// The object's length in bytes, as the listing reported it.
    pub size_bytes: u64,
}

/// Metadata returned by a successful `head`, full-object `get`, or `put` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMetadata {
    /// Opaque compare token for one object version.
    ///
    /// This is suitable for immediate compare-and-swap on the same object key. It is not
    /// canonical content identity and callers must not derive provider-specific meaning from it.
    pub etag: Option<String>,
    /// Provider version identifier when available.
    pub version: Option<String>,
    /// Complete object length in bytes at the observed version.
    pub size_bytes: u64,
    /// Provider last-modified time in unix milliseconds, when available.
    ///
    /// Garbage collection uses it for its age checks and keeps an object
    /// without one. An install of a compaction unit's build result proves
    /// from a HEAD's value that each output is young enough to list, and
    /// refuses an output whose HEAD returns none (format spec, "Publication
    /// during collection").
    pub last_modified_at_ms: Option<u64>,
    /// The provider's stored full-object checksum in its declared algorithm.
    pub checksum: Option<Checksum>,
}

/// Bytes copied from an existing object into an assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssemblySource {
    /// Object key relative to the store's configured prefix.
    pub key: String,
    /// Half-open byte range, or the whole object when absent.
    pub range: Option<ByteRange>,
    /// Checksum of exactly the selected bytes in the store's algorithm.
    pub checksum: Checksum,
    /// The object as the caller's [`ObjectStore::head`] observed it. An
    /// adapter takes the object's length and version from here instead of
    /// sending a HEAD of its own, and reads or copies only that version.
    pub metadata: ObjectMetadata,
}

/// One part of a client-driven multipart upload, as the client observed the
/// provider accept it.
///
/// LoonFS keeps no durable record of any part. Parts are the uploader's
/// bookkeeping, exactly as they are in the provider's own multipart API, and
/// this is the shape they come back in at completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultipartPart {
    /// One-based part number.
    pub part_number: u32,
    /// Entity tag the provider returned for the accepted part.
    pub etag: String,
    /// Checksum the part was signed and accepted with.
    pub checksum: Checksum,
}

/// Full object bytes returned with metadata from the same read operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectBody {
    /// Identity, size, and modification metadata observed with these exact bytes.
    pub metadata: ObjectMetadata,
    /// Complete object payload from the same read as `metadata`.
    pub bytes: Bytes,
}

/// How a read with a compare token ended for an object that exists.
///
/// The compare token is an [`ObjectMetadata::etag`], which is the provider's
/// ETag, or the object generation on GCS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GetIfChangedOutcome {
    /// The object's compare token is the one the caller gave, so the read
    /// returned no bytes.
    Unchanged,
    /// The object's compare token differs from the one the caller gave, and
    /// the read returned the object's bytes and metadata.
    Changed(ObjectBody),
}

impl GetIfChangedOutcome {
    /// Compares the compare token of `body` with `etag`, and keeps the body
    /// only when the two differ.
    pub(crate) fn from_body(body: ObjectBody, etag: &str) -> Self {
        if body.metadata.etag.as_deref() == Some(etag) {
            Self::Unchanged
        } else {
            Self::Changed(body)
        }
    }
}

/// Controls the write semantics of a `put` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutMode {
    /// Write only if the key does not already exist. Returns `PreconditionFailed` if it does.
    CreateIfAbsent,
    /// Write only if the current etag matches. Returns `PreconditionFailed` on mismatch.
    CompareAndSwap {
        /// Opaque token returned by a prior observation of this same key.
        expected_etag: String,
    },
}

/// A byte range for partial object reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ByteRange {
    /// First byte to read (inclusive, zero-based).
    pub start_inclusive: u64,
    /// First byte to exclude (exclusive, zero-based).
    pub end_exclusive: u64,
}

impl ByteRange {
    /// Returns the number of bytes the range selects, which is zero for a
    /// descending range.
    pub(crate) fn len_bytes(&self) -> u64 {
        self.end_exclusive.saturating_sub(self.start_inclusive)
    }

    /// Returns the HTTP `Range` header value that selects this range,
    /// `bytes={first}-{last}`, or `None` for an empty range, which HTTP can't
    /// express.
    pub(crate) fn http_range_header(&self) -> Option<String> {
        (self.start_inclusive < self.end_exclusive)
            .then(|| format!("bytes={}-{}", self.start_inclusive, self.end_exclusive - 1))
    }
}

/// Failure of one object-store operation.
///
/// Every object-scoped variant names the object it is about via `object_key`
/// (for list operations, the listed prefix). The exceptions are deliberate:
/// `BodyAborted` comes from a body's producer, which doesn't know the key the
/// body is written to, `Unsupported` is about a store capability, and
/// `Configuration` is about store construction.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ObjectStoreError {
    /// Reports a required object that was absent, distinct from optional-read `None`.
    #[error("object not found `{object_key}`")]
    NotFound {
        /// Logical object key that was required.
        object_key: String,
    },
    /// Reports a logical key that is empty, escaping, malformed, or otherwise outside its scope.
    #[error("invalid object key `{object_key}`: {message}")]
    InvalidKey {
        /// Caller-supplied key rejected before provider IO.
        object_key: String,
        /// Specific key-validation failure.
        message: String,
    },
    /// Reports input that the store refuses before it sends a request, such
    /// as an empty multipart part list or a part checksum in another
    /// algorithm.
    #[error("invalid request for `{object_key}`: {message}")]
    InvalidRequest {
        /// Object the refused request targeted.
        object_key: String,
        /// Specific input-validation failure.
        message: String,
    },
    /// Not object-scoped: the producer of a streamed body ended the body with
    /// this failure, so the write stored nothing.
    #[error("body aborted by its producer: {0}")]
    BodyAborted(String),
    /// Reports a byte range whose bounds cannot select a valid position in the object.
    #[error("invalid byte range for `{object_key}`")]
    InvalidRange {
        /// Object for which the caller supplied invalid range bounds.
        object_key: String,
    },
    /// Reports a create-if-absent or compare-and-swap condition that did not hold.
    #[error("precondition failed for `{object_key}`")]
    PreconditionFailed {
        /// Object whose current state disagreed with the requested write mode.
        object_key: String,
    },
    /// The provider rejected the caller's identity or authorization (wrong,
    /// expired, or insufficient credentials). Configuration-shaped
    /// and never transient: retrying cannot help, an operator can.
    #[error("permission denied for `{object_key}`: {message}")]
    PermissionDenied {
        /// Object or listing prefix the provider refused to authorize.
        object_key: String,
        /// Sanitized provider explanation with credential material removed.
        message: String,
    },
    /// Reports an object that exists but has no stored full-object checksum.
    ///
    /// This is distinct from [`Self::Unsupported`]: the store can perform
    /// checksum readback, but this particular object carries no checksum it
    /// can honestly return.
    #[error("stored full-object checksum missing for `{object_key}`")]
    StoredChecksumMissing {
        /// Object whose provider metadata carried no stored checksum.
        object_key: String,
    },
    /// Reports a written object whose full-object checksum differs from the
    /// one the caller supplied.
    #[error("full-object checksum mismatch for `{object_key}`")]
    ChecksumMismatch {
        /// Object whose checksum did not match.
        object_key: String,
    },
    /// Reports an immutable key that already contains an object other than
    /// the one the caller wrote, because its stored checksum differs.
    #[error("immutable object `{object_key}` already exists with different bytes")]
    DifferentObject {
        /// Immutable key whose existing object differs.
        object_key: String,
    },
    /// Not object-scoped: the store lacks a required capability.
    #[error("unsupported capability: {0}")]
    Unsupported(&'static str),
    /// Not object-scoped: store construction or configuration failed before
    /// any object was addressed.
    #[error("invalid object store configuration: {0}")]
    Configuration(String),
    /// Reports an IO, timeout, protocol, or provider failure with ambiguous completion.
    #[error("transport error for `{object_key}`: {message}")]
    Transport {
        /// Object or listing prefix whose operation did not complete observably.
        object_key: String,
        /// Sanitized provider or local-IO diagnostic.
        message: String,
        /// Whether repeating the operation may succeed without operator action.
        retryable: bool,
    },
}

/// Requires the conditional-write token returned for a control object.
pub fn required_etag(object_key: &str, etag: Option<String>) -> Result<String> {
    etag.ok_or_else(|| {
        ObjectStoreError::transport(
            object_key,
            "object store omitted the required control-object etag",
        )
    })
}

/// Requires the stored full-object checksum that a provider returns for an
/// immutable object, which every supported provider stores (format spec,
/// "Immutable writes and retries").
pub fn required_checksum(object_key: &str, checksum: Option<Checksum>) -> Result<Checksum> {
    checksum.ok_or_else(|| ObjectStoreError::StoredChecksumMissing {
        object_key: object_key.to_owned(),
    })
}

/// A provider-independent category for an object-store error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectStoreErrorKind {
    /// A required object was absent.
    NotFound,
    /// The store refused the request's input, such as a byte range or a part
    /// list, or the body's producer aborted the body.
    InvalidRequest,
    /// An object key or listing prefix was invalid.
    InvalidKey,
    /// A conditional operation observed a conflicting state.
    PreconditionFailed,
    /// The selected identity or credentials were rejected.
    PermissionDenied,
    /// The object exists without the checksum metadata LoonFS requires.
    StoredChecksumMissing,
    /// The provider does not implement the requested capability.
    Unsupported,
    /// Store construction or configuration failed.
    Configuration,
    /// A transient transport failure may succeed when repeated.
    RetryableTransport,
    /// A non-retryable transport or provider-protocol failure occurred.
    Other,
}

impl ObjectStoreErrorKind {
    /// Returns a safe message for users.
    pub fn public_message(self) -> Cow<'static, str> {
        Cow::Borrowed(match self {
            Self::NotFound => "object-store object not found",
            Self::InvalidRequest => {
                "object-store rejected a content reference or byte range"
            }
            Self::InvalidKey => {
                "object-store rejected an object key this deployment constructed"
            }
            Self::PreconditionFailed => {
                "object-store precondition failed; retry against the latest state"
            }
            Self::PermissionDenied => {
                "object-store permission denied; verify that the selected credentials can access the configured bucket and key prefix"
            }
            Self::StoredChecksumMissing => {
                "object-store checksum metadata is missing; rewrite the object with checksum support"
            }
            Self::Unsupported => {
                "object-store capability is not supported by the selected provider"
            }
            Self::Configuration => {
                "object-store configuration is invalid; verify the provider, bucket, credentials, endpoint, and key prefix fields"
            }
            Self::RetryableTransport => {
                "object-store is temporarily unavailable; retry the operation"
            }
            Self::Other => {
                "object-store request failed; verify the selected provider and endpoint configuration"
            }
        })
    }
}

impl ObjectStoreError {
    /// Builds a [`ObjectStoreError::Transport`] for an operation on `object_key`.
    pub fn transport(object_key: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Transport {
            object_key: object_key.into(),
            message: message.into(),
            retryable: false,
        }
    }

    /// Builds a retryable transport failure for an operation on `object_key`.
    pub fn retryable_transport(object_key: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Transport {
            object_key: object_key.into(),
            message: message.into(),
            retryable: true,
        }
    }

    /// Marks a retryable transport failure as one whose retry budget is
    /// spent, so that no outer retry loop sends the request again.
    ///
    /// Every other error is returned unchanged.
    pub(crate) fn exhausted(self) -> Self {
        match self {
            Self::Transport {
                object_key,
                message,
                retryable: true,
            } => Self::transport(object_key, message),
            error => error,
        }
    }

    /// Returns this error's provider-independent category.
    pub fn kind(&self) -> ObjectStoreErrorKind {
        match self {
            Self::NotFound { .. } => ObjectStoreErrorKind::NotFound,
            Self::InvalidKey { .. } => ObjectStoreErrorKind::InvalidKey,
            Self::InvalidRequest { .. } | Self::BodyAborted(_) | Self::InvalidRange { .. } => {
                ObjectStoreErrorKind::InvalidRequest
            }
            Self::PreconditionFailed { .. } | Self::DifferentObject { .. } => {
                ObjectStoreErrorKind::PreconditionFailed
            }
            Self::PermissionDenied { .. } => ObjectStoreErrorKind::PermissionDenied,
            Self::StoredChecksumMissing { .. } => ObjectStoreErrorKind::StoredChecksumMissing,
            Self::Unsupported(_) => ObjectStoreErrorKind::Unsupported,
            Self::Configuration(_) => ObjectStoreErrorKind::Configuration,
            Self::Transport {
                retryable: true, ..
            } => ObjectStoreErrorKind::RetryableTransport,
            Self::Transport {
                retryable: false, ..
            }
            | Self::ChecksumMismatch { .. } => ObjectStoreErrorKind::Other,
        }
    }

    /// Returns a safe message for users.
    pub fn public_message(&self) -> Cow<'static, str> {
        self.kind().public_message()
    }

    /// Returns the key of the object (or listed prefix) the failing operation
    /// targeted, when the failure is object-scoped.
    pub fn object_key(&self) -> Option<&str> {
        match self {
            Self::NotFound { object_key }
            | Self::InvalidKey { object_key, .. }
            | Self::InvalidRequest { object_key, .. }
            | Self::InvalidRange { object_key }
            | Self::PreconditionFailed { object_key }
            | Self::PermissionDenied { object_key, .. }
            | Self::StoredChecksumMissing { object_key }
            | Self::ChecksumMismatch { object_key }
            | Self::DifferentObject { object_key }
            | Self::Transport { object_key, .. } => Some(object_key),
            Self::BodyAborted(_) | Self::Unsupported(_) | Self::Configuration(_) => None,
        }
    }
}

/// The result type of every fallible function in this crate.
pub type Result<T> = std::result::Result<T, ObjectStoreError>;

/// The capability a store names when it cannot run a client-driven
/// multipart upload.
const CLIENT_MULTIPART_UPLOAD: &str = "client-driven multipart upload";

/// Returns the error for a store that cannot run a client-driven multipart
/// upload.
pub(crate) fn unsupported_multipart() -> ObjectStoreError {
    ObjectStoreError::Unsupported(CLIENT_MULTIPART_UPLOAD)
}

/// Returns a listing stream that reports `error` as its only item.
pub(crate) fn error_stream<T: Send + 'static>(
    error: ObjectStoreError,
) -> BoxStream<'static, Result<T>> {
    stream::once(std::future::ready(Err(error))).boxed()
}

/// Returns the error for input that the store refuses to send to `key`.
pub(crate) fn invalid_request(key: &str, message: &str) -> ObjectStoreError {
    ObjectStoreError::InvalidRequest {
        object_key: key.to_owned(),
        message: message.to_owned(),
    }
}

/// Defines the provider-independent durability and consistency boundary LoonFS relies on.
///
/// Implementations must satisfy the
/// [required guarantees](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#31-required-operations).
///
/// Direct reads are read-after-write consistent for each key.
#[async_trait]
pub trait ObjectStore: Send + Sync + Debug {
    /// Selects the checksum verified on upload and returned by `head`.
    /// Providers may store a checksum they compute or one combined from verified requests.
    fn checksum_algorithm(&self) -> ChecksumAlgorithm;

    /// Returns the identity of the objects that this store reads and writes,
    /// or `None` for a store whose objects exist only in this process, such
    /// as a store in memory.
    ///
    /// A store that wraps another store reads the same objects, so it
    /// returns the identity of the store it wraps.
    fn identity(&self) -> Option<StoreIdentity> {
        None
    }

    /// Reads metadata for one key, returning `None` when the object is absent.
    ///
    /// The returned compare token belongs to this exact observation. Invalid
    /// keys and provider failures are returned as [`ObjectStoreError`].
    async fn head(&self, key: &str) -> Result<Option<ObjectMetadata>>;

    /// Opens a provider multipart upload targeting `key`, whose eventual
    /// checksum covers the whole assembled object.
    ///
    /// This is the control half of a client-driven multipart upload: the
    /// bytes travel from the client straight to the provider under signed
    /// per-part capabilities, and the store only opens, closes, and abandons
    /// the upload. Stores that cannot express it return
    /// [`ObjectStoreError::Unsupported`].
    async fn create_multipart_upload(&self, key: &str) -> Result<String> {
        let _ = key;
        Err(unsupported_multipart())
    }

    /// Asks the provider to assemble `parts` into the object at `key`.
    ///
    /// `checksum` is supplied as a precondition where the
    /// provider honours one. It is not sufficient evidence on its own:
    /// Cloudflare R2 accepts a wrong claim, assembles the object, and
    /// reports the true checksum, so a caller must read the object's stored
    /// checksum back before believing anything about its bytes.
    ///
    /// The completion is create-only, so it never replaces an object that is
    /// already at `key`. An upload the provider no longer knows was consumed
    /// by an earlier completion or by an abort, and a completion refused
    /// because `key` is occupied usually follows an earlier completion whose
    /// response was lost, so both succeed. The object at `key` is the only
    /// evidence of what happened, and the caller checks its stored checksum.
    async fn complete_multipart_upload(
        &self,
        key: &str,
        provider_upload_id: &str,
        parts: &[MultipartPart],
        checksum: &Checksum,
    ) -> Result<()> {
        let (_, _, _, _) = (key, provider_upload_id, parts, checksum);
        Err(unsupported_multipart())
    }

    /// Abandons a provider multipart upload and the parts it accumulated.
    ///
    /// Aborting an upload that already completed is safe on every provider
    /// LoonFS supports: it succeeds and leaves the assembled object alone.
    /// An upload the provider has never heard of also succeeds, so cleanup
    /// can run without first proving what state it is cleaning up.
    async fn abort_multipart_upload(&self, key: &str, provider_upload_id: &str) -> Result<()> {
        let _ = (key, provider_upload_id);
        Err(unsupported_multipart())
    }

    /// Reads complete bytes and identity metadata from one self-consistent observation.
    ///
    /// Returns `None` when the object is absent; invalid keys and provider
    /// failures are returned as [`ObjectStoreError`].
    async fn get_with_metadata(&self, key: &str) -> Result<Option<ObjectBody>>;

    /// Reads an object as [`Self::get_with_metadata`] does, unless the
    /// object's compare token is `etag`.
    ///
    /// `etag` is the compare token that an earlier call returned for `key` in
    /// [`ObjectMetadata::etag`], which is the provider's ETag, or the object
    /// generation on GCS. Returns `None` when the object is absent, and
    /// [`GetIfChangedOutcome::Unchanged`] without the object's bytes when its
    /// compare token is still `etag`. The default reads the object and
    /// compares the compare tokens. Errors are returned as
    /// [`Self::get_with_metadata`] returns them.
    async fn get_if_changed(&self, key: &str, etag: &str) -> Result<Option<GetIfChangedOutcome>> {
        Ok(self
            .get_with_metadata(key)
            .await?
            .map(|body| GetIfChangedOutcome::from_body(body, etag)))
    }

    /// Reads a full object or one half-open byte range, returning `None` when absent.
    ///
    /// A range ending beyond the object is truncated; a descending range or
    /// start beyond the object returns [`ObjectStoreError::InvalidRange`]. A
    /// descending range is refused before existence is consulted, so absence
    /// never answers in its place.
    async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Option<Bytes>>;

    /// Writes bytes under the precondition that `mode` requests, which the
    /// provider enforces.
    ///
    /// Successful completion is immediately authoritative. A create-if-absent
    /// write sends the store's checksum for the provider to verify and store.
    /// Invalid keys, failed conditions, permission failures, and ambiguous
    /// transport failures are returned.
    async fn put(&self, key: &str, bytes: Bytes, mode: PutMode) -> Result<ObjectMetadata>;

    /// Writes a stream and returns the number of bytes stored.
    ///
    /// The object must not become visible until the complete body ends without error.
    /// Implementations consume the complete stream before reporting a failed
    /// precondition, allowing callers to finish checksums. A store that can't
    /// enforce `mode` atomically with completion for a multipart write returns
    /// [`ObjectStoreError::Unsupported`] rather than checking the key with a
    /// separate read. Failed multipart writes must be aborted.
    /// An in-memory store can implement it with [`crate::buffered::put_streamed`].
    async fn put_streamed(&self, key: &str, body: ByteStream, mode: PutMode) -> Result<u64>;

    /// Deletes a key idempotently and makes its absence immediately authoritative.
    ///
    /// Missing objects succeed; invalid keys, permission failures, and
    /// ambiguous transport failures are returned.
    async fn delete(&self, key: &str) -> Result<()>;

    /// Streams objects under `prefix` strictly after `start_after` in ascending
    /// key order, including modification times when the provider reports them.
    ///
    /// A caller's `prefix` ends with `/`. The Azure Blob Storage adapter
    /// leaves out an object whose key is `prefix` itself.
    ///
    /// A listed modification time differs from HEAD for the same unchanged
    /// object by less than one second. Collectors use the listed time.
    ///
    /// `start_after` is a durable key rather than a provider continuation
    /// token. Invalid prefixes, invalid resume keys, and listing failures
    /// arrive as stream items.
    fn list_entries_from_stream(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<ListedObject>>;

    /// Lists one page of the child prefixes directly under `prefix`, in
    /// ascending order.
    ///
    /// A child prefix is a key prefix one level below `prefix` that holds at
    /// least one object, and it ends with `/`: listing `a/` over the keys
    /// `a/b/1`, `a/b/c/2`, `a/d/3`, and `a/e` returns `a/b/` and `a/d/`. An
    /// object directly under `prefix` is not a child. `prefix` must be empty
    /// or end with `/`.
    ///
    /// The page starts strictly after `start_after`, which is a child prefix
    /// or the `next_cursor` of an earlier page, and holds at most `limit`
    /// children. When `next_cursor` is `None`, no child follows the page. One
    /// page costs one provider list request. A provider counts the objects
    /// directly under `prefix` against the same page size, so a page can hold
    /// fewer than `limit` children, or none, and still have a `next_cursor`.
    async fn list_child_prefixes(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: EffectiveLimit,
    ) -> Result<Page<String, String>>;

    /// Creates an immutable object and accepts an occupied key only when its stored
    /// checksum equals the checksum of `bytes`.
    ///
    /// The default sends one create. A provider store sends it again after a
    /// retryable transport failure, under one operation deadline. When the
    /// key is occupied, the write fails with
    /// [`ObjectStoreError::DifferentObject`] if the stored checksum differs,
    /// and with [`ObjectStoreError::StoredChecksumMissing`] if there's no
    /// stored checksum.
    async fn put_immutable_verified(&self, key: &str, bytes: Bytes) -> Result<ObjectMetadata> {
        let expected = Checksum::compute(self.checksum_algorithm(), &bytes);
        let created = self.put(key, bytes, PutMode::CreateIfAbsent).await;
        crate::immutable_write::verify_created(self, key, &expected, created).await
    }

    /// Creates `key` only when no object is present, and sends the create
    /// again after a retryable transport failure.
    ///
    /// The default sends one create. A provider store sends it again under
    /// one operation deadline. An earlier send may have written the object,
    /// so a create that was sent again and is then refused, because the key
    /// is occupied or for any other reason, reads the object, and succeeds
    /// when its bytes equal `bytes`. Any other object returns the refusal,
    /// which is [`ObjectStoreError::PreconditionFailed`] for an occupied
    /// key, as for a create that was sent once. When the key is empty, or
    /// the read fails, the write's outcome isn't known, and the call returns
    /// a transport failure.
    async fn put_if_absent_retried(&self, key: &str, bytes: Bytes) -> Result<ObjectMetadata> {
        self.put(key, bytes, PutMode::CreateIfAbsent).await
    }

    /// Creates `key` from `sources` in order followed by the pieces in `tail`.
    ///
    /// `expected` and source checksums use the store's algorithm.
    /// An occupied key succeeds only with an equal stored checksum, and
    /// otherwise fails as it does in [`Self::put_immutable_verified`].
    /// Missing or short sources fail the precondition before completion.
    /// An in-memory store can implement it with [`crate::buffered::assemble`].
    async fn assemble(
        &self,
        key: &str,
        sources: &[AssemblySource],
        tail: Vec<Bytes>,
        expected: &Checksum,
    ) -> Result<ObjectMetadata>;
}

/// Convenience methods that every [`ObjectStore`] has, built on its `put` and
/// `list_entries_from_stream` methods.
///
/// One blanket implementation covers every store, so no store can override
/// these methods, and a store that wraps another store implements only
/// [`ObjectStore`].
pub trait ObjectStoreExtension: ObjectStore {
    /// Streams keys under `prefix` in ascending lexicographic order.
    ///
    /// Invalid prefixes and listing failures arrive as stream items.
    fn list_prefix_stream(&self, prefix: &str) -> BoxStream<'static, Result<String>>;

    /// Streams keys under `prefix` strictly after `start_after` in ascending
    /// lexicographic order.
    ///
    /// `start_after` is a durable key rather than a provider continuation
    /// token. Invalid prefixes, invalid resume keys, and listing failures
    /// arrive as stream items.
    fn list_prefix_from_stream(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<String>>;

    /// Collects every key under `prefix` in the order returned by the provider.
    ///
    /// The operation fails if prefix validation or any streamed provider page fails.
    fn list_prefix(&self, prefix: &str) -> impl Future<Output = Result<Vec<String>>> + Send;

    /// Creates `key` only when no object is present.
    ///
    /// Existing objects return [`ObjectStoreError::PreconditionFailed`];
    /// invalid keys, permission failures, and transport failures are also returned.
    fn put_if_absent(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> impl Future<Output = Result<ObjectMetadata>> + Send;

    /// Replaces `key` only while its current opaque token equals `expected_etag`.
    ///
    /// A missing object or stale token returns
    /// [`ObjectStoreError::PreconditionFailed`]; invalid keys, permission
    /// failures, and transport failures are also returned.
    fn compare_and_swap(
        &self,
        key: &str,
        expected_etag: &str,
        bytes: Bytes,
    ) -> impl Future<Output = Result<ObjectMetadata>> + Send;

    /// Settles a create-only write of immutable bytes that failed with
    /// `conflict` because `key` is occupied.
    ///
    /// The stored object is accepted only when its stored checksum equals
    /// `expected`, the checksum of the bytes the writer sent, and otherwise
    /// the write fails as [`ObjectStore::put_immutable_verified`] does. A key
    /// that is empty again returns `conflict`.
    fn verify_occupied(
        &self,
        key: &str,
        expected: &Checksum,
        conflict: ObjectStoreError,
    ) -> impl Future<Output = Result<ObjectMetadata>> + Send;
}

impl<S: ObjectStore + ?Sized> ObjectStoreExtension for S {
    fn list_prefix_stream(&self, prefix: &str) -> BoxStream<'static, Result<String>> {
        self.list_prefix_from_stream(prefix, None)
    }

    fn list_prefix_from_stream(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<String>> {
        Box::pin(
            self.list_entries_from_stream(prefix, start_after)
                .map_ok(|entry| entry.key),
        )
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        self.list_prefix_stream(prefix).try_collect().await
    }

    async fn put_if_absent(&self, key: &str, bytes: Bytes) -> Result<ObjectMetadata> {
        self.put(key, bytes, PutMode::CreateIfAbsent).await
    }

    async fn compare_and_swap(
        &self,
        key: &str,
        expected_etag: &str,
        bytes: Bytes,
    ) -> Result<ObjectMetadata> {
        self.put(
            key,
            bytes,
            PutMode::CompareAndSwap {
                expected_etag: expected_etag.to_owned(),
            },
        )
        .await
    }

    async fn verify_occupied(
        &self,
        key: &str,
        expected: &Checksum,
        conflict: ObjectStoreError,
    ) -> Result<ObjectMetadata> {
        crate::immutable_write::verify_occupied(self, key, expected, conflict).await
    }
}

#[async_trait]
impl<T: ObjectStore + ?Sized> ObjectStore for Arc<T> {
    fn checksum_algorithm(&self) -> ChecksumAlgorithm {
        self.as_ref().checksum_algorithm()
    }

    fn identity(&self) -> Option<StoreIdentity> {
        self.as_ref().identity()
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMetadata>> {
        self.as_ref().head(key).await
    }

    async fn create_multipart_upload(&self, key: &str) -> Result<String> {
        self.as_ref().create_multipart_upload(key).await
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        provider_upload_id: &str,
        parts: &[MultipartPart],
        checksum: &Checksum,
    ) -> Result<()> {
        self.as_ref()
            .complete_multipart_upload(key, provider_upload_id, parts, checksum)
            .await
    }

    async fn abort_multipart_upload(&self, key: &str, provider_upload_id: &str) -> Result<()> {
        self.as_ref()
            .abort_multipart_upload(key, provider_upload_id)
            .await
    }

    async fn get_with_metadata(&self, key: &str) -> Result<Option<ObjectBody>> {
        self.as_ref().get_with_metadata(key).await
    }

    async fn get_if_changed(&self, key: &str, etag: &str) -> Result<Option<GetIfChangedOutcome>> {
        self.as_ref().get_if_changed(key, etag).await
    }

    async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Option<Bytes>> {
        self.as_ref().get(key, range).await
    }

    async fn put(&self, key: &str, bytes: Bytes, mode: PutMode) -> Result<ObjectMetadata> {
        self.as_ref().put(key, bytes, mode).await
    }

    async fn put_streamed(&self, key: &str, body: ByteStream, mode: PutMode) -> Result<u64> {
        self.as_ref().put_streamed(key, body, mode).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.as_ref().delete(key).await
    }

    fn list_entries_from_stream(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<ListedObject>> {
        self.as_ref().list_entries_from_stream(prefix, start_after)
    }

    async fn list_child_prefixes(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: EffectiveLimit,
    ) -> Result<Page<String, String>> {
        self.as_ref()
            .list_child_prefixes(prefix, start_after, limit)
            .await
    }

    async fn put_immutable_verified(&self, key: &str, bytes: Bytes) -> Result<ObjectMetadata> {
        self.as_ref().put_immutable_verified(key, bytes).await
    }

    async fn put_if_absent_retried(&self, key: &str, bytes: Bytes) -> Result<ObjectMetadata> {
        self.as_ref().put_if_absent_retried(key, bytes).await
    }

    async fn assemble(
        &self,
        key: &str,
        sources: &[AssemblySource],
        tail: Vec<Bytes>,
        expected: &Checksum,
    ) -> Result<ObjectMetadata> {
        self.as_ref().assemble(key, sources, tail, expected).await
    }
}

#[async_trait]
impl<T: ObjectStore + ?Sized> ObjectStore for &T {
    fn checksum_algorithm(&self) -> ChecksumAlgorithm {
        (*self).checksum_algorithm()
    }

    fn identity(&self) -> Option<StoreIdentity> {
        (*self).identity()
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMetadata>> {
        (*self).head(key).await
    }

    async fn create_multipart_upload(&self, key: &str) -> Result<String> {
        (*self).create_multipart_upload(key).await
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        provider_upload_id: &str,
        parts: &[MultipartPart],
        checksum: &Checksum,
    ) -> Result<()> {
        (*self)
            .complete_multipart_upload(key, provider_upload_id, parts, checksum)
            .await
    }

    async fn abort_multipart_upload(&self, key: &str, provider_upload_id: &str) -> Result<()> {
        (*self)
            .abort_multipart_upload(key, provider_upload_id)
            .await
    }

    async fn get_with_metadata(&self, key: &str) -> Result<Option<ObjectBody>> {
        (*self).get_with_metadata(key).await
    }

    async fn get_if_changed(&self, key: &str, etag: &str) -> Result<Option<GetIfChangedOutcome>> {
        (*self).get_if_changed(key, etag).await
    }

    async fn get(&self, key: &str, range: Option<ByteRange>) -> Result<Option<Bytes>> {
        (*self).get(key, range).await
    }

    async fn put(&self, key: &str, bytes: Bytes, mode: PutMode) -> Result<ObjectMetadata> {
        (*self).put(key, bytes, mode).await
    }

    async fn put_streamed(&self, key: &str, body: ByteStream, mode: PutMode) -> Result<u64> {
        (*self).put_streamed(key, body, mode).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        (*self).delete(key).await
    }

    fn list_entries_from_stream(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<ListedObject>> {
        (*self).list_entries_from_stream(prefix, start_after)
    }

    async fn list_child_prefixes(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: EffectiveLimit,
    ) -> Result<Page<String, String>> {
        (*self)
            .list_child_prefixes(prefix, start_after, limit)
            .await
    }

    async fn put_immutable_verified(&self, key: &str, bytes: Bytes) -> Result<ObjectMetadata> {
        (*self).put_immutable_verified(key, bytes).await
    }

    async fn put_if_absent_retried(&self, key: &str, bytes: Bytes) -> Result<ObjectMetadata> {
        (*self).put_if_absent_retried(key, bytes).await
    }

    async fn assemble(
        &self,
        key: &str,
        sources: &[AssemblySource],
        tail: Vec<Bytes>,
        expected: &Checksum,
    ) -> Result<ObjectMetadata> {
        (*self).assemble(key, sources, tail, expected).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;
    use std::sync::atomic::{AtomicBool, Ordering};

    const POISON_PROVIDER_DETAIL: &str = "<Error>AccessDenied</Error> \
        arn:aws:iam::123456789012:role/private-role private-bucket \
        namespaces/customer-a/boundary.json x-amz-request-id=provider-request \
        x-amz-id-2=provider-host-id AKIAEXAMPLE";

    #[test]
    fn public_permission_message_drops_every_provider_marker() {
        let error = ObjectStoreError::PermissionDenied {
            object_key: "namespaces/customer-a/boundary.json".to_owned(),
            message: POISON_PROVIDER_DETAIL.to_owned(),
        };

        let public = error.public_message();
        assert_eq!(
            public,
            "object-store permission denied; verify that the selected credentials can access the configured bucket and key prefix"
        );
        for marker in [
            "<Error>AccessDenied</Error>",
            "arn:aws:iam::123456789012:role/private-role",
            "private-bucket",
            "namespaces/customer-a/boundary.json",
            "x-amz-request-id=provider-request",
            "x-amz-id-2=provider-host-id",
            "AKIAEXAMPLE",
        ] {
            assert!(!public.contains(marker), "public message leaked {marker}");
        }
    }

    #[test]
    fn retryable_transport_has_a_distinct_public_projection() {
        let retryable = ObjectStoreError::retryable_transport("private-key", "provider timeout");
        let protocol = ObjectStoreError::transport("private-key", "malformed response");

        assert_eq!(retryable.kind(), ObjectStoreErrorKind::RetryableTransport);
        assert_eq!(protocol.kind(), ObjectStoreErrorKind::Other);
        assert_ne!(retryable.public_message(), protocol.public_message());
    }

    #[derive(Debug)]
    struct ListOverrideStore {
        resume_reached: Arc<AtomicBool>,
    }

    #[async_trait]
    impl ObjectStore for ListOverrideStore {
        fn checksum_algorithm(&self) -> loonfs_types::ChecksumAlgorithm {
            loonfs_types::ChecksumAlgorithm::Crc64nvme
        }

        async fn put_streamed(
            &self,
            key: &str,
            body: crate::ByteStream,
            mode: crate::PutMode,
        ) -> crate::Result<u64> {
            crate::buffered::put_streamed(self, key, body, mode).await
        }

        async fn assemble(
            &self,
            key: &str,
            sources: &[crate::AssemblySource],
            tail: Vec<bytes::Bytes>,
            expected: &loonfs_types::Checksum,
        ) -> Result<ObjectMetadata> {
            crate::buffered::assemble(self, key, sources, tail, expected).await
        }

        async fn head(&self, _key: &str) -> Result<Option<ObjectMetadata>> {
            Ok(None)
        }

        async fn get_with_metadata(&self, _key: &str) -> Result<Option<ObjectBody>> {
            Ok(None)
        }

        async fn get(&self, _key: &str, _range: Option<ByteRange>) -> Result<Option<Bytes>> {
            Ok(None)
        }

        async fn put(&self, key: &str, _bytes: Bytes, _mode: PutMode) -> Result<ObjectMetadata> {
            Err(ObjectStoreError::PreconditionFailed {
                object_key: key.to_owned(),
            })
        }

        async fn delete(&self, _key: &str) -> Result<()> {
            Ok(())
        }

        fn list_entries_from_stream(
            &self,
            _prefix: &str,
            _start_after: Option<&str>,
        ) -> BoxStream<'static, Result<ListedObject>> {
            self.resume_reached.store(true, Ordering::SeqCst);
            Box::pin(stream::iter([Ok(ListedObject {
                key: "resumed".to_owned(),
                last_modified_at_ms: None,
                size_bytes: 0,
            })]))
        }

        async fn list_child_prefixes(
            &self,
            _prefix: &str,
            _start_after: Option<&str>,
            _limit: EffectiveLimit,
        ) -> Result<Page<String, String>> {
            Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            })
        }
    }

    #[tokio::test]
    async fn arc_and_reference_stores_forward_start_after_listing() {
        let arc_reached = Arc::new(AtomicBool::new(false));
        let store: Arc<dyn ObjectStore> = Arc::new(ListOverrideStore {
            resume_reached: Arc::clone(&arc_reached),
        });
        let arc_keys = <Arc<dyn ObjectStore> as ObjectStoreExtension>::list_prefix_from_stream(
            &store,
            "prefix/",
            Some("prefix/key"),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("Arc resume should succeed");
        assert_eq!(arc_keys, vec!["resumed"]);
        assert!(arc_reached.load(Ordering::SeqCst));

        let reference_reached = Arc::new(AtomicBool::new(false));
        let concrete = ListOverrideStore {
            resume_reached: Arc::clone(&reference_reached),
        };
        let reference_keys = <&ListOverrideStore as ObjectStoreExtension>::list_prefix_from_stream(
            &&concrete,
            "prefix/",
            Some("prefix/key"),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("reference resume should succeed");
        assert_eq!(reference_keys, vec!["resumed"]);
        assert!(reference_reached.load(Ordering::SeqCst));
    }
}
