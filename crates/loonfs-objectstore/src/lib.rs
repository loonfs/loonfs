//! The LoonFS object-store boundary.
//!
//! LoonFS assumes only the narrow provider contract defined in the format spec
//! (create-if-absent, compare-and-swap, read-after-write visibility, and prefix
//! listing). This crate defines that boundary: the [`ObjectStore`] trait,
//! provider adapters for S3, Cloudflare R2, Google Cloud Storage, Azure Blob Storage, and the local filesystem, the durable key layout in [`keys`] and
//! [`layout`], and the contract probe in [`probe`] that proves a configured
//! store honors that contract (the same checks the conformance suite runs
//! against real providers).
//!
//! Namespace semantics don't belong here: the crate reads, writes, and lists
//! objects by key, and `loonfs-core` gives the keys their meaning.

#![warn(missing_docs)]

mod assembly;
mod attempts;
mod aws_credentials;
pub mod azure_blob;
pub mod buffered;
mod checksum_header;
mod clock;
mod configured;
mod endpoint;
pub mod gcs;
mod immutable_write;
pub mod keys;
mod keyspace;
pub mod layout;
pub mod local_fs_store;
pub mod metrics;
pub mod object_store;
pub mod presign;
pub mod probe;
mod provider_error;
mod provider_limits;
mod provider_object_store;
mod retry;
pub mod s3_compatible;
mod signed_request;
mod signed_upload;
mod store_config;
mod store_io_runtime;
#[cfg(test)]
mod test_support;
mod transfer_timeouts;

pub use configured::{ConfiguredObjectStore, ConfiguredObjectStoreKind};
#[cfg(feature = "test-support")]
pub use immutable_write::create_retried_through_put;
pub use object_store::{
    required_checksum, required_etag, AssemblySource, ByteRange, ByteStream, GetIfChangedOutcome,
    ListedObject, MultipartPart, ObjectBody, ObjectMetadata, ObjectStore, ObjectStoreError,
    ObjectStoreErrorKind, ObjectStoreExtension, PutMode, Result, SharedObjectStore, StoreIdentity,
};
pub use probe::{run_store_contract_probe, StoreProbeCheck, StoreProbeOutcome, StoreProbeReport};
pub use provider_limits::{
    PROVIDER_ATTEMPT_TIMEOUT, PROVIDER_CONNECT_TIMEOUT, PROVIDER_MAX_MULTIPART_PARTS,
    PROVIDER_MAX_MULTIPART_PART_BYTES, PROVIDER_MAX_RETRY_BACKOFF,
    PROVIDER_MIN_MULTIPART_PART_BYTES, PROVIDER_MULTIPART_PARTS_IN_FLIGHT,
    PROVIDER_MULTIPART_PART_BYTES, PROVIDER_MULTIPART_THRESHOLD_BYTES, PROVIDER_OPERATION_DEADLINE,
    PROVIDER_PUBLICATION_REQUEST_BOUND, PROVIDER_TRANSFER_ATTEMPT_TIMEOUT,
};
pub use provider_object_store::ProviderObjectStore;
pub use store_config::{
    AwsS3Credentials, AzureBlobCredentials, CloudflareR2Credentials, GcpGcsCredentials,
    StoreConfig, ACCESS_KEY_ID_ENV, GOOGLE_APPLICATION_CREDENTIALS_ENV, SECRET_ACCESS_KEY_ENV,
};
