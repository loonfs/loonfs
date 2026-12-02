//! Presigner for S3-compatible providers (AWS S3, Cloudflare R2).

use super::{
    DirectGetIssuer, DirectMultipartIssuer, DirectPutIssuer, PresignedCopyPartRequest,
    PresignedGetRequest, PresignedPartRequest, PresignedPutRequest, PresignedUrl,
};
use crate::aws_credentials::{
    aws_credentials_source, AwsSigningCredentials, SharedAwsCredentialsSource,
};
use crate::checksum_header::encode_base64_checksum;
use crate::endpoint::{parse_endpoint_url, virtual_hosted_authority};
use crate::keyspace::KeyScope;
use crate::object_store::{invalid_request, Result};
use crate::presign::v4::{
    percent_encode_path, percent_encode_segment, presign_v4, signing_dates, unix_ms, V4Endpoint,
    V4RequestParts, V4Scheme,
};
use crate::ObjectStoreError;
use async_trait::async_trait;
use loonfs_types::crypto::hmac_sha256;
use loonfs_types::format::hex::hex_encode_bytes;
use loonfs_types::{Checksum, ChecksumAlgorithm};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

const S3_CREATE_ONLY_HEADER: &str = "if-none-match";
pub(crate) const S3_IF_MATCH_HEADER: &str = "if-match";
const S3_COPY_SOURCE_HEADER: &str = "x-amz-copy-source";
const S3_COPY_SOURCE_RANGE_HEADER: &str = "x-amz-copy-source-range";
const S3_COPY_SOURCE_IF_MATCH_HEADER: &str = "x-amz-copy-source-if-match";
pub(crate) const S3_CRC64NVME_CHECKSUM_HEADER: &str = "x-amz-checksum-crc64nvme";
const S3_CHECKSUM_ALGORITHM_HEADER: &str = "x-amz-checksum-algorithm";
/// Requests a full-object checksum for multipart uploads.
///
/// Cloudflare R2 does not return `x-amz-checksum-type`, so the checksum type
/// must be set when the multipart upload starts.
const S3_CHECKSUM_TYPE_HEADER: &str = "x-amz-checksum-type";
const S3_FULL_OBJECT_CHECKSUM_TYPE: &str = "FULL_OBJECT";
const S3_CRC64NVME_ALGORITHM: &str = "CRC64NVME";
/// Asks S3-family `HeadObject` to report the object's stored checksum.
pub(crate) const S3_CHECKSUM_MODE_HEADER: &str = "x-amz-checksum-mode";
/// AWS S3's documented maximum for a single `PutObject`: 5 GiB. A larger
/// object has to be uploaded in parts.
///
/// Amazon S3 user guide, "Uploading objects": the largest object that can be
/// uploaded in a single PUT is 5 GB, and the provider returns
/// `EntityTooLarge` above it.
pub const AWS_S3_MAX_DIRECT_PUT_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// Cloudflare R2's documented maximum for a single-part upload: 5 MiB less
/// than 5 GiB.
///
/// Cloudflare R2's documented limit is "Maximum upload size: 5 GiB
/// (single-part)", whose footnote gives the exact figure as 5 MiB below 5 GiB
/// (4.995 GiB). R2's ceiling is the smaller of the two S3-compatible providers,
/// so it is stated separately rather than assumed equal to AWS's.
pub const CLOUDFLARE_R2_MAX_DIRECT_PUT_BYTES: u64 = 5 * 1024 * 1024 * 1024 - 5 * 1024 * 1024;

/// Supplies SigV4 endpoint addressing and signing policy for S3-compatible URLs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3PresignerConfig {
    /// Bucket incorporated into the signed request target.
    pub bucket: String,
    /// SigV4 region incorporated into the credential scope.
    pub region: String,
    /// S3-compatible endpoint override, or `None` for the regional AWS endpoint.
    pub endpoint_url: Option<String>,
    /// Logical prefix prepended before the object key is encoded and signed.
    pub key_prefix: Option<String>,
    /// Selects path-style bucket addressing instead of virtual-hosted style.
    pub force_path_style: bool,
    /// This endpoint's documented maximum for a single PUT, reported by
    /// [`DirectPutIssuer::max_content_bytes`]. The S3-compatible providers
    /// do not agree on it, so each names its own
    /// ([`AWS_S3_MAX_DIRECT_PUT_BYTES`], [`CLOUDFLARE_R2_MAX_DIRECT_PUT_BYTES`]).
    pub direct_put_max_content_bytes: u64,
}

/// Creates SigV4 signed URLs for S3-compatible providers.
#[derive(Debug, Clone)]
pub struct S3CompatiblePresigner {
    config: S3PresignerConfig,
    key_scope: KeyScope,
    credentials: SharedAwsCredentialsSource,
}

/// One request to sign: its method, its object, the query parameters that
/// select its operation, and the headers its signature covers.
struct SigningRequestParts<'a> {
    method: &'static str,
    object_key: &'a str,
    operation_query: BTreeMap<String, String>,
    required_headers: BTreeMap<String, String>,
}

impl S3CompatiblePresigner {
    /// Creates a presigner after validating its configuration.
    ///
    /// The presigner and provider client use the same key-prefix normalization
    /// so they address the same object.
    ///
    /// Blank required values and an unusable key prefix fail immediately;
    /// endpoint, content, expiry, and signing-time failures are reported when
    /// [`DirectPutIssuer::presign_put`] runs.
    pub fn new(config: S3PresignerConfig, credentials: crate::AwsS3Credentials) -> Result<Self> {
        let source = aws_credentials_source(&credentials, &config.region)?;
        let key_scope = KeyScope::new(config.key_prefix.as_deref())?;
        Ok(Self::with_credentials(config, key_scope, source))
    }

    /// Creates a presigner that scopes keys with `key_scope`, the scope of the
    /// store it signs for.
    pub(crate) fn with_credentials(
        config: S3PresignerConfig,
        key_scope: KeyScope,
        credentials: SharedAwsCredentialsSource,
    ) -> Self {
        Self {
            config,
            key_scope,
            credentials,
        }
    }

    /// Signs a create-only PUT whose CRC-64/NVME the provider verifies and
    /// stores.
    pub(crate) async fn presign_create_checked(
        &self,
        key: &str,
        checksum: &Checksum,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        self.presign_conditional_put(key, checksum, (S3_CREATE_ONLY_HEADER, "*"), ttl, now)
            .await
    }

    /// Signs a PUT that replaces the object only while its ETag is
    /// `expected_etag`, and whose CRC-64/NVME the provider verifies and
    /// stores.
    pub(crate) async fn presign_compare_and_swap_checked(
        &self,
        key: &str,
        checksum: &Checksum,
        expected_etag: &str,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        self.presign_conditional_put(key, checksum, (S3_IF_MATCH_HEADER, expected_etag), ttl, now)
            .await
    }

    /// Signs a PUT under one `condition` header, with the object's
    /// CRC-64/NVME. The checksum header is signed with the condition header,
    /// because S3 rejects an `x-amz-` header that is present but unsigned.
    async fn presign_conditional_put(
        &self,
        key: &str,
        checksum: &Checksum,
        condition: (&str, &str),
        ttl: Duration,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        let required_headers = BTreeMap::from([
            (condition.0.to_owned(), condition.1.to_owned()),
            (
                S3_CRC64NVME_CHECKSUM_HEADER.to_owned(),
                base64_crc64nvme(key, checksum)?,
            ),
        ]);
        self.presign(
            SigningRequestParts {
                method: "PUT",
                object_key: key,
                operation_query: BTreeMap::new(),
                required_headers,
            },
            ttl,
            now,
        )
        .await
    }

    /// Signs a `HeadObject` that asks the provider to report the object's
    /// stored full-object checksum.
    ///
    /// `GetObjectAttributes` would return the same result on AWS S3 and
    /// return 501 on Cloudflare R2, so the head is the only portable surface
    /// and the only one this crate signs.
    pub(crate) async fn presign_head(
        &self,
        object_key: &str,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        self.presign(
            SigningRequestParts {
                method: "HEAD",
                object_key,
                operation_query: BTreeMap::new(),
                required_headers: BTreeMap::from([(
                    S3_CHECKSUM_MODE_HEADER.to_owned(),
                    "ENABLED".to_owned(),
                )]),
            },
            ttl,
            now,
        )
        .await
    }

    /// Signs `CreateMultipartUpload` for an object whose checksum will cover
    /// the whole assembly.
    pub(crate) async fn presign_create_multipart(
        &self,
        object_key: &str,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        let required_headers = BTreeMap::from([
            (
                S3_CHECKSUM_ALGORITHM_HEADER.to_owned(),
                S3_CRC64NVME_ALGORITHM.to_owned(),
            ),
            (
                S3_CHECKSUM_TYPE_HEADER.to_owned(),
                S3_FULL_OBJECT_CHECKSUM_TYPE.to_owned(),
            ),
        ]);
        self.presign(
            SigningRequestParts {
                method: "POST",
                object_key,
                operation_query: BTreeMap::from([("uploads".to_owned(), String::new())]),
                required_headers,
            },
            ttl,
            now,
        )
        .await
    }

    /// Signs `UploadPartCopy` of `request.source_range` of the object at
    /// `request.source_key` into part `request.part_number` of the upload at
    /// `request.object_key`, copied only while the source's ETag is
    /// `request.source_etag` when one is given.
    pub(crate) async fn presign_copy_part(
        &self,
        request: PresignedCopyPartRequest<'_>,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        let scoped_key = self.key_scope.object_key(request.source_key)?;
        let source_range = request.source_range.http_range_header().ok_or_else(|| {
            invalid_request(
                request.object_key,
                "a part copy needs a nonempty source range",
            )
        })?;
        let mut required_headers = BTreeMap::from([
            (
                S3_COPY_SOURCE_HEADER.to_owned(),
                format!(
                    "{}/{}",
                    percent_encode_segment(&self.config.bucket),
                    percent_encode_path(&scoped_key)
                ),
            ),
            (S3_COPY_SOURCE_RANGE_HEADER.to_owned(), source_range),
        ]);
        if let Some(etag) = request.source_etag {
            required_headers.insert(S3_COPY_SOURCE_IF_MATCH_HEADER.to_owned(), etag.to_owned());
        }
        self.presign(
            SigningRequestParts {
                method: "PUT",
                object_key: request.object_key,
                operation_query: BTreeMap::from([
                    ("partNumber".to_owned(), request.part_number.to_string()),
                    ("uploadId".to_owned(), request.provider_upload_id.to_owned()),
                ]),
                required_headers,
            },
            request.ttl,
            now,
        )
        .await
    }

    /// Signs `AbortMultipartUpload`, the cleanup a terminated session runs.
    pub(crate) async fn presign_abort_multipart(
        &self,
        object_key: &str,
        provider_upload_id: &str,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        self.presign(
            SigningRequestParts {
                method: "DELETE",
                object_key,
                operation_query: BTreeMap::from([(
                    "uploadId".to_owned(),
                    provider_upload_id.to_owned(),
                )]),
                required_headers: BTreeMap::new(),
            },
            ttl,
            now,
        )
        .await
    }

    /// Signs a create-only `CompleteMultipartUpload` that includes the
    /// whole-object checksum.
    ///
    /// AWS S3 treats that checksum as a precondition and refuses to assemble
    /// an object that does not match it. Cloudflare R2 accepts the request
    /// and stores the true checksum instead, so R2 completions read the
    /// object's stored checksum before accepting it.
    pub(crate) async fn presign_complete_multipart(
        &self,
        object_key: &str,
        provider_upload_id: &str,
        checksum: &Checksum,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        let mut required_headers = BTreeMap::new();
        required_headers.insert(
            S3_CRC64NVME_CHECKSUM_HEADER.to_owned(),
            base64_crc64nvme(object_key, checksum)?,
        );
        required_headers.insert(S3_CREATE_ONLY_HEADER.to_owned(), "*".to_owned());
        self.presign(
            SigningRequestParts {
                method: "POST",
                object_key,
                operation_query: BTreeMap::from([(
                    "uploadId".to_owned(),
                    provider_upload_id.to_owned(),
                )]),
                required_headers,
            },
            ttl,
            now,
        )
        .await
    }

    async fn signing_credentials(
        &self,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<AwsSigningCredentials> {
        let valid_until = now.checked_add(ttl).ok_or_else(|| {
            ObjectStoreError::Configuration(
                "presigned URL lifetime exceeds AWS credential expiry".to_owned(),
            )
        })?;
        self.credentials.credentials_for(valid_until).await
    }

    /// Signs one request with credentials that are valid for `ttl` from
    /// `now`, with any operation-selecting query parameters folded into the
    /// canonical query alongside the credential ones.
    ///
    /// The multipart operations are addressed by query parameter rather than
    /// by path (`?uploads`, `?uploadId=`, `?partNumber=`), so they have to
    /// participate in the signature or the provider computes a different one.
    async fn presign(
        &self,
        request: SigningRequestParts<'_>,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        let credentials = self.signing_credentials(ttl, now).await?;
        if credentials.expires_at.is_some_and(|expiry| expiry <= now) {
            return Err(ObjectStoreError::Configuration(
                "resolved AWS signing credentials have expired".to_owned(),
            ));
        }
        let object_key = request.object_key;
        let endpoint = self.endpoint(object_key)?;
        let dates = signing_dates(object_key, now)?;
        let credential_scope = format!(
            "{}/{}/s3/aws4_request",
            dates.short_date, self.config.region
        );
        let credential = format!(
            "{}/{}",
            credentials.access_key_id.expose(),
            credential_scope
        );
        let mut extra_query = BTreeMap::new();
        if let Some(token) = &credentials.session_token {
            extra_query.insert("X-Amz-Security-Token".to_owned(), token.expose().to_owned());
        }
        let signing_key = signing_key(
            credentials.secret_access_key.expose(),
            &dates.short_date,
            &self.config.region,
        );
        let mut signed = presign_v4(
            V4Scheme {
                algorithm: "AWS4-HMAC-SHA256",
                query_prefix: "X-Amz",
                credential,
                credential_scope,
                extra_query,
                signing_dates: dates,
            },
            endpoint,
            request.method,
            V4RequestParts {
                object_key,
                operation_query: request.operation_query,
                required_headers: request.required_headers,
            },
            ttl,
            now,
            async |message| Ok(hex_encode_bytes(&hmac_sha256(&signing_key, message))),
        )
        .await?;
        // AWS also expires the capability when its session credentials expire.
        // Report that effective lifetime even when refresh returned the same
        // still-valid credentials; rotation must not make issuance unavailable.
        if let Some(expiry) = credentials.expires_at {
            signed.expires_at_ms = signed.expires_at_ms.min(unix_ms(object_key, expiry)?);
        }
        Ok(signed)
    }

    fn endpoint(&self, object_key: &str) -> Result<V4Endpoint> {
        let scoped_key = self.key_scope.object_key(object_key)?;
        let encoded_key = percent_encode_path(&scoped_key);

        match self.config.endpoint_url.as_deref() {
            Some(endpoint_url) => {
                let parsed = parse_endpoint_url(endpoint_url)?;
                let base_path = if parsed.path.is_empty() {
                    String::new()
                } else {
                    format!("/{}", parsed.path)
                };
                if self.config.force_path_style {
                    Ok(V4Endpoint {
                        scheme: parsed.scheme.to_owned(),
                        host: parsed.authority.to_owned(),
                        canonical_uri: format!(
                            "{}/{}/{}",
                            base_path,
                            percent_encode_segment(&self.config.bucket),
                            encoded_key
                        ),
                    })
                } else {
                    Ok(V4Endpoint {
                        scheme: parsed.scheme.to_owned(),
                        host: virtual_hosted_authority(&self.config.bucket, parsed.authority),
                        canonical_uri: format!("{}/{}", base_path, encoded_key),
                    })
                }
            }
            None => {
                let scheme = "https".to_owned();
                if self.config.force_path_style {
                    Ok(V4Endpoint {
                        scheme,
                        host: format!("s3.{}.amazonaws.com", self.config.region),
                        canonical_uri: format!(
                            "/{}/{}",
                            percent_encode_segment(&self.config.bucket),
                            encoded_key
                        ),
                    })
                } else {
                    Ok(V4Endpoint {
                        scheme,
                        host: format!(
                            "{}.s3.{}.amazonaws.com",
                            self.config.bucket, self.config.region
                        ),
                        canonical_uri: format!("/{encoded_key}"),
                    })
                }
            }
        }
    }
}

#[async_trait]
impl DirectPutIssuer for S3CompatiblePresigner {
    fn max_content_bytes(&self) -> u64 {
        self.config.direct_put_max_content_bytes
    }

    async fn presign_put(
        &self,
        request: PresignedPutRequest<'_>,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        self.presign(
            SigningRequestParts {
                method: "PUT",
                object_key: request.object_key,
                operation_query: BTreeMap::new(),
                required_headers: BTreeMap::from([(
                    S3_CREATE_ONLY_HEADER.to_owned(),
                    "*".to_owned(),
                )]),
            },
            request.ttl,
            now,
        )
        .await
    }
}

#[async_trait]
impl DirectMultipartIssuer for S3CompatiblePresigner {
    async fn presign_multipart_part(
        &self,
        request: PresignedPartRequest<'_>,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        if request.part_number == 0 {
            return Err(invalid_request(
                request.object_key,
                "part numbers start at one",
            ));
        }
        // No create-only header here, deliberately. A part is not the object:
        // re-uploading one is how a client retries a failed transfer, and both
        // providers take the last write and follow it with the checksum.
        self.presign(
            SigningRequestParts {
                method: "PUT",
                object_key: request.object_key,
                operation_query: BTreeMap::from([
                    ("partNumber".to_owned(), request.part_number.to_string()),
                    ("uploadId".to_owned(), request.provider_upload_id.to_owned()),
                ]),
                required_headers: BTreeMap::from([(
                    S3_CRC64NVME_CHECKSUM_HEADER.to_owned(),
                    base64_crc64nvme(request.object_key, request.checksum)?,
                )]),
            },
            request.ttl,
            now,
        )
        .await
    }
}

#[async_trait]
impl DirectGetIssuer for S3CompatiblePresigner {
    async fn presign_get(
        &self,
        request: PresignedGetRequest<'_>,
        now: SystemTime,
    ) -> Result<PresignedUrl> {
        self.presign(
            SigningRequestParts {
                method: "GET",
                object_key: request.object_key,
                operation_query: BTreeMap::new(),
                required_headers: request.signed_headers(),
            },
            request.ttl,
            now,
        )
        .await
    }
}

/// Converts a CRC-64/NVME into the base64 spelling the S3 family signs.
pub(crate) fn base64_crc64nvme(key: &str, checksum: &Checksum) -> Result<String> {
    if checksum.algorithm() != ChecksumAlgorithm::Crc64nvme {
        return Err(invalid_request(
            key,
            "multipart uploads are checksummed with crc64nvme",
        ));
    }
    Ok(encode_base64_checksum(checksum))
}

fn signing_key(secret: &str, date: &str, region: &str) -> Vec<u8> {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    hmac_sha256(&k_service, b"aws4_request")
}

#[cfg(test)]
mod tests {
    use super::{S3CompatiblePresigner, S3PresignerConfig, AWS_S3_MAX_DIRECT_PUT_BYTES};
    use crate::aws_credentials::{
        AwsCredentialsSource, AwsSigningCredentials, ObjectStoreAwsCredentialProvider,
        SharedAwsCredentialsSource,
    };
    use crate::keyspace::KeyScope;
    use crate::presign::{
        DirectGetIssuer, DirectPutIssuer, PresignedCopyPartRequest, PresignedGetRequest,
        PresignedPutRequest,
    };
    use crate::{AwsS3Credentials, ByteRange, ObjectStoreError};
    use async_trait::async_trait;
    use object_store::client::CredentialProvider;
    use std::assert_matches;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    const CONTENT_KEY: &str = "namespaces/demo/content/con_0123456789abcdef0123456789abcdef";
    /// The bytes a read grant names: a resume from byte 10 of a 39-byte
    /// reference.
    const GRANT: ByteRange = ByteRange {
        start_inclusive: 10,
        end_exclusive: 39,
    };

    const FIXTURE_ACCESS_KEY_ID: &str = "AKIAIOSFODNN7EXAMPLE";
    const FIXTURE_SECRET_ACCESS_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const FIXTURE_SESSION_TOKEN: &str = "FwoGZXIvYXdzEBYaDEZJWFRVUkVUT0tFTg==";

    #[derive(Debug, Default)]
    struct RotatingCredentialsSource {
        next: AtomicUsize,
    }

    #[async_trait]
    impl AwsCredentialsSource for RotatingCredentialsSource {
        async fn credentials(&self) -> Result<AwsSigningCredentials, ObjectStoreError> {
            let version = self.next.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(AwsSigningCredentials {
                access_key_id: format!("rotating-access-{version}").into(),
                secret_access_key: format!("rotating-secret-{version}").into(),
                session_token: None,
                expires_at: None,
            })
        }
    }

    #[derive(Debug)]
    struct ExpiringCredentialsSource(std::time::SystemTime);

    #[async_trait]
    impl AwsCredentialsSource for ExpiringCredentialsSource {
        async fn credentials(&self) -> Result<AwsSigningCredentials, ObjectStoreError> {
            Ok(AwsSigningCredentials {
                access_key_id: "expiring-access".into(),
                secret_access_key: "expiring-secret".into(),
                session_token: Some("expiring-token".into()),
                expires_at: Some(self.0),
            })
        }
    }

    #[derive(Debug)]
    struct LifetimeAwareSource(std::time::SystemTime);

    #[async_trait]
    impl AwsCredentialsSource for LifetimeAwareSource {
        async fn credentials(&self) -> Result<AwsSigningCredentials, ObjectStoreError> {
            Err(ObjectStoreError::Configuration(
                "test source requires the requested signing lifetime".to_owned(),
            ))
        }

        async fn credentials_for(
            &self,
            valid_until: std::time::SystemTime,
        ) -> Result<AwsSigningCredentials, ObjectStoreError> {
            assert_eq!(valid_until, self.0);
            ExpiringCredentialsSource(self.0).credentials().await
        }
    }

    #[tokio::test]
    async fn presigner_supplies_the_requested_lifetime_to_the_shared_source() {
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let signer = S3CompatiblePresigner::with_credentials(
            presigner_config(),
            KeyScope::default(),
            Arc::new(LifetimeAwareSource(now + Duration::from_secs(900))),
        );
        signer
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: GRANT,
                    ttl: Duration::from_secs(900),
                },
                now,
            )
            .await
            .expect("refreshed lifetime");
    }

    #[tokio::test]
    async fn presigned_capabilities_report_effective_credential_expiry_without_rejecting_valid_keys(
    ) {
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let expiry = now + Duration::from_secs(300);
        let signer = S3CompatiblePresigner::with_credentials(
            presigner_config(),
            KeyScope::default(),
            Arc::new(ExpiringCredentialsSource(expiry)),
        );
        let signed = signer
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: GRANT,
                    ttl: Duration::from_secs(300),
                },
                now,
            )
            .await
            .expect("URL fits credential lifetime");
        assert!(signed.url.contains("X-Amz-Expires=300"));
        assert_eq!(signed.expires_at_ms, 1_700_000_300_000);
        let signed = signer
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: GRANT,
                    ttl: Duration::from_secs(900),
                },
                now,
            )
            .await
            .expect("still-valid credentials can issue a shorter-lived URL");
        assert!(signed.url.contains("X-Amz-Expires=900"));
        assert_eq!(signed.expires_at_ms, 1_700_000_300_000);
        let signed = signer
            .presign_put(
                PresignedPutRequest {
                    object_key: CONTENT_KEY,
                    ttl: Duration::from_secs(900),
                },
                now,
            )
            .await
            .expect("uploads also report effective expiry");
        assert_eq!(signed.expires_at_ms, 1_700_000_300_000);
        let signed = signer
            .presign_head(CONTENT_KEY, Duration::from_secs(60), now)
            .await
            .expect("shorter requested lifetime is preserved");
        assert_eq!(signed.expires_at_ms, 1_700_000_060_000);
        signer
            .presign_head(CONTENT_KEY, Duration::from_secs(1), expiry)
            .await
            .expect_err("a capability signed at the credential expiry should be refused");
        signer
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: GRANT,
                    ttl: Duration::ZERO,
                },
                now,
            )
            .await
            .expect_err("a zero lifetime should be refused");
        signer
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: GRANT,
                    ttl: Duration::MAX,
                },
                now,
            )
            .await
            .expect_err("a lifetime past the maximum should be refused");
    }

    fn presigner_config() -> S3PresignerConfig {
        S3PresignerConfig {
            bucket: "bucket".to_owned(),
            region: "us-east-1".to_owned(),
            endpoint_url: None,
            key_prefix: None,
            force_path_style: false,
            direct_put_max_content_bytes: AWS_S3_MAX_DIRECT_PUT_BYTES,
        }
    }

    fn presigner(key_prefix: Option<&str>, endpoint_url: Option<&str>) -> S3CompatiblePresigner {
        S3CompatiblePresigner::new(
            S3PresignerConfig {
                bucket: "bucket".to_owned(),
                region: endpoint_url.map_or("us-east-1", |_| "us-east-2").to_owned(),
                endpoint_url: endpoint_url.map(ToOwned::to_owned),
                key_prefix: key_prefix.map(ToOwned::to_owned),
                force_path_style: false,
                direct_put_max_content_bytes: AWS_S3_MAX_DIRECT_PUT_BYTES,
            },
            AwsS3Credentials::Static {
                access_key_id: "access".into(),
                secret_access_key: "secret".into(),
                session_token: None,
            },
        )
        .expect("signer")
    }

    #[tokio::test]
    async fn a_checked_create_signs_its_checksum_header_with_the_create_only_header() {
        let checksum = loonfs_types::Checksum::crc64nvme(b"assembled bytes");
        let signed = presigner(Some("tenant-a"), None)
            .presign_create_checked(
                CONTENT_KEY,
                &checksum,
                Duration::from_secs(900),
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .await
            .expect("presign");

        assert_eq!(signed.method, "PUT");
        assert_eq!(
            signed.headers.get("if-none-match").map(String::as_str),
            Some("*")
        );
        assert_eq!(
            signed
                .headers
                .get("x-amz-checksum-crc64nvme")
                .map(String::as_str),
            Some(
                super::base64_crc64nvme("key", &checksum)
                    .expect("base64")
                    .as_str()
            )
        );
        assert!(signed
            .url
            .contains("X-Amz-SignedHeaders=host%3Bif-none-match%3Bx-amz-checksum-crc64nvme"));
    }

    #[tokio::test]
    async fn a_checked_swap_signs_its_checksum_header_with_the_if_match_header() {
        let checksum = loonfs_types::Checksum::crc64nvme(b"new bytes");
        let signed = presigner(Some("tenant-a"), None)
            .presign_compare_and_swap_checked(
                CONTENT_KEY,
                &checksum,
                "\"etag-1\"",
                Duration::from_secs(900),
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .await
            .expect("presign");

        assert_eq!(signed.method, "PUT");
        assert_eq!(
            signed.headers.get("if-match").map(String::as_str),
            Some("\"etag-1\"")
        );
        assert!(!signed.headers.contains_key("if-none-match"));
        assert_eq!(
            signed
                .headers
                .get("x-amz-checksum-crc64nvme")
                .map(String::as_str),
            Some(
                super::base64_crc64nvme("key", &checksum)
                    .expect("base64")
                    .as_str()
            )
        );
        assert!(signed
            .url
            .contains("X-Amz-SignedHeaders=host%3Bif-match%3Bx-amz-checksum-crc64nvme"));
    }

    #[tokio::test]
    async fn presigned_put_scopes_key_and_signs_s3_compatible_required_headers() {
        let signed = presigner(Some("tenant-a"), None)
            .presign_put(
                PresignedPutRequest {
                    object_key: CONTENT_KEY,
                    ttl: Duration::from_secs(900),
                },
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .await
            .expect("presign");

        assert_eq!(signed.method, "PUT");
        assert_eq!(
            signed.headers.get("if-none-match").map(String::as_str),
            Some("*")
        );
        assert!(!signed.headers.contains_key("x-amz-checksum-sha256"));
        assert!(signed
            .url
            .starts_with("https://bucket.s3.us-east-1.amazonaws.com/tenant-a/namespaces/"));
        assert!(signed
            .url
            .contains("X-Amz-SignedHeaders=host%3Bif-none-match"));
        assert!(!signed.url.contains("secret"));
    }

    #[tokio::test]
    async fn one_rotating_source_serves_the_presigner_and_provider_bridge() {
        let source: SharedAwsCredentialsSource = Arc::new(RotatingCredentialsSource::default());
        let bridge = ObjectStoreAwsCredentialProvider::new(Arc::clone(&source));
        let signer = S3CompatiblePresigner::with_credentials(
            presigner_config(),
            KeyScope::default(),
            source,
        );

        let first_provider = bridge
            .get_credential()
            .await
            .expect("first provider credential");
        assert_eq!(first_provider.key_id, "rotating-access-1");

        let later_signed = signer
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: GRANT,
                    ttl: Duration::from_secs(900),
                },
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .await
            .expect("presign with rotated credentials");
        assert!(
            later_signed
                .url
                .contains("X-Amz-Credential=rotating-access-2%2F"),
            "{}",
            later_signed.url
        );

        let later_provider = bridge
            .get_credential()
            .await
            .expect("later provider credential");
        assert_eq!(later_provider.key_id, "rotating-access-3");
    }

    #[tokio::test]
    async fn presigned_url_includes_the_current_session_token() {
        let signer = S3CompatiblePresigner::new(
            presigner_config(),
            AwsS3Credentials::Static {
                access_key_id: "temporary-access".into(),
                secret_access_key: "temporary-secret".into(),
                session_token: Some("temporary-session-token".into()),
            },
        )
        .expect("construct signer");

        let signed = signer
            .presign_put(
                PresignedPutRequest {
                    object_key: CONTENT_KEY,
                    ttl: Duration::from_secs(900),
                },
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .await
            .expect("presign with temporary credentials");

        assert!(signed
            .url
            .contains("X-Amz-Security-Token=temporary-session-token"));
    }

    #[tokio::test]
    async fn presigned_head_signs_the_checksum_mode_header() {
        let signed = presigner(Some("tenant-a"), None)
            .presign_head(
                CONTENT_KEY,
                Duration::from_secs(60),
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .await
            .expect("presign head");

        assert_eq!(signed.method, "HEAD");
        assert_eq!(
            signed
                .headers
                .get("x-amz-checksum-mode")
                .map(String::as_str),
            Some("ENABLED")
        );
        assert!(signed
            .url
            .contains("X-Amz-SignedHeaders=host%3Bx-amz-checksum-mode"));
        assert!(signed
            .url
            .starts_with("https://bucket.s3.us-east-1.amazonaws.com/tenant-a/namespaces/"));
    }

    #[tokio::test]
    async fn internal_multipart_requests_sign_their_checksum_condition_and_copy_source() {
        let signer = presigner(Some("tenant-a"), None);
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let ttl = Duration::from_secs(60);

        let created = signer
            .presign_create_multipart(CONTENT_KEY, ttl, now)
            .await
            .expect("presign create");
        let checksum = loonfs_types::Checksum::crc64nvme(b"assembled bytes");
        let completed = signer
            .presign_complete_multipart(CONTENT_KEY, "upload", &checksum, ttl, now)
            .await
            .expect("presign complete");
        assert_eq!(
            completed.headers.get("if-none-match").map(String::as_str),
            Some("*")
        );
        assert!(completed
            .url
            .contains("X-Amz-SignedHeaders=host%3Bif-none-match%3Bx-amz-checksum-crc64nvme&"));
        let base_key = "namespaces/other/content/con_fedcba9876543210fedcba9876543210";
        assert_eq!(
            created
                .headers
                .get("x-amz-checksum-algorithm")
                .map(String::as_str),
            Some("CRC64NVME")
        );
        assert_eq!(
            created
                .headers
                .get("x-amz-checksum-type")
                .map(String::as_str),
            Some("FULL_OBJECT")
        );
        let copied = signer
            .presign_copy_part(
                PresignedCopyPartRequest {
                    object_key: CONTENT_KEY,
                    provider_upload_id: "upload",
                    part_number: 2,
                    source_key: base_key,
                    source_range: &ByteRange {
                        start_inclusive: 0,
                        end_exclusive: 10,
                    },
                    source_etag: Some("\"base\""),
                    ttl,
                },
                now,
            )
            .await
            .expect("presign copy");
        for (header, value) in [
            ("x-amz-copy-source", format!("bucket/tenant-a/{base_key}")),
            ("x-amz-copy-source-range", "bytes=0-9".to_owned()),
            ("x-amz-copy-source-if-match", "\"base\"".to_owned()),
        ] {
            assert_eq!(copied.headers.get(header), Some(&value));
        }
        assert!(copied.url.contains(&format!("tenant-a/{CONTENT_KEY}?")));
        assert!(copied.url.contains("partNumber=2&uploadId=upload"));
    }

    #[tokio::test]
    async fn presigned_get_signs_the_range_it_grants_and_returns_it_as_a_header() {
        let signed = presigner(Some("tenant-a"), None)
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: GRANT,
                    ttl: Duration::from_secs(900),
                },
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .await
            .expect("presign get");

        assert_eq!(signed.method, "GET");
        assert_eq!(
            signed.headers,
            std::collections::BTreeMap::from([("range".to_owned(), "bytes=10-38".to_owned())])
        );
        assert!(signed.url.contains("X-Amz-SignedHeaders=host%3Brange&"));
        assert!(signed
            .url
            .starts_with("https://bucket.s3.us-east-1.amazonaws.com/tenant-a/namespaces/"));
        assert!(!signed.url.contains("secret"));

        let empty = presigner(Some("tenant-a"), None)
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: ByteRange {
                        start_inclusive: 0,
                        end_exclusive: 0,
                    },
                    ttl: Duration::from_secs(900),
                },
                UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            )
            .await
            .expect("presign get of zero bytes");
        assert!(empty.headers.is_empty(), "HTTP cannot name zero bytes");
        assert!(empty.url.contains("X-Amz-SignedHeaders=host&"));
    }

    #[tokio::test]
    async fn presigned_get_addresses_the_same_object_the_write_did() {
        let signer = presigner(
            Some("tenant-a"),
            Some("https://bucket.s3.us-east-2.amazonaws.com"),
        );
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let written = signer
            .presign_put(
                PresignedPutRequest {
                    object_key: CONTENT_KEY,
                    ttl: Duration::from_secs(900),
                },
                now,
            )
            .await
            .expect("presign put");
        let read = signer
            .presign_get(
                PresignedGetRequest {
                    object_key: CONTENT_KEY,
                    range: GRANT,
                    ttl: Duration::from_secs(900),
                },
                now,
            )
            .await
            .expect("presign get");

        let object_of = |url: &str| url.split('?').next().expect("url path").to_owned();
        assert_eq!(object_of(&read.url), object_of(&written.url));
    }

    #[tokio::test]
    async fn the_signer_and_the_store_resolve_a_key_to_the_same_string() {
        for raw_prefix in [None, Some("   "), Some(""), Some("tenant-a")] {
            let signed = presigner(raw_prefix, None)
                .presign_get(
                    PresignedGetRequest {
                        object_key: CONTENT_KEY,
                        range: GRANT,
                        ttl: Duration::from_secs(900),
                    },
                    UNIX_EPOCH + Duration::from_secs(1_700_000_000),
                )
                .await
                .expect("presign get");

            // Exactly what `ProviderObjectStore` does with the same value.
            let store_key = KeyScope::new(raw_prefix)
                .expect("store normalizes the prefix")
                .object_key(CONTENT_KEY)
                .expect("store scopes the key");

            let signed_path = signed.url.split('?').next().expect("url path");
            assert_eq!(
                signed_path,
                format!("https://bucket.s3.us-east-1.amazonaws.com/{store_key}"),
                "signer and store disagree about the key under prefix {raw_prefix:?}"
            );
        }
    }

    #[test]
    fn an_unusable_key_prefix_fails_construction() {
        for raw_prefix in ["tenant-a//bad", "../escape"] {
            assert_matches!(
                S3CompatiblePresigner::new(
                    S3PresignerConfig {
                        bucket: "bucket".to_owned(),
                        region: "us-east-1".to_owned(),
                        endpoint_url: None,
                        key_prefix: Some(raw_prefix.to_owned()),
                        force_path_style: false,
                        direct_put_max_content_bytes: AWS_S3_MAX_DIRECT_PUT_BYTES,
                    },
                    AwsS3Credentials::Static {
                        access_key_id: "access".into(),
                        secret_access_key: "secret".into(),
                        session_token: None,
                    }
                ),
                Err(ObjectStoreError::InvalidKey { .. })
            );
        }
    }

    #[tokio::test]
    async fn presigned_put_accepts_bucket_specific_custom_endpoint() {
        let signed = presigner(
            Some("tenant-a"),
            Some("https://bucket.s3.us-east-2.amazonaws.com"),
        )
        .presign_put(
            PresignedPutRequest {
                object_key: CONTENT_KEY,
                ttl: Duration::from_secs(900),
            },
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        )
        .await
        .expect("presign");

        assert!(signed
            .url
            .starts_with("https://bucket.s3.us-east-2.amazonaws.com/tenant-a/namespaces/"));
        assert!(!signed.url.contains("bucket.bucket"));
    }

    #[test]
    fn presigner_debug_redacts_credentials() {
        let config = S3PresignerConfig {
            bucket: "bucket".to_owned(),
            region: "us-east-1".to_owned(),
            endpoint_url: None,
            key_prefix: Some("tenant-a".to_owned()),
            force_path_style: false,
            direct_put_max_content_bytes: AWS_S3_MAX_DIRECT_PUT_BYTES,
        };
        let credentials = AwsS3Credentials::Static {
            access_key_id: FIXTURE_ACCESS_KEY_ID.into(),
            secret_access_key: FIXTURE_SECRET_ACCESS_KEY.into(),
            session_token: Some(FIXTURE_SESSION_TOKEN.into()),
        };

        let credentials_debug = format!("{credentials:?}");
        let signer = S3CompatiblePresigner::new(config, credentials).expect("signer");
        let signer_debug = format!("{signer:?}");

        for rendered in [credentials_debug, signer_debug] {
            assert!(!rendered.contains(FIXTURE_ACCESS_KEY_ID));
            assert!(!rendered.contains(FIXTURE_SECRET_ACCESS_KEY));
            assert!(!rendered.contains(FIXTURE_SESSION_TOKEN));
            assert!(rendered.contains("<redacted>"));
        }
    }
}
