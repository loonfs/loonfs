//! Helpers for HTTP requests signed by LoonFS.

use crate::object_store::Result;
use crate::presign::PresignedUrl;
use crate::provider_object_store::last_modified_at_ms;
use crate::ObjectStoreError;
use loonfs_types::Checksum;
use object_store::client::{HttpClient, HttpRequest, HttpRequestBody};

const RETRYABLE_SIGNED_ERROR_CODES: &[&str] = &[
    "InternalError",
    "RequestTimeout",
    "ServiceUnavailable",
    "SlowDown",
];

pub(crate) struct SignedResponse {
    pub(crate) status: http::StatusCode,
    pub(crate) headers: http::HeaderMap,
    pub(crate) body: bytes::Bytes,
}

pub(crate) async fn send_signed(
    client: &HttpClient,
    key: &str,
    signed: PresignedUrl,
    body: HttpRequestBody,
) -> Result<SignedResponse> {
    let mut builder = http::Request::builder()
        .method(signed.method.as_str())
        .uri(&signed.url);
    for (name, value) in &signed.headers {
        builder = builder.header(name, value);
    }
    send(client, key, builder, body).await
}

/// Sends one request and collects its whole response.
pub(crate) async fn send(
    client: &HttpClient,
    key: &str,
    request: http::request::Builder,
    body: HttpRequestBody,
) -> Result<SignedResponse> {
    send_request(client, key, with_body(key, request, body)?).await
}

/// Builds `request` with `body`, and sets `Content-Length` when the method
/// defines a body.
pub(crate) fn with_body(
    key: &str,
    request: http::request::Builder,
    body: HttpRequestBody,
) -> Result<HttpRequest> {
    let mut request = request
        .body(body)
        .map_err(|err| ObjectStoreError::transport(key, err.to_string()))?;
    // HTTP asks a request whose method defines a body to send the body's
    // length, even when the body is empty (RFC 9110 section 8.6). The HTTP
    // library leaves the header off an empty body, and some providers refuse
    // that request with `411 Length Required`.
    let method = request.method();
    if [http::Method::POST, http::Method::PUT, http::Method::PATCH].contains(method) {
        let length = request.body().content_length();
        request
            .headers_mut()
            .insert(http::header::CONTENT_LENGTH, length.into());
    }
    Ok(request)
}

/// Sends one built request, whose headers an adapter may have signed, and
/// collects its whole response.
pub(crate) async fn send_request(
    client: &HttpClient,
    key: &str,
    request: HttpRequest,
) -> Result<SignedResponse> {
    let response = client
        .execute(request)
        .await
        .map_err(|err| ObjectStoreError::retryable_transport(key, err.to_string()))?;
    let status = response.status();
    let headers = response.headers().clone();
    let body = response
        .into_body()
        .bytes()
        .await
        .map_err(|err| ObjectStoreError::retryable_transport(key, err.to_string()))?;
    Ok(SignedResponse {
        status,
        headers,
        body,
    })
}

/// Returns the object metadata in a signed HEAD `response`, or `None` when
/// the object is missing. A HEAD response has no body, so `code` is the
/// provider's error code from a response header, for a provider that sends
/// one.
pub(crate) fn metadata_from_signed_head(
    key: &str,
    response: &SignedResponse,
    code: Option<&str>,
    version_header: &str,
    stored_checksum: impl FnOnce(&http::HeaderMap) -> Option<Checksum>,
) -> Result<Option<crate::ObjectMetadata>> {
    if !response.status.is_success() {
        return match request_error(key, response.status, code) {
            ObjectStoreError::NotFound { .. } => Ok(None),
            error => Err(error),
        };
    }
    let header = |name: &str| {
        response
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    let size_bytes = header("content-length")
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| ObjectStoreError::transport(key, "head reported no content length"))?;
    let etag =
        header("etag").ok_or_else(|| ObjectStoreError::transport(key, "head reported no etag"))?;
    let checksum = stored_checksum(&response.headers);
    Ok(Some(crate::ObjectMetadata {
        size_bytes,
        etag: Some(etag.to_owned()),
        version: header(version_header).map(str::to_owned),
        last_modified_at_ms: header("last-modified")
            .and_then(|value| httpdate::parse_http_date(value).ok())
            .and_then(last_modified_at_ms),
        checksum,
    }))
}

/// Checks that `response` has a success status and that the provider reported
/// no error `code`, and otherwise returns the error for the status or the code.
pub(crate) fn ensure_succeeded(
    key: &str,
    response: &SignedResponse,
    code: Option<&str>,
) -> Result<()> {
    if response.status.is_success() && code.is_none() {
        Ok(())
    } else {
        Err(request_error(key, response.status, code))
    }
}

/// The error for a request the provider failed, by its error code when it
/// reported one, and otherwise by its status.
fn request_error(key: &str, status: http::StatusCode, code: Option<&str>) -> ObjectStoreError {
    let message = match code {
        Some(code) => format!("provider request failed: {code}"),
        None => format!("provider request failed with {status}"),
    };
    match code {
        Some("AccessDenied" | "InvalidAccessKeyId" | "SignatureDoesNotMatch") => {
            ObjectStoreError::PermissionDenied {
                object_key: key.to_owned(),
                message,
            }
        }
        Some("NoSuchBucket" | "NoSuchKey") => ObjectStoreError::NotFound {
            object_key: key.to_owned(),
        },
        Some("ConditionalRequestConflict" | "PreconditionFailed") => {
            ObjectStoreError::PreconditionFailed {
                object_key: key.to_owned(),
            }
        }
        Some("BadDigest") => ObjectStoreError::ChecksumMismatch {
            object_key: key.to_owned(),
        },
        Some(code) if RETRYABLE_SIGNED_ERROR_CODES.contains(&code) => {
            ObjectStoreError::retryable_transport(key, message)
        }
        _ if status == http::StatusCode::NOT_FOUND => ObjectStoreError::NotFound {
            object_key: key.to_owned(),
        },
        _ if status == http::StatusCode::FORBIDDEN || status == http::StatusCode::UNAUTHORIZED => {
            ObjectStoreError::PermissionDenied {
                object_key: key.to_owned(),
                message,
            }
        }
        _ if status == http::StatusCode::PRECONDITION_FAILED
            || status == http::StatusCode::CONFLICT =>
        {
            ObjectStoreError::PreconditionFailed {
                object_key: key.to_owned(),
            }
        }
        _ if retryable_status(status) => ObjectStoreError::retryable_transport(key, message),
        _ => ObjectStoreError::transport(key, message),
    }
}

/// Whether a provider reply is a passing failure that the same request can be
/// sent again after: a timeout, throttling, or a server error.
pub(crate) fn retryable_status(status: http::StatusCode) -> bool {
    status == http::StatusCode::REQUEST_TIMEOUT
        || status == http::StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    fn head(status: u16, headers: &[(&str, &str)]) -> SignedResponse {
        let mut map = http::HeaderMap::new();
        for (name, value) in headers {
            map.insert(
                http::header::HeaderName::from_bytes(name.as_bytes()).expect("header"),
                value.parse().expect("value"),
            );
        }
        SignedResponse {
            status: http::StatusCode::from_u16(status).expect("status"),
            headers: map,
            body: bytes::Bytes::new(),
        }
    }

    #[test]
    fn a_head_reports_the_last_modified_time_and_treats_the_epoch_as_unknown() {
        let response = head(
            200,
            &[
                ("content-length", "5"),
                ("etag", "version"),
                ("last-modified", "Thu, 01 Jan 1970 00:00:01 GMT"),
            ],
        );
        let metadata =
            metadata_from_signed_head("key", &response, None, "x-amz-version-id", |_| None)
                .expect("head")
                .expect("object");
        assert_eq!(metadata.last_modified_at_ms, Some(1000));
        let epoch = head(
            200,
            &[
                ("content-length", "5"),
                ("etag", "version"),
                ("last-modified", "Thu, 01 Jan 1970 00:00:00 GMT"),
            ],
        );
        let metadata = metadata_from_signed_head("key", &epoch, None, "x-amz-version-id", |_| None)
            .expect("head")
            .expect("object");
        assert_eq!(metadata.last_modified_at_ms, None);
    }

    #[test]
    fn a_signed_head_reports_the_length_and_etag_or_absence() {
        let key = "namespaces/demo/content/con_1";
        let read = |response: &SignedResponse| {
            metadata_from_signed_head(key, response, None, "x-amz-version-id", |_| None)
        };
        let metadata = read(&head(200, &[("content-length", "12"), ("etag", "\"v1\"")]))
            .expect("present")
            .expect("object");
        assert_eq!(metadata.size_bytes, 12);
        assert_eq!(metadata.etag.as_deref(), Some("\"v1\""));
        assert_matches!(read(&head(404, &[])), Ok(None));
        assert_matches!(
            read(&head(200, &[("etag", "\"v1\"")])),
            Err(ObjectStoreError::Transport { .. })
        );
        assert_matches!(
            read(&head(403, &[])),
            Err(ObjectStoreError::PermissionDenied { .. })
        );
    }
}
