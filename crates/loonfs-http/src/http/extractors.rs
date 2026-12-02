//! Authorized path, query, JSON, and payload extractors for HTTP handlers.

use super::error::ApiResponseError;
use crate::AuthPolicy;
use crate::HttpState;
use axum::extract::{DefaultBodyLimit, FromRequest, FromRequestParts, RawPathParams};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::RequestExt as _;
use bytes::Bytes;
use futures::StreamExt;
use loonfs::{ByteStream, ErrorCode, MAX_MULTIPART_PARTS, MAX_SIGNED_PARTS_PER_REQUEST};
use loonfs_types::crypto::constant_time_eq;
use loonfs_types::{
    headers, AbsolutePath, ActorId, Context, NamespaceId, PrincipalSet, RetentionWindow,
};
use std::sync::{Arc, Mutex};
use tokio::sync::OwnedSemaphorePermit;

/// One admission cap returned in-envelope: 503 `server_busy`, distinct from
/// `shutting_down` (drain) and `commit_queue_full` (publisher backpressure).
pub(super) fn server_busy_error(what: &str) -> ApiResponseError {
    ApiResponseError::new(
        ErrorCode::ServerBusy,
        &format!("the server is at its concurrency limit for {what}; retry shortly"),
    )
}

pub(super) fn acquire_download_permit(
    state: &HttpState,
) -> Result<OwnedSemaphorePermit, ApiResponseError> {
    Arc::clone(state.download_permits())
        .try_acquire_owned()
        .map_err(|_| {
            state.metrics.download_rejected_as_busy();
            server_busy_error("proxied content reads")
        })
}

pub(super) fn authorize(policy: &AuthPolicy, headers: &HeaderMap) -> Result<(), ApiResponseError> {
    let expected = match policy {
        AuthPolicy::Open => return Ok(()),
        AuthPolicy::BearerToken(expected) => expected.expose(),
    };
    let actual = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let expected = format!("Bearer {expected}");
    if constant_time_eq(actual.as_bytes(), expected.as_bytes()) {
        Ok(())
    } else {
        Err(ApiResponseError::new(
            ErrorCode::Unauthorized,
            "missing or invalid bearer token",
        ))
    }
}

#[derive(Debug)]
pub(super) struct ActorHeader(pub(super) ActorId);

/// Returns the sole value of `name` when present, or `400 invalid_request`
/// when the request sends more than one `name` header line.
fn single_header_value<'a>(
    headers: &'a axum::http::HeaderMap,
    name: &str,
) -> Result<Option<std::borrow::Cow<'a, str>>, ApiResponseError> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(ApiResponseError::new(
            ErrorCode::InvalidRequest,
            &format!("duplicate header {name}"),
        )
        .with_param(name));
    }
    Ok(Some(String::from_utf8_lossy(value.as_bytes())))
}

impl<S: Send + Sync> FromRequestParts<S> for ActorHeader {
    type Rejection = ApiResponseError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let value =
            single_header_value(&parts.headers, headers::ACTOR)?.ok_or_else(missing_actor)?;
        ActorId::parse(&value).map(Self).map_err(|error| {
            ApiResponseError::new(ErrorCode::InvalidRequest, error.reason())
                .with_param(headers::ACTOR)
        })
    }
}

pub(super) fn missing_actor() -> ApiResponseError {
    ApiResponseError::new(
        ErrorCode::InvalidRequest,
        &format!("missing required header {}", headers::ACTOR),
    )
    .with_param(headers::ACTOR)
}

/// The context a request acts in.
///
/// The request sends exactly one of `Loonfs-Principals`, with the subject's
/// principals, or `Loonfs-Context: service`, so a client that leaves out its
/// principals by mistake gets `invalid_request` instead of every right.
pub(super) struct ContextHeaders(pub(super) Context);

impl<S: Send + Sync> FromRequestParts<S> for ContextHeaders {
    type Rejection = ApiResponseError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let principals = single_header_value(&parts.headers, headers::PRINCIPALS)?
            .map(|principals| {
                principals.parse::<PrincipalSet>().map_err(|error| {
                    ApiResponseError::new(ErrorCode::InvalidRequest, &error.to_string())
                        .with_param(headers::PRINCIPALS)
                })
            })
            .transpose()?;
        let context = single_header_value(&parts.headers, headers::CONTEXT)?;
        match (principals, context.as_deref()) {
            (Some(principals), None) => Ok(Self(Context::Principals(principals))),
            (None, Some(headers::SERVICE_CONTEXT)) => Ok(Self(Context::Service)),
            (None, None) => Err(ApiResponseError::new(
                ErrorCode::InvalidRequest,
                &format!(
                    "send {} or {}: {}",
                    headers::PRINCIPALS,
                    headers::CONTEXT,
                    headers::SERVICE_CONTEXT
                ),
            )
            .with_param(headers::PRINCIPALS)),
            (Some(_), Some(_)) => Err(ApiResponseError::new(
                ErrorCode::InvalidRequest,
                &format!(
                    "send {} or {}, not both",
                    headers::PRINCIPALS,
                    headers::CONTEXT
                ),
            )
            .with_param(headers::CONTEXT)),
            (None, Some(context)) => Err(ApiResponseError::new(
                ErrorCode::InvalidRequest,
                &format!(
                    "invalid {} {context:?}: the one value is {}",
                    headers::CONTEXT,
                    headers::SERVICE_CONTEXT
                ),
            )
            .with_param(headers::CONTEXT)),
        }
    }
}

/// The `namespace_id` path segment shared by namespace-scoped routes.
#[derive(Debug, serde::Deserialize)]
struct NamespaceSegment {
    namespace_id: NamespaceId,
}

/// Parses the `{namespace_id}` path segment.
pub(super) struct NamespaceIdPath(pub(super) NamespaceId);

impl<S> FromRequestParts<S> for NamespaceIdPath
where
    S: Send + Sync,
{
    type Rejection = ApiResponseError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let AppPath(NamespaceSegment { namespace_id }) =
            AppPath::from_request_parts(parts, state).await?;
        Ok(Self(namespace_id))
    }
}

/// Returns the raw `{namespace_id}` path segment of a request on a
/// namespace route, before any handler parses it.
pub(super) async fn namespace_id_segment(request: &mut axum::extract::Request) -> Option<String> {
    let parameters = request.extract_parts::<RawPathParams>().await.ok()?;
    parameters
        .iter()
        .find(|(name, _)| *name == "namespace_id")
        .map(|(_, segment)| segment.to_owned())
}

/// Path extractor whose rejections stay inside the error contract and
/// report the failing segment as `param`.
pub(super) struct AppPath<T>(pub(super) T);

impl<S, T> FromRequestParts<S> for AppPath<T>
where
    S: Send + Sync,
    T: serde::de::DeserializeOwned + Send,
{
    type Rejection = ApiResponseError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let segments = RawPathParams::from_request_parts(parts, state)
            .await
            .map_err(|rejection| {
                ApiResponseError::new(
                    ErrorCode::InvalidRequest,
                    &format!("invalid path parameters: {rejection}"),
                )
            })?;
        // The segments are decoded as a query string, so a typed segment
        // parses exactly as the same type does in a query.
        let encoded = form_urlencoded::Serializer::new(String::new())
            .extend_pairs(segments.iter())
            .finish();
        decode_parameters(&encoded, "path").map(Self)
    }
}

/// Query extractor whose rejections stay inside the error contract.
pub(super) struct AppQuery<T>(pub(super) T);

impl<S, T> FromRequestParts<S> for AppQuery<T>
where
    S: Send + Sync,
    T: serde::de::DeserializeOwned,
{
    type Rejection = ApiResponseError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        decode_parameters(parts.uri.query().unwrap_or_default(), "query").map(Self)
    }
}

/// Rejects every query parameter for operations that declare none.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NoQuery {}

/// Decodes strict `location` parameters, encoded as a query string, and
/// reports the failing parameter when possible.
fn decode_parameters<T>(encoded: &str, location: &str) -> Result<T, ApiResponseError>
where
    T: serde::de::DeserializeOwned,
{
    let deserializer =
        serde_urlencoded::Deserializer::new(form_urlencoded::parse(encoded.as_bytes()));
    serde_path_to_error::deserialize(deserializer).map_err(|error| {
        let response = ApiResponseError::new(
            ErrorCode::InvalidRequest,
            &format!("invalid {location} parameters: {}", error.inner()),
        );
        match failed_query_parameter(error.path()) {
            Some(parameter) => response.with_param(parameter),
            None => response,
        }
    })
}

/// Returns the parameter name when the error path contains one map key.
fn failed_query_parameter(path: &serde_path_to_error::Path) -> Option<String> {
    let mut segments = path.into_iter();
    match (segments.next(), segments.next()) {
        (Some(serde_path_to_error::Segment::Map { key }), None) => Some(key.clone()),
        _ => None,
    }
}

/// A JSON body of at most `MAX_BYTES` whose rejections stay inside the
/// error contract: a body without a JSON content type, or one that doesn't
/// decode, returns 400 with an `invalid_request` `ErrorResponse` body
/// instead of the raw framework rejection. Authorization runs before the
/// body is read, so a malformed body never turns an unauthorized request's
/// 401 into a 400.
pub(super) struct AppJson<T, const MAX_BYTES: usize = MAX_JSON_BODY_BYTES>(pub(super) T);

pub(super) const MAX_JSON_BODY_BYTES: usize = 2 * 1024 * 1024;

pub(super) fn decode_json<T>(body: &[u8]) -> Result<T, ApiResponseError>
where
    T: serde::de::DeserializeOwned,
{
    let mut deserializer = serde_json::Deserializer::from_slice(body);
    let decoded = serde_path_to_error::deserialize(&mut deserializer).map_err(|error| {
        let param = match json_pointer(error.path()) {
            Some(pointer) => refine_internally_tagged_path(body, pointer),
            None => refine_internally_tagged_path(body, String::new())
                .filter(|pointer| !pointer.is_empty()),
        };
        let response = ApiResponseError::new(
            ErrorCode::InvalidRequest,
            &format!("invalid JSON request body: {}", error.inner()),
        );
        match param {
            Some(param) => response.with_param(param),
            None => response,
        }
    })?;
    // One value is the whole body: `end` rejects trailing data, which no
    // single field can be blamed for, so this arm has no param.
    deserializer.end().map_err(|error| {
        ApiResponseError::new(
            ErrorCode::InvalidRequest,
            &format!("invalid JSON request body: {error}"),
        )
    })?;
    Ok(decoded)
}

fn refine_internally_tagged_path(body: &[u8], pointer: String) -> Option<String> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return Some(pointer);
    };
    let Some(object) = value
        .pointer(&pointer)
        .and_then(serde_json::Value::as_object)
    else {
        return Some(pointer);
    };
    if !object.contains_key("kind") {
        return Some(pointer);
    }
    let invalid_fields = object
        .iter()
        .filter(|(name, value)| match name.as_str() {
            "path" | "source_path" | "destination_path" => {
                serde_json::from_value::<AbsolutePath>((*value).clone()).is_err()
            }
            "retention_window_ms" => {
                serde_json::from_value::<RetentionWindow>((*value).clone()).is_err()
            }
            "max_wal_tail_objects" => {
                serde_json::from_value::<std::num::NonZeroU64>((*value).clone()).is_err()
            }
            _ => false,
        })
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>();
    if let [field] = invalid_fields.as_slice() {
        return Some(format!("{pointer}/{}", escape_json_pointer_segment(field)));
    }
    None
}

fn escape_json_pointer_segment(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

fn json_pointer(path: &serde_path_to_error::Path) -> Option<String> {
    let mut pointer = String::new();
    for segment in path {
        pointer.push('/');
        match segment {
            serde_path_to_error::Segment::Seq { index } => pointer.push_str(&index.to_string()),
            serde_path_to_error::Segment::Map { key } => {
                pointer.push_str(&escape_json_pointer_segment(key));
            }
            serde_path_to_error::Segment::Enum { .. } | serde_path_to_error::Segment::Unknown => {
                return None
            }
        }
    }
    (!pointer.is_empty()).then_some(pointer)
}

impl<T, const MAX_BYTES: usize> FromRequest<Arc<HttpState>> for AppJson<T, MAX_BYTES>
where
    T: serde::de::DeserializeOwned,
{
    type Rejection = ApiResponseError;

    async fn from_request(
        req: axum::extract::Request,
        state: &Arc<HttpState>,
    ) -> Result<Self, Self::Rejection> {
        ensure_json_content_type(req.headers())?;
        let body =
            extract_body_bytes(req, state, MAX_BYTES, body_too_large_error(MAX_BYTES)).await?;
        decode_json(&body).map(Self)
    }
}

/// Rejects a request body whose `Content-Type` isn't `application/json` or
/// another `+json` media type.
fn ensure_json_content_type(headers: &HeaderMap) -> Result<(), ApiResponseError> {
    let declares_json = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .and_then(|media_type| media_type.trim().split_once('/'))
        .is_some_and(|(kind, subtype)| {
            kind.eq_ignore_ascii_case("application")
                && (subtype.eq_ignore_ascii_case("json")
                    || subtype.to_ascii_lowercase().ends_with("+json"))
        });
    if declares_json {
        Ok(())
    } else {
        Err(ApiResponseError::new(
            ErrorCode::InvalidRequest,
            "a JSON request body needs `Content-Type: application/json`",
        ))
    }
}

/// Maximum body size for starting an upload or signing multipart parts.
/// A request with 1,000 part claims is at most 85,011 bytes, so 1 MiB leaves
/// ample room for every valid request.
pub(super) const MAX_UPLOAD_CONTROL_BODY_BYTES: usize = 1024 * 1024;

const MAX_SERIALIZED_SIGNING_PART_BYTES: usize = 84;
const MAX_SIGNING_ENVELOPE_BYTES: usize = 12;
const _: () = assert!(
    MAX_SIGNED_PARTS_PER_REQUEST * MAX_SERIALIZED_SIGNING_PART_BYTES
        + (MAX_SIGNED_PARTS_PER_REQUEST - 1)
        + MAX_SIGNING_ENVELOPE_BYTES
        <= MAX_UPLOAD_CONTROL_BODY_BYTES
);

/// The largest completion body accepted by the multipart completion route.
///
/// A completion may contain 10,000 parts. The calculation allows 352 bytes
/// per part: a five-digit part number, a 256-byte quoted ETag, and a full
/// CRC-64/NVME checksum. The remaining JSON fields use at most 121 bytes. This
/// puts the largest expected request at:
///
/// `10_000 × 352 + 9_999 commas + 121 = 3_530_120 bytes`.
///
/// The 8 MiB limit leaves room for future fields. Recalculate it if the part
/// limit or expected ETag size changes.
pub(super) const MAX_COMPLETION_BODY_BYTES: usize = 8 * 1024 * 1024;

const MAX_SERIALIZED_COMPLETION_PART_BYTES: usize = 352;
const MAX_COMPLETION_ENVELOPE_BYTES: usize = 121;
const _: () = assert!(
    (MAX_MULTIPART_PARTS as usize) * MAX_SERIALIZED_COMPLETION_PART_BYTES
        + (MAX_MULTIPART_PARTS as usize - 1)
        + MAX_COMPLETION_ENVELOPE_BYTES
        <= MAX_COMPLETION_BODY_BYTES
);

async fn extract_body_bytes<S>(
    mut request: axum::extract::Request,
    state: &S,
    max_bytes: usize,
    body_too_large: ApiResponseError,
) -> Result<Bytes, ApiResponseError>
where
    S: Send + Sync,
{
    DefaultBodyLimit::max(max_bytes).apply(&mut request);
    match Bytes::from_request(request, state).await {
        Ok(body) => Ok(body),
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            Err(body_too_large)
        }
        Err(rejection) => Err(ApiResponseError::new(
            ErrorCode::InvalidRequest,
            &format!("request body unreadable: {}", rejection.body_text()),
        )),
    }
}

/// Proxied upload stream and its concurrency permit.
///
/// Authorization occurs before acquiring a permit. The body remains streamed
/// so memory use does not grow with payload size. Abort state distinguishes an
/// oversized body (`413 content_too_large`) from an unreadable body (`400`).
pub(super) struct UploadBodyStream {
    body: axum::body::Body,
    max_bytes: Option<u64>,
    abort: Arc<Mutex<Option<UploadStreamAbort>>>,
    _permit: OwnedSemaphorePermit,
}

/// Why the server stopped reading an upload body.
enum UploadStreamAbort {
    /// The payload ran past the deployment's upload limit.
    TooLarge,
    /// The connection failed or the client stopped sending.
    Unreadable(String),
}

impl UploadBodyStream {
    /// Consumes the body as a byte stream, counting as it goes and cutting
    /// it off past the limit.
    pub(super) fn into_stream(self) -> (ByteStream, UploadStreamOutcome) {
        let Self {
            body,
            max_bytes,
            abort,
            _permit,
        } = self;
        let outcome = UploadStreamOutcome {
            abort: Arc::clone(&abort),
            _permit,
        };
        let mut read_bytes = 0u64;
        let stream = body
            .into_data_stream()
            .map(move |chunk| match chunk {
                Ok(chunk) => {
                    read_bytes += chunk.len() as u64;
                    if max_bytes.is_some_and(|max_bytes| read_bytes > max_bytes) {
                        return Err(record_abort(&abort, UploadStreamAbort::TooLarge));
                    }
                    Ok(chunk)
                }
                Err(error) => Err(record_abort(
                    &abort,
                    UploadStreamAbort::Unreadable(error.to_string()),
                )),
            })
            .boxed();
        (stream, outcome)
    }
}

/// Records why the body stopped and reports it to the store as a transport
/// failure, which is all a store can act on.
fn record_abort(
    abort: &Arc<Mutex<Option<UploadStreamAbort>>>,
    reason: UploadStreamAbort,
) -> loonfs::ObjectStoreError {
    let message = match &reason {
        UploadStreamAbort::TooLarge => "upload body exceeded this deployment's limit".to_owned(),
        UploadStreamAbort::Unreadable(error) => format!("upload body unreadable: {error}"),
    };
    *abort
        .lock()
        .expect("the upload abort lock should not be poisoned") = Some(reason);
    loonfs::ObjectStoreError::transport("upload body", message)
}

/// Keeps the transfer permit for as long as the write runs, and records
/// why the body stopped when it did.
pub(super) struct UploadStreamOutcome {
    abort: Arc<Mutex<Option<UploadStreamAbort>>>,
    _permit: OwnedSemaphorePermit,
}

impl UploadStreamOutcome {
    /// The response a failed write owes the client when the body (not the
    /// store) is what failed.
    pub(super) fn into_rejection(self) -> Option<ApiResponseError> {
        match self
            .abort
            .lock()
            .expect("the upload abort lock should not be poisoned")
            .take()
        {
            Some(UploadStreamAbort::TooLarge) => Some(upload_body_too_large_error()),
            Some(UploadStreamAbort::Unreadable(error)) => Some(ApiResponseError::new(
                ErrorCode::InvalidRequest,
                &format!("request body unreadable: {error}"),
            )),
            None => None,
        }
    }
}

impl FromRequest<Arc<HttpState>> for UploadBodyStream {
    type Rejection = ApiResponseError;

    async fn from_request(
        req: axum::extract::Request,
        state: &Arc<HttpState>,
    ) -> Result<Self, Self::Rejection> {
        let permit = Arc::clone(state.upload_permits())
            .try_acquire_owned()
            .map_err(|_| {
                state.metrics.upload_rejected_as_busy();
                server_busy_error("proxied uploads")
            })?;
        let max_bytes = state.options.max_upload_bytes;
        // A declared length past the limit is refused before a byte moves.
        // The incremental count still runs: a chunked body declares nothing,
        // and a declared length is a claim rather than a measurement.
        if declared_content_length(req.headers())
            .zip(max_bytes)
            .is_some_and(|(length, max_bytes)| length > max_bytes)
        {
            return Err(upload_body_too_large_error());
        }
        Ok(UploadBodyStream {
            body: req.into_body(),
            max_bytes,
            abort: Arc::new(Mutex::new(None)),
            _permit: permit,
        })
    }
}

fn declared_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(axum::http::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

/// 413 for over-limit upload bodies: the guidance names the upload byte cap
/// and the optional `direct_put` path that bypasses the proxy.
fn upload_body_too_large_error() -> ApiResponseError {
    ApiResponseError::new(
        ErrorCode::ContentTooLarge,
        "request body exceeds this deployment's limit; check the \
         `upload.service_proxied.max_content_bytes` capability limit, and use `direct_put` \
         for large content when `filesystem.uploads.direct_put` is advertised",
    )
}

fn body_too_large_error(limit: usize) -> ApiResponseError {
    ApiResponseError::new(
        ErrorCode::ContentTooLarge,
        &format!("request body exceeds this route's limit of {limit} bytes"),
    )
}

/// Like [`AppJson`], but an empty body is `None` rather than an error,
/// while a body that is present still needs a JSON content type and
/// decodes the way [`AppJson`] decodes a body.
pub(super) struct OptionalAppJson<T>(pub(super) Option<T>);

impl<T> FromRequest<Arc<HttpState>> for OptionalAppJson<T>
where
    T: serde::de::DeserializeOwned,
{
    type Rejection = ApiResponseError;

    async fn from_request(
        req: axum::extract::Request,
        state: &Arc<HttpState>,
    ) -> Result<Self, Self::Rejection> {
        let declared_json = ensure_json_content_type(req.headers());
        let body = extract_body_bytes(
            req,
            state,
            MAX_JSON_BODY_BYTES,
            body_too_large_error(MAX_JSON_BODY_BYTES),
        )
        .await?;
        if body.is_empty() {
            return Ok(OptionalAppJson(None));
        }
        declared_json?;
        decode_json(&body).map(|value| OptionalAppJson(Some(value)))
    }
}

/// Rejects a request body for operations that declare none. An empty body
/// passes.
pub(super) struct NoBody;

impl FromRequest<Arc<HttpState>> for NoBody {
    type Rejection = ApiResponseError;

    async fn from_request(
        req: axum::extract::Request,
        state: &Arc<HttpState>,
    ) -> Result<Self, Self::Rejection> {
        let unexpected_body = ApiResponseError::new(
            ErrorCode::InvalidRequest,
            "this operation does not take a request body",
        );
        extract_body_bytes(req, state, 0, unexpected_body).await?;
        Ok(NoBody)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[allow(
        dead_code,
        reason = "fields exist only for serde deserialization error path tests"
    )]
    #[derive(Debug, serde::Deserialize)]
    struct Request {
        operations: Vec<Operation>,
    }

    #[allow(
        dead_code,
        reason = "fields exist only for serde deserialization error path tests"
    )]
    #[derive(Debug, serde::Deserialize)]
    struct Operation {
        path: u64,
    }

    #[tokio::test]
    async fn actor_header_validates_and_names_the_header() {
        use axum::response::IntoResponse as _;
        let too_long = "x".repeat(257);
        for (value, message) in [
            (None, "missing required header Loonfs-Actor"),
            (
                Some("actor id"),
                "must contain only visible ASCII characters",
            ),
            (
                Some("actor-雪"),
                "must contain only visible ASCII characters",
            ),
            (Some(too_long.as_str()), "must be 256 bytes or fewer"),
        ] {
            let mut request = axum::http::Request::builder();
            if let Some(value) = value {
                request = request.header("loonfs-actor", value);
            }
            let (mut parts, ()) = request.body(()).expect("request").into_parts();
            let error = ActorHeader::from_request_parts(&mut parts, &())
                .await
                .expect_err("invalid actor");
            assert_eq!(error.param(), Some("Loonfs-Actor"));
            assert_eq!(error.message(), message);
            let response = error.into_response();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("error body");
            let error: loonfs_types::ErrorResponse =
                serde_json::from_slice(&body).expect("error envelope");
            assert_eq!(error.code, ErrorCode::InvalidRequest.as_str());
        }
        let (mut parts, ()) = axum::http::Request::builder()
            .header("LOONFS-ACTOR", "usr_8f3c")
            .body(())
            .expect("request")
            .into_parts();
        let ActorHeader(actor) = ActorHeader::from_request_parts(&mut parts, &())
            .await
            .map_err(|error| error.message().to_owned())
            .expect("valid actor");
        assert_eq!(actor.as_str(), "usr_8f3c");
    }

    #[test]
    fn json_decode_rejects_trailing_data_after_the_value() {
        let error = decode_json::<Request>(br#"{"operations": []}{"operations": []}"#)
            .expect_err("trailing data is not part of the request");
        assert_eq!(error.param(), None);

        assert!(
            decode_json::<Request>(br#"{"operations": []}  "#).is_ok(),
            "trailing whitespace is not data"
        );
    }

    #[test]
    fn api_commit_decode_reports_operation_field_pointer() {
        let error = decode_json::<loonfs_types::CreateCommitRequest>(
            br#"{
                "commit_id": "invalid-path",
                "operations": [{ "kind": "create_directory", "path": "relative" }]
            }"#,
        )
        .expect_err("relative operation path is invalid");
        assert_eq!(error.param(), Some("/operations/0/path"));

        let error = decode_json::<loonfs_types::CreateCommitRequest>(
            br#"{
                "commit_id": "invalid-source-path",
                "operations": [{
                    "kind": "move_path",
                    "source_path": "relative",
                    "destination_path": "/docs/moved"
                }]
            }"#,
        )
        .expect_err("relative source path is invalid");
        assert_eq!(error.param(), Some("/operations/0/source_path"));
    }

    #[test]
    fn api_commit_decode_rejects_a_body_actor() {
        let error = decode_json::<loonfs_types::CreateCommitRequest>(
            br#"{
            "commit_id": "stale-actor",
            "actor_id": "test-service",
            "operations": [{"kind": "create_directory", "path": "/docs"}]
        }"#,
        )
        .expect_err("body actor is unknown");
        assert_eq!(error.param(), Some("/actor_id"));
        use axum::response::IntoResponse as _;
        assert_eq!(
            error
                .into_response()
                .extensions()
                .get::<super::super::error::ServedErrorCode>(),
            Some(&super::super::error::ServedErrorCode(
                ErrorCode::InvalidRequest
            ))
        );
    }

    #[test]
    fn ambiguous_operation_fields_do_not_report_a_param() {
        let error = decode_json::<loonfs_types::CreateCommitRequest>(
            br#"{
                "commit_id": "invalid-paths",
                "operations": [{
                    "kind": "move_path",
                    "source_path": "relative",
                    "destination_path": "also-relative"
                }]
            }"#,
        )
        .expect_err("two relative operation paths are ambiguous");
        assert_eq!(error.param(), None);
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ListingQuery {
        limit: Option<String>,
        cursor: Option<String>,
    }

    #[test]
    fn query_decode_reports_the_unknown_parameter() {
        let error = decode_parameters::<ListingQuery>("limit=10&curser=abc", "query")
            .expect_err("`curser` is not a parameter of this listing");
        assert_eq!(error.param(), Some("curser"));

        let error = decode_parameters::<NoQuery>("verbose=true", "query")
            .expect_err("an operation with no parameters accepts none");
        assert_eq!(error.param(), Some("verbose"));
    }

    #[test]
    fn query_decode_accepts_an_empty_query_string() {
        assert!(
            matches!(
                decode_parameters::<ListingQuery>("", "query"),
                Ok(ListingQuery {
                    limit: None,
                    cursor: None
                })
            ),
            "a query string that names no parameter leaves every parameter absent"
        );
        assert!(
            decode_parameters::<NoQuery>("", "query").is_ok(),
            "an operation with no parameters accepts a request that sends none"
        );
    }

    #[test]
    fn a_repeated_query_parameter_is_rejected_and_blames_no_one_parameter() {
        let error = decode_parameters::<ListingQuery>("cursor=a&cursor=b", "query")
            .expect_err("one parameter cannot carry two values");
        assert_eq!(error.param(), None);
    }

    #[test]
    fn json_pointer_escapes_object_keys() {
        #[allow(
            dead_code,
            reason = "field exists only for serde deserialization error path test"
        )]
        #[derive(Debug, serde::Deserialize)]
        struct MapRequest {
            values: std::collections::BTreeMap<String, u64>,
        }

        let error = decode_json::<MapRequest>(
            br#"{
            "values": { "a/b~c": false }
        }"#,
        )
        .expect_err("value has the wrong type");
        assert_eq!(error.param(), Some("/values/a~1b~0c"));
    }

    #[tokio::test]
    async fn duplicate_identity_headers_are_rejected() {
        let mut req = axum::http::Request::builder()
            .header(headers::ACTOR, "usr_1")
            .header(headers::ACTOR, "usr_2")
            .body(())
            .expect("request");
        let (mut parts, ()) = req.into_parts();
        let error = ActorHeader::from_request_parts(&mut parts, &())
            .await
            .expect_err("duplicate actor header must fail");
        assert_eq!(error.param(), Some(headers::ACTOR));

        for (header_name, first, second) in [
            (headers::PRINCIPALS, "usr_1", "usr_2"),
            (headers::CONTEXT, "service", "service"),
        ] {
            req = axum::http::Request::builder()
                .header(header_name, first)
                .header(header_name, second)
                .body(())
                .expect("request");
            let (mut parts, ()) = req.into_parts();
            let error = ContextHeaders::from_request_parts(&mut parts, &())
                .await
                .err()
                .expect("duplicate context header must fail");
            assert_eq!(error.param(), Some(header_name));
        }
    }
}
