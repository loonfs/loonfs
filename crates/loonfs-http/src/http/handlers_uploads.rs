//! Upload session handlers plus the presign and content-token helpers
//! backing them.

use super::error::ApiResponseError;
use super::extractors::{ActorHeader, ContextHeaders};
use super::{
    AppJson, AppPath, AppQuery, HttpState, NamespaceIdPath, NoBody, NoQuery, UploadBodyStream,
    MAX_COMPLETION_BODY_BYTES, MAX_UPLOAD_CONTROL_BODY_BYTES,
};
use crate::state::run_as_writer;
use axum::extract::State;
use axum::Json;
use loonfs::content_tokens::{
    mint_content_token, CompletedUploadEvidence, ContentToken, ContentTokenError,
};
use loonfs::publish::PreparedContent;
use loonfs::{Namespace, Writable};
use loonfs_objectstore::{
    presign::{DirectMultipartIssuer, DirectPutIssuer, PresignedPartRequest, PresignedPutRequest},
    ObjectStoreError,
};
use loonfs_types::ErrorCode;
#[cfg(feature = "openapi")]
use loonfs_types::ErrorResponse;
use loonfs_types::{
    options::DirectMultipartUploadOptions, ActorId, CompleteUploadBody, ContentId, ContentRef,
    CreateUploadBody, SignUploadPartsRequest, SignUploadPartsResponse, SignedUploadPart, UploadId,
    UploadSession, UploadSessionStatus, FEATURE_UPLOADS_DIRECT_MULTIPART,
    FEATURE_UPLOADS_DIRECT_PUT, LIMIT_UPLOAD_DIRECT_PUT_MAX_CONTENT_BYTES,
};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// Lifetime of one part-upload presigned URL. Longer than a whole-object PUT's
/// because a client works through a large file part by part and may not
/// reach a late wave for a while, and short enough that an issued part URL
/// is not a standing write credential.
const MULTIPART_PART_URL_TTL: Duration = Duration::from_secs(60 * 60);

/// The content ID of a content token that preparation rejected, and the
/// rejection.
pub(super) struct RejectedToken {
    pub(super) content_id: ContentId,
    pub(super) error: ContentTokenError,
}

#[derive(Debug, serde::Deserialize)]
pub(super) struct UploadPathParams {
    upload_id: UploadId,
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "create_upload",
        extensions(
            ("x-loonfs-actor" = json!("required")),
            ("x-loonfs-authority" = json!("required")),
            ("x-loonfs-retry" = json!("not_idempotent")),
            ("x-loonfs-scope" = json!("write")),
            ("x-fern-sdk-group-name" = json!(["uploads"])),
            ("x-fern-sdk-method-name" = json!("create")),
            ("x-fern-request-name" = json!("CreateUploadRequest")),
        ),
        path = "/v0/namespaces/{namespace_id}/uploads",
        tag = "uploads",
        summary = "Begin upload",
        description = "Starts an upload session for content that a later commit can reference. A service-proxied upload sends the bytes through the server, and a direct PUT upload returns a presigned URL for the upload.",
        params(("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID.")),
        request_body = CreateUploadBody,
        responses(
            (status = 200, description = "Upload session started", body = UploadSession),
            (status = 400, description = "Invalid upload request", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace not found", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 413, description = "Body exceeds the 1 MiB upload-control limit", body = ErrorResponse),
            (status = 501, description = "Requested upload mode is unsupported", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn create_upload(
    State(state): State<Arc<HttpState>>,
    ActorHeader(actor_id): ActorHeader,
    ContextHeaders(context): ContextHeaders,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppQuery(_): AppQuery<NoQuery>,
    AppJson(request): AppJson<CreateUploadBody, MAX_UPLOAD_CONTROL_BODY_BYTES>,
) -> Result<Json<UploadSession>, ApiResponseError> {
    let (state_ref, request, actor_id) = (&*state, &request, &actor_id);
    run_as_writer(
        &state.namespaces,
        &namespace_id,
        context,
        |namespace| async move {
            // Decoding the body settled which transport this is and that it
            // includes that transport's fields and no other's, so there is
            // nothing left here to check before dispatching on it.
            match *request {
                CreateUploadBody::DirectPut { size_bytes } => {
                    begin_direct_put_upload(state_ref, &namespace, actor_id, size_bytes).await
                }
                CreateUploadBody::DirectMultipart { part_size_bytes } => {
                    begin_direct_multipart_upload(state_ref, &namespace, actor_id, part_size_bytes)
                        .await
                }
                CreateUploadBody::ServiceProxied {} => {
                    let response = namespace
                        .create_upload(actor_id)
                        .await
                        .map_err(ApiResponseError::runtime)?;
                    Ok(Json(response))
                }
            }
        },
    )
    .await
}

async fn begin_direct_put_upload(
    state: &HttpState,
    namespace: &Namespace<Writable>,
    actor_id: &ActorId,
    size_bytes: Option<u64>,
) -> Result<Json<UploadSession>, ApiResponseError> {
    let Some(issuer) = direct_put_issuer(state) else {
        return Err(ApiResponseError::not_supported(
            FEATURE_UPLOADS_DIRECT_PUT,
            "direct_put requires an object store that can presign create-only uploads and \
             report a durable full-object checksum; this deployment's endpoint cannot",
        ));
    };
    let max_content_bytes = issuer.max_content_bytes();
    if let Some(size_bytes) = size_bytes.filter(|size_bytes| *size_bytes > max_content_bytes) {
        return Err(ApiResponseError::new(
            ErrorCode::ContentTooLarge,
            &format!(
                "this deployment's provider accepts at most {max_content_bytes} bytes in one \
                 direct_put request, and this request reports {}; check the \
                 `{LIMIT_UPLOAD_DIRECT_PUT_MAX_CONTENT_BYTES}` capability limit and use \
                 `direct_multipart` for larger content when \
                 `{FEATURE_UPLOADS_DIRECT_MULTIPART}` is advertised",
                size_bytes,
            ),
        )
        .with_param("/size_bytes"));
    }

    let mut prepared = namespace
        .create_direct_put_upload_target(actor_id)
        .await
        .map_err(ApiResponseError::runtime)?;
    fill_direct_put_access(issuer, &prepared.object_key, &mut prepared.session).await?;
    Ok(Json(prepared.session))
}

/// Returns the issuer of direct PUT uploads, or `None` when this deployment can't presign them.
pub(super) fn direct_put_issuer(state: &HttpState) -> Option<&dyn DirectPutIssuer> {
    state.direct_transfers.as_ref()?.put.as_deref()
}

/// Returns the issuer of direct multipart uploads, or `None` when this deployment can't presign
/// them.
pub(super) fn direct_multipart_issuer(state: &HttpState) -> Option<&dyn DirectMultipartIssuer> {
    state.direct_transfers.as_ref()?.multipart.as_deref()
}

async fn fill_direct_put_access(
    issuer: &dyn DirectPutIssuer,
    object_key: &str,
    session: &mut UploadSession,
) -> Result<(), ApiResponseError> {
    if let UploadSessionStatus::Open { transfer, .. } = &mut session.status {
        let signed = issuer
            .presign_put(
                PresignedPutRequest {
                    object_key,
                    ttl: Duration::from_millis(loonfs::DIRECT_TRANSFER_URL_TTL_MS),
                },
                presign_time(),
            )
            .await
            .map_err(|error| presign_issuer_error(error, None))?;
        *transfer = Some(signed.into());
    }
    Ok(())
}

async fn begin_direct_multipart_upload(
    state: &HttpState,
    namespace: &Namespace<Writable>,
    actor_id: &ActorId,
    part_size_bytes: Option<u64>,
) -> Result<Json<UploadSession>, ApiResponseError> {
    if direct_multipart_issuer(state).is_none() {
        return Err(ApiResponseError::not_supported(
            FEATURE_UPLOADS_DIRECT_MULTIPART,
            "direct_multipart requires an object store that can presign checksum-bound \
             part uploads and run the provider's multipart control operations; this \
             deployment's endpoint cannot",
        ));
    }
    let prepared = namespace
        .create_direct_multipart_upload_target_with_options(
            actor_id,
            &DirectMultipartUploadOptions { part_size_bytes },
        )
        .await
        .map_err(|error| {
            ApiResponseError::runtime(error).with_invalid_request_param("/part_size_bytes")
        })?;

    Ok(Json(prepared.session))
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "sign_upload_parts",
        extensions(
            ("x-loonfs-actor" = json!("required")),
            ("x-loonfs-authority" = json!("required")),
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("write")),
            ("x-fern-sdk-group-name" = json!(["uploads"])),
            ("x-fern-sdk-method-name" = json!("signParts")),
        ),
        path = "/v0/namespaces/{namespace_id}/uploads/{upload_id}/parts",
        tag = "uploads",
        summary = "Sign multipart parts",
        description = "Returns one short-lived presigned URL for each requested part of an open `direct_multipart` session. Each presigned URL is bound to the part's checksum. To retry a part, a client asks for its presigned URL again.",
        params(
            ("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID."),
            ("upload_id" = loonfs_types::UploadId, Path, description = "The upload session ID.")
        ),
        request_body = SignUploadPartsRequest,
        responses(
            (status = 200, description = "Part capabilities issued", body = SignUploadPartsResponse),
            (status = 400, description = "Invalid part request", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace or upload not found", body = ErrorResponse),
            (status = 409, description = "Upload already completed", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 413, description = "Body exceeds the 1 MiB upload-control limit", body = ErrorResponse),
            (status = 501, description = "Direct multipart upload is unsupported", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn sign_upload_parts(
    State(state): State<Arc<HttpState>>,
    ActorHeader(actor_id): ActorHeader,
    ContextHeaders(context): ContextHeaders,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppPath(UploadPathParams { upload_id }): AppPath<UploadPathParams>,
    AppQuery(_): AppQuery<NoQuery>,
    AppJson(request): AppJson<SignUploadPartsRequest, MAX_UPLOAD_CONTROL_BODY_BYTES>,
) -> Result<Json<SignUploadPartsResponse>, ApiResponseError> {
    let Some(issuer) = direct_multipart_issuer(&state) else {
        return Err(ApiResponseError::not_supported(
            FEATURE_UPLOADS_DIRECT_MULTIPART,
            "this deployment cannot presign multipart part uploads",
        ));
    };

    let (upload_id_ref, parts, actor_id) = (&upload_id, &request.parts, &actor_id);
    let targets = run_as_writer(
        &state.namespaces,
        &namespace_id,
        context,
        |namespace| async move {
            namespace
                .sign_upload_parts(upload_id_ref, parts, actor_id)
                .await
                .map_err(ApiResponseError::runtime)
        },
    )
    .await?;
    let parts = sign_parts(issuer, &targets).await?;

    Ok(Json(SignUploadPartsResponse {
        namespace_id,
        upload_id,
        parts,
    }))
}

async fn sign_parts(
    issuer: &dyn DirectMultipartIssuer,
    targets: &loonfs::uploads::MultipartPartTargets,
) -> Result<Vec<SignedUploadPart>, ApiResponseError> {
    let signing_time = presign_time();
    let mut signed_parts = Vec::with_capacity(targets.parts.len());
    for part in &targets.parts {
        let signed = issuer
            .presign_multipart_part(
                PresignedPartRequest {
                    object_key: &targets.object_key,
                    provider_upload_id: &targets.provider_upload_id,
                    part_number: part.part_number,
                    checksum: &part.checksum,
                    ttl: MULTIPART_PART_URL_TTL,
                },
                signing_time,
            )
            .await
            .map_err(|error| presign_issuer_error(error, Some("/parts")))?;
        signed_parts.push(SignedUploadPart {
            part_number: part.part_number,
            transfer: signed.into(),
        });
    }
    Ok(signed_parts)
}

pub(super) fn presign_issuer_error(
    error: ObjectStoreError,
    param: Option<&str>,
) -> ApiResponseError {
    if let ObjectStoreError::InvalidRequest { .. } = &error {
        let response = ApiResponseError::new(ErrorCode::InvalidRequest, &error.public_message());
        return match param {
            Some(param) => response.with_param(param),
            None => response,
        };
    }
    ApiResponseError::new(
        loonfs::classify_store_failure(error.kind()),
        &error.public_message(),
    )
}

#[expect(
    clippy::disallowed_methods,
    reason = "issuing a short-lived transfer capability enters wall time at this HTTP boundary so core replay stays deterministic"
)]
pub(super) fn presign_time() -> SystemTime {
    SystemTime::now()
}

/// Prepares the request's content proofs against the content refs its put
/// operations name. One prepared proof covers every operation that names its ref;
/// tokens covering a ref no operation puts are ignored.
///
/// A rejected token is reported whether or not a sibling token verified.
/// Coverage is still determined per ref (a put whose ref no proof admits is
/// refused by the commit engine), but a token this deployment did not mint,
/// or minted for another namespace, is worth logging loudly even when the
/// request it arrived in went on to publish.
///
/// Returns the rejections when no token verified and at least one token was rejected.
pub(super) async fn content_preparation_for_puts(
    namespace: &Namespace<Writable>,
    secret: &str,
    content_refs: &[&ContentRef],
    tokens: &[ContentToken],
) -> Result<Result<Vec<PreparedContent>, Vec<RejectedToken>>, ApiResponseError> {
    let mut prepared_content = Vec::new();
    let mut rejections = Vec::new();
    for token in tokens
        .iter()
        .filter(|token| content_refs.contains(&&token.content_ref))
    {
        match namespace
            .prepare_content_token(secret, token)
            .await
            .map_err(ApiResponseError::runtime)?
        {
            Ok(prepared) => prepared_content.push(prepared),
            Err(error) => {
                let content_id = token.content_ref.content_id.clone();
                if is_forged_content_token(&error) {
                    tracing::warn!(
                        namespace_id = %namespace.id(),
                        content_id = %content_id,
                        error = %error,
                        "content token was not minted by this deployment for this namespace"
                    );
                } else {
                    tracing::debug!(
                        namespace_id = %namespace.id(),
                        content_id = %content_id,
                        error = %error,
                        "content token rejected during put preparation"
                    );
                }
                rejections.push(RejectedToken { content_id, error });
            }
        }
    }

    if prepared_content.is_empty() && !rejections.is_empty() {
        Ok(Err(rejections))
    } else {
        Ok(Ok(prepared_content))
    }
}

/// Whether a rejection says the token was not this deployment's to accept.
///
/// These are the only rejections no honest client can produce: the
/// signature is this server's own HMAC, and the namespace is the one the
/// completed session was for. Everything else (an expiry, a malformed body, or
/// a ref the payload does not cover) is a client that got something wrong or
/// waited too long, so it stays at debug.
fn is_forged_content_token(error: &ContentTokenError) -> bool {
    matches!(
        error,
        ContentTokenError::BadSignature | ContentTokenError::NamespaceMismatch
    )
}

fn content_token_error(error: ContentTokenError) -> ApiResponseError {
    ApiResponseError::new(
        ErrorCode::ServerError,
        &format!("failed to mint content token: {error}"),
    )
}

fn with_content_token(
    mut response: UploadSession,
    secret: &str,
    evidence: Option<&CompletedUploadEvidence>,
    now_ms: u64,
) -> Result<UploadSession, ApiResponseError> {
    if let UploadSessionStatus::Completed { content_token, .. } = &mut response.status {
        let minted = evidence.map(|evidence| mint_content_token(secret, evidence, now_ms));
        *content_token = match minted {
            None | Some(Err(ContentTokenError::Expired)) => None,
            Some(Ok(token)) => Some(token),
            Some(Err(error)) => return Err(content_token_error(error)),
        };
    }
    Ok(response)
}

// The stream records body errors separately so they are not reported as store errors.
#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        put,
        operation_id = "put_upload_content",
        extensions(
            ("x-loonfs-actor" = json!("required")),
            ("x-loonfs-authority" = json!("required")),
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("write")),
            ("x-fern-sdk-group-name" = json!(["uploads"])),
            ("x-fern-sdk-method-name" = json!("putContent")),
        ),
        path = "/v0/namespaces/{namespace_id}/uploads/{upload_id}/content",
        tag = "uploads",
        summary = "Upload content",
        description = "Uploads bytes into a service-proxied upload session and returns the open session with the staged content reference.",
        params(
            ("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID."),
            ("upload_id" = loonfs_types::UploadId, Path, description = "The upload session ID.")
        ),
        request_body(content = inline(crate::http::openapi::BinaryPayload), content_type = "application/octet-stream"),
        responses(
            (status = 200, description = "Open session with the staged content reference", body = UploadSession),
            (status = 400, description = "Invalid upload content", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace or upload not found", body = ErrorResponse),
            (status = 409, description = "Upload content conflict", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 413, description = "Body exceeds the advertised `upload.service_proxied.max_content_bytes` limit", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn put_upload_content(
    State(state): State<Arc<HttpState>>,
    ActorHeader(actor_id): ActorHeader,
    ContextHeaders(context): ContextHeaders,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppPath(UploadPathParams { upload_id }): AppPath<UploadPathParams>,
    AppQuery(_): AppQuery<NoQuery>,
    body: UploadBodyStream,
) -> Result<Json<UploadSession>, ApiResponseError> {
    // A streamed body can't be sent twice, so only the open goes through
    // the retry, and the upload streams once in the session it returns.
    let namespace = run_as_writer(
        &state.namespaces,
        &namespace_id,
        context,
        |namespace| async move { Ok(namespace) },
    )
    .await?;
    let (stream, outcome) = body.into_stream();
    // Dropping `namespace` at the end of the request, or with the request
    // future, closes the session if the request left it unused.
    match namespace
        .put_upload_content_stream(&upload_id, stream, &actor_id)
        .await
    {
        Ok(response) => Ok(Json(response)),
        Err(error) => Err(outcome
            .into_rejection()
            .unwrap_or_else(|| ApiResponseError::runtime(error))),
    }
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "complete_upload",
        extensions(
            ("x-loonfs-actor" = json!("required")),
            ("x-loonfs-authority" = json!("required")),
            ("x-loonfs-retry" = json!("replayable")),
            ("x-loonfs-scope" = json!("write")),
            ("x-fern-sdk-group-name" = json!(["uploads"])),
            ("x-fern-sdk-method-name" = json!("complete")),
            ("x-fern-request-name" = json!("CompleteUploadRequest")),
        ),
        path = "/v0/namespaces/{namespace_id}/uploads/{upload_id}/complete",
        tag = "uploads",
        summary = "Complete upload",
        description = "Completes an upload. The request mode must match the mode that started the session. A direct upload includes a content claim, and a multipart upload also includes the completed parts.",
        params(
            ("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID."),
            ("upload_id" = loonfs_types::UploadId, Path, description = "The upload session ID.")
        ),
        request_body(
            content = CompleteUploadBody,
            description = "The request mode must match the upload session."
        ),
        responses(
            (status = 200, description = "Upload completed", body = UploadSession),
            (status = 400, description = "Invalid completion request", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace or upload not found", body = ErrorResponse),
            (status = 409, description = "Upload completion conflict", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 413, description = "Completion body exceeds the advertised `upload.complete.max_request_body_bytes` limit", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn complete_upload(
    State(state): State<Arc<HttpState>>,
    ActorHeader(actor_id): ActorHeader,
    ContextHeaders(context): ContextHeaders,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppPath(UploadPathParams { upload_id }): AppPath<UploadPathParams>,
    AppQuery(_): AppQuery<NoQuery>,
    AppJson(completion): AppJson<CompleteUploadBody, MAX_COMPLETION_BODY_BYTES>,
) -> Result<Json<UploadSession>, ApiResponseError> {
    let (upload_id, completion, actor_id) = (&upload_id, &completion, &actor_id);
    let completed = run_as_writer(
        &state.namespaces,
        &namespace_id,
        context,
        |namespace| async move {
            namespace
                .complete_upload(upload_id, completion.clone(), actor_id)
                .await
                .map_err(ApiResponseError::runtime)
        },
    )
    .await?;
    Ok(Json(with_content_token(
        completed.response,
        state.options.content_token_secret.expose(),
        completed.evidence.as_ref(),
        state.runtime.now_ms(),
    )?))
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        get,
        operation_id = "get_upload",
        extensions(
            ("x-loonfs-actor" = json!("required")),
            ("x-loonfs-authority" = json!("required")),
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("write")),
            ("x-fern-sdk-group-name" = json!(["uploads"])),
            ("x-fern-sdk-method-name" = json!("retrieve")),
            ("x-fern-request-name" = json!("GetUploadRequest")),
        ),
        path = "/v0/namespaces/{namespace_id}/uploads/{upload_id}",
        tag = "uploads",
        summary = "Get upload session",
        description = "Returns an upload session. An open `direct_put` session includes a new presigned URL for the upload. A completed session includes a new content token, so the client can retry the commit without uploading the content again.",
        params(
            ("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID."),
            ("upload_id" = loonfs_types::UploadId, Path, description = "The upload session ID.")
        ),
        responses(
            (status = 200, description = "Upload session state", body = UploadSession),
            (status = 400, description = "Invalid upload ID", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace or upload not found", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 501, description = "Direct upload presigning is unsupported", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn get_upload(
    State(state): State<Arc<HttpState>>,
    ActorHeader(actor_id): ActorHeader,
    ContextHeaders(context): ContextHeaders,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppPath(UploadPathParams { upload_id }): AppPath<UploadPathParams>,
    AppQuery(_): AppQuery<NoQuery>,
) -> Result<Json<UploadSession>, ApiResponseError> {
    let (upload_id, actor_id) = (&upload_id, &actor_id);
    let mut view = run_as_writer(
        &state.namespaces,
        &namespace_id,
        context,
        |namespace| async move {
            namespace
                .get_upload(upload_id, actor_id)
                .await
                .map_err(ApiResponseError::runtime)
        },
    )
    .await?;
    if let Some(object_key) = &view.direct_put_object_key {
        let issuer = direct_put_issuer(&state).ok_or_else(|| {
            ApiResponseError::not_supported(
                FEATURE_UPLOADS_DIRECT_PUT,
                "this deployment cannot presign direct_put uploads",
            )
        })?;
        fill_direct_put_access(issuer, object_key, &mut view.session).await?;
    }
    Ok(Json(with_content_token(
        view.session,
        state.options.content_token_secret.expose(),
        view.evidence.as_ref(),
        state.runtime.now_ms(),
    )?))
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "abort_upload",
        extensions(
            ("x-loonfs-actor" = json!("required")),
            ("x-loonfs-authority" = json!("required")),
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("write")),
            ("x-fern-sdk-group-name" = json!(["uploads"])),
            ("x-fern-sdk-method-name" = json!("abort")),
            ("x-fern-request-name" = json!("AbortUploadRequest")),
        ),
        path = "/v0/namespaces/{namespace_id}/uploads/{upload_id}/abort",
        tag = "uploads",
        summary = "Abort upload",
        description = "Aborts an open upload session and deletes the object that the session was writing. Repeating the request succeeds, but a completed session can't be aborted. An abort still runs after the namespace is deleted, and returns `namespace_deleted` once the namespace is retired.",
        params(
            ("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID."),
            ("upload_id" = loonfs_types::UploadId, Path, description = "The upload session ID.")
        ),
        responses(
            (status = 200, description = "Upload aborted", body = UploadSession),
            (status = 400, description = "Invalid upload ID", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace or upload not found", body = ErrorResponse),
            (status = 409, description = "Upload already completed", body = ErrorResponse),
            (status = 410, description = "Namespace retired", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn abort_upload(
    State(state): State<Arc<HttpState>>,
    ActorHeader(actor_id): ActorHeader,
    ContextHeaders(context): ContextHeaders,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppPath(UploadPathParams { upload_id }): AppPath<UploadPathParams>,
    AppQuery(_): AppQuery<NoQuery>,
    NoBody: NoBody,
) -> Result<Json<UploadSession>, ApiResponseError> {
    let (upload_id, actor_id) = (&upload_id, &actor_id);
    let response = run_as_writer(
        &state.namespaces,
        &namespace_id,
        context,
        |namespace| async move {
            namespace
                .abort_upload(upload_id, actor_id)
                .await
                .map_err(ApiResponseError::runtime)
        },
    )
    .await?;
    Ok(Json(response))
}

#[cfg(test)]
mod completion_body_tests {
    use super::super::extractors::decode_json;
    use super::*;
    use loonfs::LoonFs;
    use loonfs_types::{
        Checksum, ChecksumAlgorithm, CompletedUploadPart, NamespaceId, UploadContentClaim,
        UploadPartChecksumClaim,
    };

    const CONTENT: &str =
        r#"{"size_bytes":5,"checksum":{"algorithm":"crc64nvme","value":"0123456789abcdef"}}"#;

    #[tokio::test]
    async fn completed_status_omits_the_token_when_the_evidence_expires_before_minting() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store =
            loonfs_objectstore::local_fs_store::LocalFsStore::new(directory.path()).expect("store");
        let writer =
            LoonFs::builder_with_store(std::sync::Arc::new(store), loonfs::Context::Service)
                .writer_id(loonfs_test_support::ids::writer_id("writer"))
                .build()
                .await
                .expect("writer");
        let namespace_id = NamespaceId::parse("demo").expect("namespace id");
        writer
            .create_namespace(&namespace_id, &loonfs_test_support::test_actor())
            .await
            .expect("namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .expect("open namespace");
        let actor = loonfs_test_support::test_actor();
        let upload = namespace.create_upload(&actor).await.expect("upload");
        namespace
            .put_upload_content(&upload.upload_id, b"content", &actor)
            .await
            .expect("content");
        let completed = namespace
            .complete_upload(
                &upload.upload_id,
                CompleteUploadBody::ServiceProxied {},
                &actor,
            )
            .await
            .expect("complete");
        let loonfs::uploads::UploadSessionView {
            session: status,
            evidence,
            ..
        } = namespace
            .get_upload(&upload.upload_id, &actor)
            .await
            .expect("eligible status");
        let evidence = evidence.expect("evidence eligible at status read");
        let response = with_content_token(status, "secret", Some(&evidence), u64::MAX)
            .ok()
            .expect("completed status must survive mint expiry");
        assert_eq!(response, completed.response);
        let json = serde_json::to_value(response).expect("HTTP response");
        assert_eq!(json["status"], "completed");
        assert!(json.get("content_token").is_none());
    }

    #[test]
    fn completion_body_decoder_names_the_missing_field() {
        let error =
            decode_json::<CompleteUploadBody>(b"{}").expect_err("completion mode is required");
        assert_eq!(
            error.message(),
            "invalid JSON request body: missing field `mode` at line 1 column 2"
        );

        let missing_parts = format!(r#"{{"mode":"direct_multipart","content":{CONTENT}}}"#);
        let error = decode_json::<CompleteUploadBody>(missing_parts.as_bytes())
            .expect_err("multipart completion needs parts");
        assert_eq!(
            error.message(),
            "invalid JSON request body: missing field `parts`"
        );
    }

    #[test]
    fn completion_body_decoder_rejects_unknown_fields_and_trailing_data() {
        let error = decode_json::<CompleteUploadBody>(
            br#"{"mode":"service_proxied","unknown_field":true}"#,
        )
        .expect_err("unknown completion field");
        let message = error.message();
        assert!(
            message.contains("unknown field `unknown_field`"),
            "{message}"
        );

        let error = decode_json::<CompleteUploadBody>(br#"{"mode":"service_proxied"}{}"#)
            .expect_err("trailing data");
        let message = error.message();
        assert!(
            message.starts_with("invalid JSON request body:")
                && message.contains("trailing characters"),
            "wrong trailing-data error: {message}"
        );
    }

    #[test]
    fn maximum_multipart_completion_fits_the_completion_body_cap() {
        let checksum = Checksum::new(
            ChecksumAlgorithm::Crc64nvme,
            loonfs_types::ChecksumHex::parse("f".repeat(16)).expect("a lowercase hex checksum"),
        )
        .expect("a CRC-64/NVME checksum");
        let quoted_etag = format!("\"{}\"", "e".repeat(254));
        assert_eq!(quoted_etag.len(), 256);
        let request = CompleteUploadBody::DirectMultipart {
            content: UploadContentClaim {
                size_bytes: u64::MAX,
                checksum: checksum.clone(),
            },
            parts: (1..=loonfs::MAX_MULTIPART_PARTS)
                .map(|part_number| CompletedUploadPart {
                    part_number,
                    etag: quoted_etag.clone(),
                    checksum: checksum.clone(),
                })
                .collect(),
        };

        let encoded = serde_json::to_vec(&request).expect("serialize maximal completion");
        assert!(
            encoded.len() < MAX_COMPLETION_BODY_BYTES,
            "{}-byte maximal completion exceeds the {}-byte cap",
            encoded.len(),
            MAX_COMPLETION_BODY_BYTES
        );
        let decoded = serde_json::from_slice::<CompleteUploadBody>(&encoded)
            .expect("maximal completion decodes");
        assert_eq!(decoded, request);
    }

    #[test]
    fn maximum_part_signing_request_fits_the_control_body_cap() {
        let checksum = Checksum::new(
            ChecksumAlgorithm::Crc64nvme,
            loonfs_types::ChecksumHex::parse("f".repeat(16)).expect("a lowercase hex checksum"),
        )
        .expect("a CRC-64/NVME checksum");
        let request = SignUploadPartsRequest {
            parts: (1_u32..)
                .take(loonfs::MAX_SIGNED_PARTS_PER_REQUEST)
                .map(|part_number| UploadPartChecksumClaim {
                    part_number,
                    checksum: checksum.clone(),
                })
                .collect(),
        };

        let encoded = serde_json::to_vec(&request).expect("serialize maximal part signing");
        assert!(
            encoded.len() < MAX_UPLOAD_CONTROL_BODY_BYTES,
            "{}-byte maximal part-signing request exceeds the {}-byte cap",
            encoded.len(),
            MAX_UPLOAD_CONTROL_BODY_BYTES
        );
        let decoded = serde_json::from_slice::<SignUploadPartsRequest>(&encoded)
            .expect("maximal part-signing request decodes");
        assert_eq!(decoded, request);
    }
}
