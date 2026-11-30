//! The `query/v0` API group: derived-index reads.

use super::extractors::ContextHeaders;
use super::query_params::{effective_page_limit, required_query_param};
use super::{AppQuery, HttpState, NamespaceIdPath, NoBody, NoQuery};
use crate::http::error::ApiResponseError;
use crate::state::run_as_writer;
use axum::extract::State;
use axum::{Extension, Json};
use loonfs::engine::InstallRefusal;
use loonfs::SharedObjectStore;
use loonfs_grep::{
    GrepDisableOutcome, GrepEnableOutcome, GrepError, GrepService, GrepWorker, NamespaceReads,
};
use loonfs_types::options::Consistency;
#[cfg(feature = "openapi")]
use loonfs_types::ErrorResponse;
use loonfs_types::GrepIndex;
use loonfs_types::{
    AbsolutePath, Context, GrepRequest, GrepResponse, GrepScope, InodeId, NamespaceId, PageRequest,
    FEATURE_MAINTENANCE_GREP_INDEX, FEATURE_QUERY_GREP,
};
use std::sync::Arc;

/// The query of a content search.
#[derive(Debug, serde::Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::IntoParams))]
#[cfg_attr(feature = "openapi", into_params(parameter_in = Query))]
#[serde(deny_unknown_fields)]
pub(super) struct GrepQuery {
    /// The search pattern, in the Rust `regex` crate's syntax. Its UTF-8 encoding must be at most
    /// 1024 bytes.
    #[cfg_attr(feature = "openapi", param(required = true))]
    pattern: Option<String>,
    /// Whether matching ignores case. The default is `false`.
    #[cfg_attr(feature = "openapi", param(default = false))]
    case_insensitive: Option<bool>,
    /// A complete absolute path that limits matches to its descendants. It can't be combined with
    /// `inode_id`.
    #[cfg_attr(feature = "openapi", param(value_type = Option<String>))]
    path: Option<AbsolutePath>,
    /// An inode that limits matches to its descendants. It can't be combined with `path`.
    #[cfg_attr(
        feature = "openapi",
        param(
            pattern = r"^ino_[0-7][0-9a-hjkmnp-tv-z]{25}$",
            example = "ino_000000r0000013kje0d47gc8kw",
            value_type = Option<String>
        )
    )]
    #[serde(default, with = "loonfs_types::inode_id::public::option")]
    inode_id: Option<InodeId>,
    /// Whether a pattern with no required literal bytes can use a capped exhaustive scan. The
    /// default is `false`.
    #[cfg_attr(feature = "openapi", param(default = false))]
    allow_scan: Option<bool>,
    /// Whether the server returns results from the index alone when the unindexed tail exceeds the
    /// scan budget. The default is `false`.
    #[cfg_attr(feature = "openapi", param(default = false))]
    allow_stale: Option<bool>,
    /// The maximum number of matches per page.
    #[cfg_attr(
        feature = "openapi",
        param(minimum = 1, maximum = 1000, default = 1000)
    )]
    limit: Option<u32>,
    /// The opaque cursor that the previous page returned.
    cursor: Option<String>,
    /// How recently a first page confirms the namespace head that it reads. `eventual` (the
    /// default) reads at the head that the server confirmed last while that confirmation is younger
    /// than the server's `max_staleness_ms`, and `strong` confirms the head before the read. A
    /// later page reads at the first page's head.
    consistency: Option<Consistency>,
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        get,
        operation_id = "grep",
        extensions(
            ("x-loonfs-authority" = json!("required")),
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("read")),
            ("x-fern-sdk-group-name" = json!(["files"])),
            ("x-fern-sdk-method-name" = json!("grep")),
            ("x-fern-request-name" = json!("GrepRequest")),
        ),
        path = "/v0/namespaces/{namespace_id}/grep",
        tag = "query",
        summary = "Content search",
        description = "Searches file content with a regular expression, using the namespace's grep index to narrow the candidates. The server checks each candidate against the full pattern and returns matches ordered by the content value of each file's revision, then by `inode_id`, and then by `byte_offset`. It scans every revision committed after the index watermark, unless `allow_stale` skips them. A first page reads the namespace at its head, and a later page reads at the first page's head. The deployment must serve grep, and the namespace must have a materialized, active grep index.",
        params(
            ("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID."),
            GrepQuery
        ),
        responses(
            (status = 200, description = "One page of matches", body = GrepResponse),
            (status = 400, description = "Invalid pattern, cursor, scope, or consistency, both scopes, or an unindexable pattern without allow_scan", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 403, description = "Forbidden", body = ErrorResponse),
            (status = 404, description = "Namespace, scope path, or scope inode not found", body = ErrorResponse),
            (status = 409, description = "The cursor's sequence is older than the retention floor. Run the search again from its first page.", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 501, description = "This deployment doesn't serve grep queries, the grep index isn't enabled, or its backfill hasn't completed on this namespace", body = ErrorResponse),
            (status = 500, description = "The grep index is corrupt or its backing store is unavailable", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn grep(
    State(state): State<Arc<HttpState>>,
    Extension(service): Extension<Arc<GrepService>>,
    ContextHeaders(context): ContextHeaders,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppQuery(mut query): AppQuery<GrepQuery>,
) -> Result<Json<GrepResponse>, ApiResponseError> {
    let page = PageRequest {
        limit: effective_page_limit(query.limit.take())?,
        cursor: query.cursor.take(),
    };
    let consistency = query.consistency;
    let request = grep_request(query)?;
    // Grep's own segments come off the instrumented store every LoonFS
    // request in this process is measured on; its filesystem reads go
    // through the same runtime the core API groups serve from.
    let store = state.runtime.object_store();
    let reads = NamespaceReads::new(state.runtime.read_only(), &namespace_id);
    let reads = match context.subject() {
        Some(subject) => reads.with_subject(subject),
        None => reads,
    };
    let reads = match consistency {
        Some(Consistency::Strong) => reads.strong(),
        Some(Consistency::Eventual) | None => reads,
    };
    let response = service
        .query(&request, page, &reads, &store)
        .await
        .map_err(map_grep_error)?;
    Ok(Json(response))
}

fn grep_request(query: GrepQuery) -> Result<GrepRequest, ApiResponseError> {
    let pattern = required_query_param(query.pattern, "pattern")?;
    let scope = match (query.path, query.inode_id) {
        (None, None) => GrepScope::Namespace,
        (Some(path), None) => GrepScope::Path(path),
        (None, Some(inode_id)) => GrepScope::Inode(inode_id),
        (Some(_), Some(_)) => {
            return Err(ApiResponseError::new(
                loonfs_types::ErrorCode::InvalidRequest,
                "`path` cannot be combined with `inode_id`",
            )
            .with_param("inode_id"))
        }
    };
    Ok(GrepRequest {
        pattern,
        case_insensitive: query.case_insensitive.unwrap_or(false),
        scope,
        allow_stale: query.allow_stale.unwrap_or(false),
        allow_scan: query.allow_scan.unwrap_or(false),
    })
}

/// Absent-capability response where this deployment serves no searches.
pub(super) async fn grep_queries_not_served() -> ApiResponseError {
    ApiResponseError::not_supported(
        FEATURE_QUERY_GREP,
        "this deployment does not serve grep queries; set `[grep].serve_queries` to `true`",
    )
}

/// Absent-capability response where this deployment maintains no index, so
/// nothing here may enable, disable, or collect one.
pub(super) async fn grep_index_not_maintained() -> ApiResponseError {
    ApiResponseError::not_supported(
        FEATURE_MAINTENANCE_GREP_INDEX,
        "this deployment does not maintain the grep index; add a `[grep]` table to its config",
    )
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "enable_grep_index",
        extensions(
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("admin")),
            ("x-fern-sdk-group-name" = json!(["maintenance", "grepIndex"])),
            ("x-fern-sdk-method-name" = json!("enable")),
            ("x-fern-request-name" = json!("EnableGrepIndexRequest")),
        ),
        path = "/v0/maintenance/namespaces/{namespace_id}/grep/index/enable",
        tag = "maintenance",
        summary = "Enable the grep index",
        description = "Enables the namespace's grep index. The server publishes the change as the namespace's writer, so it claims the namespace first when it isn't the writer, and the reference server's writer in another process is fenced. On a server whose writer sessions build (its `writer_builds` setting), the server keeps the namespace's session, starts the backfill at the next maintenance interval, and continues until the index is active. On a server whose writer sessions don't build, the request only records the entry, the due report shows the index work as due, and a builder (a process that builds outside the writer) does the work and sends its result to the server as an `install` job. The response reports the index state read after the change. A new enable reports `backfilling`, with the sequence whose files the backfill reads, and an index that was already enabled reports its current status. Repeating the request has the same result. A deployment that doesn't maintain the grep index returns `not_supported`.",
        params(("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID.")),
        responses(
            (status = 200, description = "Grep index enabled or already enabled", body = GrepIndex),
            (status = 400, description = "Invalid namespace ID", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace not found", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 501, description = "This deployment doesn't maintain the grep index", body = ErrorResponse),
            (status = 500, description = "The grep index is corrupt or its backing store is unavailable", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn enable_grep_index(
    State(state): State<Arc<HttpState>>,
    Extension(worker): Extension<GrepWorker<SharedObjectStore>>,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppQuery(_): AppQuery<NoQuery>,
    NoBody: NoBody,
) -> Result<Json<GrepIndex>, ApiResponseError> {
    let (worker_ref, state_ref, namespace_ref) = (&worker, &state, &namespace_id);
    // The mark comes before the request ends, so the end leaves the
    // session for the host's index work even when the call published
    // nothing.
    let outcome = run_as_writer(
        &state.namespaces,
        &namespace_id,
        Context::Service,
        |session| async move {
            let outcome = worker_ref.enable(&session).await.map_err(map_grep_error)?;
            state_ref.namespaces.mark_index_dirty(namespace_ref);
            Ok(outcome)
        },
    )
    .await?;
    match outcome {
        GrepEnableOutcome::Enabled { .. } | GrepEnableOutcome::AlreadyEnabled { .. } => {}
        GrepEnableOutcome::Refused(refusal) => return Err(grep_publication_refused(refusal)),
    }
    // Read after the transition so every index endpoint reports bookkeeping
    // from the same durable root source as the status handler.
    let response = read_grep_index_status(&worker, &namespace_id).await?;
    Ok(Json(response))
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        get,
        operation_id = "get_grep_index",
        extensions(
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("admin")),
            ("x-fern-sdk-group-name" = json!(["maintenance", "grepIndex"])),
            ("x-fern-sdk-method-name" = json!("retrieve")),
            ("x-fern-request-name" = json!("GetGrepIndexRequest")),
        ),
        path = "/v0/maintenance/namespaces/{namespace_id}/grep/index",
        tag = "maintenance",
        summary = "Get grep index status",
        description = "Reports whether the namespace's grep index is `disabled`, `backfilling`, or `active`, with build progress when it's available. A namespace that has never enabled the index is `disabled`. A deployment that doesn't maintain grep indexes returns `not_supported`, and this operation doesn't change the index.",
        params(("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID.")),
        responses(
            (status = 200, description = "Grep index status and build progress", body = GrepIndex),
            (status = 400, description = "Invalid namespace ID", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace not found", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 501, description = "This deployment doesn't maintain the grep index", body = ErrorResponse),
            (status = 500, description = "The grep index is corrupt or its backing store is unavailable", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn get_grep_index(
    Extension(worker): Extension<GrepWorker<SharedObjectStore>>,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppQuery(_): AppQuery<NoQuery>,
) -> Result<Json<GrepIndex>, ApiResponseError> {
    Ok(Json(read_grep_index_status(&worker, &namespace_id).await?))
}

async fn read_grep_index_status(
    worker: &GrepWorker<SharedObjectStore>,
    namespace_id: &NamespaceId,
) -> Result<GrepIndex, ApiResponseError> {
    worker
        .get_grep_index(namespace_id)
        .await
        .map_err(map_grep_error)
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "disable_grep_index",
        extensions(
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("admin")),
            ("x-fern-sdk-group-name" = json!(["maintenance", "grepIndex"])),
            ("x-fern-sdk-method-name" = json!("disable")),
            ("x-fern-request-name" = json!("DisableGrepIndexRequest")),
        ),
        path = "/v0/maintenance/namespaces/{namespace_id}/grep/index/disable",
        tag = "maintenance",
        summary = "Disable the grep index",
        description = "Disables the namespace's grep index by publishing a namespace manifest whose grep entry lists no segments. The server publishes it as the namespace's writer, so it claims the namespace first when it isn't the writer. Index maintenance stops when a step reads the disabled entry, and garbage collection reclaims the segments later. Repeating the request has the same result. If the grep entry is corrupt, the request replaces it with a disabled entry, so the index can be enabled again. If the entry has another version of the grep format, the request returns `index_corrupt` and leaves the entry unchanged. A deployment that doesn't maintain the grep index returns `not_supported`.",
        params(("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID.")),
        responses(
            (status = 200, description = "Grep index disabled or already disabled", body = GrepIndex),
            (status = 400, description = "Invalid namespace ID", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace not found", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 501, description = "This deployment doesn't maintain the grep index", body = ErrorResponse),
            (status = 500, description = "The grep index is corrupt or its backing store is unavailable", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn disable_grep_index(
    State(state): State<Arc<HttpState>>,
    Extension(worker): Extension<GrepWorker<SharedObjectStore>>,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppQuery(_): AppQuery<NoQuery>,
    NoBody: NoBody,
) -> Result<Json<GrepIndex>, ApiResponseError> {
    let (worker_ref, state_ref, namespace_ref) = (&worker, &state, &namespace_id);
    // The mark comes before the request ends, so the end leaves the
    // session for the host's index work even when the call published
    // nothing.
    let outcome = run_as_writer(
        &state.namespaces,
        &namespace_id,
        Context::Service,
        |session| async move {
            let outcome = worker_ref.disable(&session).await.map_err(map_grep_error)?;
            state_ref.namespaces.mark_index_dirty(namespace_ref);
            Ok(outcome)
        },
    )
    .await?;
    match outcome {
        GrepDisableOutcome::Disabled | GrepDisableOutcome::NotEnabled => {}
        GrepDisableOutcome::Refused(refusal) => return Err(grep_publication_refused(refusal)),
    }
    Ok(Json(read_grep_index_status(&worker, &namespace_id).await?))
}

pub(super) fn map_grep_error(error: GrepError) -> ApiResponseError {
    ApiResponseError::from_error_response(error.code(), error.to_error_response())
}

/// Returns the error of a grep enable or disable whose install `refusal`
/// refused. Nothing that this request asked for was published.
///
/// When another enable or disable changed grep's entry first, the inputs
/// are gone and the same request can succeed when it's sent again, so the
/// error is `store_contention`. An enable or a disable adds no segment, so
/// any other refusal is a manifest that readers would refuse, which a bug
/// in the server makes and a retry makes again, so the error is
/// `server_error`, as for an invalid candidate on any other publication.
fn grep_publication_refused(refusal: InstallRefusal) -> ApiResponseError {
    match refusal {
        InstallRefusal::InputsGone => ApiResponseError::new(
            loonfs_types::ErrorCode::StoreContention,
            "another grep index publication changed the namespace first; retry",
        )
        .with_cause(loonfs_types::ErrorCause::LostRace),
        refusal => ApiResponseError::new(
            loonfs_types::ErrorCode::ServerError,
            &format!("the grep index publication was refused: {refusal:?}"),
        ),
    }
}
