//! The due report of a namespace, the maintenance job handlers of a
//! namespace and of a pool, and the close of a namespace's writer session.

use super::error::ApiResponseError;
use super::handlers_query::map_grep_error;
use loonfs_grep::entry::{grep_extension_name, GrepEntry};

use super::{AppJson, AppPath, AppQuery, HttpState, NamespaceIdPath, NoBody, NoQuery};
use crate::state::run_as_writer;
use axum::extract::State;
use axum::Json;
use loonfs::engine::ExtensionBuild;
use loonfs::{
    AdvanceRetentionFloorOptions, Build, CloseNamespaceReport, ClosedSession,
    MaintainMetadataOptions, Namespace, Writable,
};

#[cfg(feature = "openapi")]
use loonfs_types::ErrorResponse;
use loonfs_types::{
    CloseWriterSessionOutcome, CloseWriterSessionResponse, Context, DueMaintenanceResponse,
    ErrorCode, GcRequest, InstallJobOutcome, InstallRefusal, InstallRequest, InstallResponse,
    PoolId, RunMaintenanceJobRequest, RunMaintenanceJobResponse, RunPoolMaintenanceJobRequest,
    RunPoolMaintenanceJobResponse,
};
use std::sync::Arc;

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        get,
        operation_id = "get_due_maintenance",
        extensions(
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("admin")),
            ("x-fern-sdk-group-name" = json!(["maintenance", "due"])),
            ("x-fern-sdk-method-name" = json!("retrieve")),
            ("x-fern-request-name" = json!("GetDueMaintenanceRequest")),
        ),
        path = "/v0/maintenance/namespaces/{namespace_id}/due",
        tag = "maintenance",
        summary = "Get the namespace's due maintenance",
        description = "Returns the maintenance that the namespace's writer has due: a fold of the WAL tail, a metadata compaction unit, an advance of the retention floor under the namespace's retention window, and, on a server whose configuration includes the grep index (whether or not its writer builds), index work. Each item that isn't due yet reports when it becomes due, as a Unix time in milliseconds on the server's clock, as `on_wal_growth` for a fold whose WAL tail has no commit, as `on_commit` for a retention advance on a namespace with no commit above its floor, or as `no_window` for a retention advance on a namespace without a retention window. The report is a read. It reads the namespace's current manifest and WAL tail from the store, and for a namespace with a retention window the first commit above the floor and no other commit, claims nothing, opens no writer session and writes nothing, so it costs the same whether or not the server has a writer session for the namespace (6 requests for an idle namespace whose manifest is cached). On a server whose configuration includes the grep index, the check of index work loads the namespace's newest manifest again (3 more requests), and for an active index it also reads the change feed above the index.",
        params(("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID.")),
        responses(
            (status = 200, description = "The namespace's due maintenance", body = DueMaintenanceResponse),
            (status = 400, description = "Invalid namespace ID", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace not found", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn get_due_maintenance(
    State(state): State<Arc<HttpState>>,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppQuery(_): AppQuery<NoQuery>,
) -> Result<Json<DueMaintenanceResponse>, ApiResponseError> {
    let maintenance = state
        .maintenance
        .due(&namespace_id)
        .await
        .map_err(ApiResponseError::runtime)?;
    let grep_index_due = match &state.grep_indexing {
        Some(grep) => Some(
            grep.index_due(&namespace_id)
                .await
                .map_err(map_grep_error)?,
        ),
        None => None,
    };
    Ok(Json(DueMaintenanceResponse {
        namespace_id,
        maintenance,
        grep_index_due,
    }))
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "run_maintenance_job",
        extensions(
            ("x-loonfs-retry" = json!("not_idempotent")),
            ("x-loonfs-scope" = json!("admin")),
            ("x-fern-sdk-group-name" = json!(["maintenance", "jobs"])),
            ("x-fern-sdk-method-name" = json!("create")),
        ),
        path = "/v0/maintenance/namespaces/{namespace_id}/jobs",
        tag = "maintenance",
        summary = "Run one maintenance job",
        description = "Runs one maintenance job for the namespace. The body's `kind` selects the job, which is one of `metadata`, `gc`, `retention`, `retention_window`, or `install`. The response includes the same `kind` and the job's result. A deleted namespace accepts only `gc`. The `metadata`, `retention`, `retention_window`, and `install` jobs publish as the namespace's writer, so a server that isn't the namespace's writer claims the namespace first, and a writer in another process is fenced: its later requests that publish return `writer_fenced` until the namespace is closed on that server or the server restarts. A `metadata` job folds the WAL tail and compacts metadata until nothing is due, or until it publishes 16 compaction units. On a server whose `writer_builds` setting is off, the job folds the tail when a fold is due and runs no compaction unit. A compaction unit can take minutes, so the call can too. When the result's `outcome` is `due`, another `metadata` run continues the work. A `gc` job reads the current manifest, lists the snapshots, and then sweeps every object family under the namespace's prefix to the end, including the segments of extensions such as the grep index. The collection of the namespace's pool, which deletes content objects and upload records, is a job of the pool. Each listing starts at the beginning, and the job doesn't keep a position to continue from. A `retention` job advances the retention floor to the folded manifest head, or to the `target` that the body sets, which is a sequence (`seq`), a time (`cutoff`), or the namespace's own retention window (`window`). A `retention_window` job sets the namespace's retention window to `retention_window_ms`, or clears it when the body doesn't include that field. An `install` job installs the build result that a builder wrote to the namespace's store, and `build_id` is the ID that the builder's write returned. A builder makes a result outside the namespace's writer, either a compaction unit's result or an extension's result, and the body doesn't include the result. The job reads the result's object with one GET before the writer session opens. It then sends one HEAD for each output (each output segment, or each segment that an extension's result adds) and, when it installs, one manifest put, and returns `installed` with the number of the manifest that it published (`manifest_no`) and whether a compaction unit is due on it (`compaction_due`), or `refused` with the `reason`, which shows whether the builder plans again from the current manifest or builds again. A body that doesn't decode returns `invalid_request` before any store request. When the namespace's store has no result under `build_id`, the job returns `build_not_found`. A collection deletes a result that is older than the grace window, whether a job installed it or not, so a job that is sent after that returns `build_not_found` too. An object that doesn't decode as the build result of its key, a result planned from another namespace, a compaction unit's result without an input run or with an input run listed twice, a result that lists a run or a segment twice, an extension's result whose `state` has a member that core reads, and an extension other than `grep` on a server that builds the grep index return `invalid_request` after the GET and before any other store request. For an extension's result, the job then reads the extension's current entry through the writer session (2 requests in a session that has a position, or a load of the current manifest in one without), returns `refused` with `inputs_gone` when the result doesn't apply to that entry, and returns `invalid_request` when the extension can't read the entry after the change or that entry moves the index back, before any HEAD. The request's size doesn't depend on the result's. A result's document is at most 1 GiB, twice the limit of a manifest, because a result lists descriptors of one manifest as its inputs and descriptors of the next manifest as its outputs. The server reads the whole document into memory and keeps the decoded result until the job returns. The job waits for a compaction permit before the GET and keeps the permit until it returns, so the server keeps at most as many results in memory at once as its runtime has compaction permits (2 by default). The number of HEADs is the number of the result's outputs, so it follows the size of the unit that the builder built. A manifest within its 512 MiB limit lists at most about 1.5 million segment descriptors, so an install that publishes sends at most about 1.5 million HEADs. The HEADs come before the install's turn finds that a manifest would exceed that limit, and a result within its 1 GiB limit lists at most about 3 million outputs, so one install sends at most about 3 million HEADs.",
        params(("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID.")),
        request_body(content = RunMaintenanceJobRequest, description = "The maintenance job to run"),
        responses(
            (status = 200, description = "Maintenance job completed", body = RunMaintenanceJobResponse),
            (status = 400, description = "Invalid namespace ID or options", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Namespace not found, or for an `install` job, no build result under `build_id`, which returns `build_not_found`", body = ErrorResponse),
            (status = 410, description = "Namespace deleted", body = ErrorResponse),
            (status = 413, description = "JSON body exceeds the 2 MiB limit", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn run_maintenance_job(
    State(state): State<Arc<HttpState>>,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppQuery(_): AppQuery<NoQuery>,
    AppJson(request): AppJson<RunMaintenanceJobRequest>,
) -> Result<Json<RunMaintenanceJobResponse>, ApiResponseError> {
    let response = match request {
        RunMaintenanceJobRequest::Metadata(request) => {
            let options = MaintainMetadataOptions::from_request(request).map_err(|error| {
                ApiResponseError::runtime(error).with_body_field_params(&["/max_wal_tail_objects"])
            })?;
            let options = &options;
            return run_as_writer(
                &state.namespaces,
                &namespace_id,
                Context::Service,
                |namespace| async move {
                    namespace
                        .maintain_metadata_with_options(
                            &loonfs::MaintenanceCancellation::new(),
                            options,
                        )
                        .await
                        .map(|response| Json(RunMaintenanceJobResponse::Metadata(response)))
                        .map_err(ApiResponseError::runtime)
                },
            )
            .await;
        }
        RunMaintenanceJobRequest::Gc(GcRequest {}) => state
            .maintenance
            .gc(&namespace_id)
            .await
            .map(RunMaintenanceJobResponse::Gc),
        RunMaintenanceJobRequest::Retention(request) => {
            let options = &AdvanceRetentionFloorOptions::from_request(request);
            return run_as_writer(
                &state.namespaces,
                &namespace_id,
                Context::Service,
                |namespace| async move {
                    namespace
                        .advance_retention_floor_with_options(options)
                        .await
                        .map(|response| Json(RunMaintenanceJobResponse::Retention(response)))
                        .map_err(ApiResponseError::runtime)
                },
            )
            .await;
        }
        RunMaintenanceJobRequest::RetentionWindow(request) => {
            let retention_window_ms = request.retention_window_ms;
            return run_as_writer(
                &state.namespaces,
                &namespace_id,
                Context::Service,
                |namespace| async move {
                    namespace
                        .set_retention_window(retention_window_ms)
                        .await
                        .map(|response| Json(RunMaintenanceJobResponse::RetentionWindow(response)))
                        .map_err(ApiResponseError::runtime)
                },
            )
            .await;
        }
        RunMaintenanceJobRequest::Install(InstallRequest { build_id }) => {
            // The read checks that the result planned from this namespace.
            // An extension's result is read against the namespace's entry
            // before its install, so a result of another namespace is
            // rejected here, before the session opens. Without this check,
            // that read would report the result as one whose inputs are gone.
            //
            // The read waits for a compaction permit before its GET, and the
            // permit stays until the install returns, so the server's
            // compaction permits limit the results that it keeps in memory.
            let (build, _permit) = state
                .runtime
                .read_only()
                .namespace(&namespace_id)
                .get_build(&build_id)
                .await
                .map_err(ApiResponseError::runtime)?;
            ensure_extension_built_here(&state, &build)?;
            let namespace_id = &namespace_id;
            return run_as_writer(
                &state.namespaces,
                namespace_id,
                Context::Service,
                |namespace| async move {
                    if let Build::Extension(change) = &build {
                        if let Some(reason) = validate_extension_change(&namespace, change).await? {
                            return Ok(Json(RunMaintenanceJobResponse::Install(InstallResponse {
                                namespace_id: namespace_id.clone(),
                                outcome: InstallJobOutcome::Refused { reason },
                            })));
                        }
                    }
                    namespace
                        .install(build)
                        .await
                        .map(|outcome| {
                            Json(RunMaintenanceJobResponse::Install(InstallResponse {
                                namespace_id: namespace_id.clone(),
                                outcome: outcome.into(),
                            }))
                        })
                        .map_err(ApiResponseError::runtime)
                },
            )
            .await;
        }
    };
    response.map(Json).map_err(ApiResponseError::runtime)
}

/// Returns `invalid_request` for an extension's result that this server
/// doesn't install: a result of an extension other than grep, and a result
/// of grep on a server that doesn't build the grep index.
fn ensure_extension_built_here(state: &HttpState, build: &Build) -> Result<(), ApiResponseError> {
    let Build::Extension(build) = build else {
        return Ok(());
    };
    let name = build.name();
    if *name != grep_extension_name() || state.grep_indexing.is_none() {
        return Err(ApiResponseError::new(
            ErrorCode::InvalidRequest,
            &format!("this server doesn't install results of extension `{name}`"),
        )
        .with_param("/build_id"));
    }
    Ok(())
}

/// Checks `change`, a grep change that another process built, by grep's own
/// rules before its install: reads grep's current entry through
/// `namespace`, applies the change to it as the install does (see
/// [`ExtensionBuild::entry_after`]), and checks the entry after the change
/// with [`GrepEntry::validate_change`], which decodes it and applies grep's
/// rule between the two entries. Returns `inputs_gone` without a HEAD when
/// the change doesn't apply to the current entry, and `invalid_request` when
/// grep refuses the entry after the change.
///
/// The install checks only the segments that a change adds, so grep's rules
/// are checked here. The install publishes over an entry with the change
/// number that the change started from, and only an install changes an
/// entry, each to the next number, so the entry that the install publishes
/// over is the entry read here, and the entry that it publishes is the
/// entry checked here. The read is a read of the session, which reads from
/// its position when it has one and claims nothing.
async fn validate_extension_change(
    namespace: &Namespace<Writable>,
    change: &ExtensionBuild,
) -> Result<Option<InstallRefusal>, ApiResponseError> {
    let basis = namespace
        .load_extension_basis()
        .await
        .map_err(ApiResponseError::runtime)?;
    let current = basis.find_entry(change.name()).cloned();
    let Some(entry) = change
        .entry_after(current.as_ref())
        .map_err(|error| ApiResponseError::runtime(error.into()))?
    else {
        return Ok(Some(InstallRefusal::InputsGone));
    };
    GrepEntry::validate_change(current.as_ref(), &entry).map_err(|error| {
        ApiResponseError::new(
            ErrorCode::InvalidRequest,
            &format!("invalid grep change: {error}"),
        )
        .with_param("/build_id")
    })?;
    Ok(None)
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "close_writer_session",
        extensions(
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("admin")),
            ("x-fern-sdk-group-name" = json!(["maintenance", "writerSession"])),
            ("x-fern-sdk-method-name" = json!("close")),
            ("x-fern-request-name" = json!("CloseWriterSessionRequest")),
        ),
        path = "/v0/maintenance/namespaces/{namespace_id}/writer_session/close",
        tag = "maintenance",
        summary = "Close the namespace's writer session",
        description = "Closes this server's writer session of the namespace, for a planned move of the namespace to another server. The server refuses new work through the session, waits for the commits that the session admitted and for a running fold, cancels the session's metadata compaction, and then folds the commits left in the session's WAL tail, so the next writer doesn't replay them. The close never claims the namespace. It folds only from the position that the session keeps, under the session's writer epoch, so a session whose tail has no commit, or that has no position (it dropped its position after a failed load), closes without a store request, and reports `tail_folded` as `false` when it had no position. A request that already had the session's handle fails with 503 `writer_session_closed`. A request that arrives during the close waits for it and then opens a new session, which claims the namespace back, unless the close finds that another writer fenced the session, in which case the request returns `writer_fenced`. Any later request to this server that claims (a write, a maintenance job, a grep index enable or disable, a deletion, a snapshot that folds, or a job of this server's maintenance round when the server sends jobs) claims the namespace back too, so stop every such request to this server before you close the session. The response's `outcome` is `closed`, with the commits that the close waited for and whether it left the tail folded (`tail_folded`), when the server had an open writer session for the namespace and closed it, and `not_open` when it had none (including a namespace that doesn't exist), or when another writer had fenced the session. Closing a fenced session drops it, so this server's next write opens a new session, which claims the namespace. A request that arrives while another's close runs joins it and returns its outcome, and a request sent after it ended returns `not_open`. A request that reaches the server during its shutdown returns 503 `shutting_down` and closes nothing, because the shutdown closes every session. If the connection ends while the close runs, the close goes on to its end.",
        params(("namespace_id" = loonfs_types::NamespaceId, Path, description = "The namespace ID.")),
        responses(
            (status = 200, description = "Writer session closed, or none to close", body = CloseWriterSessionResponse),
            (status = 400, description = "Invalid namespace ID, or a request body", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn close_writer_session(
    State(state): State<Arc<HttpState>>,
    NamespaceIdPath(namespace_id): NamespaceIdPath,
    AppQuery(_): AppQuery<NoQuery>,
    NoBody: NoBody,
) -> Result<Json<CloseWriterSessionResponse>, ApiResponseError> {
    let report = state
        .namespaces
        .close(&namespace_id)
        .await
        .map_err(ApiResponseError::runtime)?;
    // A session that another writer fenced, before the close or during its
    // drain, or that had stopped admitting work, wasn't open when the close
    // ended.
    let outcome = match report {
        Some(CloseNamespaceReport {
            closed:
                Some(ClosedSession {
                    drained_commits,
                    tail_folded,
                }),
            fenced: None,
        }) => CloseWriterSessionOutcome::Closed {
            drained_commits: u64::try_from(drained_commits)
                .expect("a count of admitted commits should fit in a u64"),
            tail_folded,
        },
        Some(CloseNamespaceReport { .. }) | None => CloseWriterSessionOutcome::NotOpen,
    };
    Ok(Json(CloseWriterSessionResponse {
        namespace_id,
        outcome,
    }))
}

/// The `pool_id` path segment of the pool routes.
#[derive(Debug, serde::Deserialize)]
pub(super) struct PoolSegment {
    pool_id: PoolId,
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        post,
        operation_id = "run_pool_maintenance_job",
        extensions(
            ("x-loonfs-retry" = json!("not_idempotent")),
            ("x-loonfs-scope" = json!("admin")),
            ("x-fern-sdk-group-name" = json!(["maintenance", "pools", "jobs"])),
            ("x-fern-sdk-method-name" = json!("create")),
        ),
        path = "/v0/maintenance/pools/{pool_id}/jobs",
        tag = "maintenance",
        summary = "Run one maintenance job on a pool",
        description = "Runs one maintenance job for the pool. The body's `kind` selects the job, which is `gc`. The response includes the same `kind` and the job's result. A `gc` job lists the pool's upload sessions and member entries, reads the roots of every member of the pool, and then sweeps the pool's content objects and upload records to the end. Each listing starts at the beginning, and the job doesn't keep a position to continue from.",
        params(("pool_id" = loonfs_types::PoolId, Path, description = "The pool ID.")),
        request_body(content = RunPoolMaintenanceJobRequest, description = "The maintenance job to run"),
        responses(
            (status = 200, description = "Maintenance job completed", body = RunPoolMaintenanceJobResponse),
            (status = 400, description = "Invalid pool ID or options", body = ErrorResponse),
            (status = 401, description = "Unauthorized", body = ErrorResponse),
            (status = 404, description = "Pool not found", body = ErrorResponse),
            (status = 413, description = "JSON body exceeds the 2 MiB limit", body = ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn run_pool_maintenance_job(
    State(state): State<Arc<HttpState>>,
    AppPath(PoolSegment { pool_id }): AppPath<PoolSegment>,
    AppQuery(_): AppQuery<NoQuery>,
    AppJson(request): AppJson<RunPoolMaintenanceJobRequest>,
) -> Result<Json<RunPoolMaintenanceJobResponse>, ApiResponseError> {
    let RunPoolMaintenanceJobRequest::Gc(GcRequest {}) = request;
    state
        .maintenance
        .gc_pool(&pool_id)
        .await
        .map(|report| Json(RunPoolMaintenanceJobResponse::Gc(report)))
        .map_err(ApiResponseError::runtime)
}
