//! The probe routes, `/health` and `/readiness`, which a host adds to the
//! contract routes with [`probe_routes`](crate::probe_routes).

use super::error::error_response;
use crate::HttpState;
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use loonfs_types::{ErrorCode, ErrorResponse};
use std::sync::Arc;

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        get,
        operation_id = "get_health",
        extensions(
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-fern-ignore" = json!(true)),
        ),
        path = "/health",
        tag = "system",
        summary = "Check health",
        description = "Returns `ok` when the server is running. The route is exempt from the request cap, but it still needs a connection slot.",
        security(()),
        responses(
            (status = 200, description = "Server health check", body = String),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn get_health() -> &'static str {
    "ok"
}

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        get,
        operation_id = "get_readiness",
        extensions(
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-fern-ignore" = json!(true)),
        ),
        path = "/readiness",
        tag = "system",
        summary = "Check readiness",
        description = "Returns `ready` while the server admits new work. Once shutdown begins and the publisher stops admitting work, the route returns 503 `shutting_down` so that load balancers can drain the instance. `/health` remains the liveness probe, and it reports only that the process is up. Both probes are exempt from the request cap, but they still need a connection slot.",
        security(()),
        responses(
            (status = 200, description = "The server admits new work", body = String),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn get_readiness(State(state): State<Arc<HttpState>>) -> Response {
    if state.runtime.is_shutting_down() {
        return error_response(
            ErrorCode::ShuttingDown,
            ErrorResponse::new(
                ErrorCode::ShuttingDown,
                "the server is shutting down and no longer admits new work",
            ),
        );
    }
    "ready".into_response()
}
