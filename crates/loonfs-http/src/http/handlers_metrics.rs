//! The metrics route, `/metrics`, which a host adds to the contract routes
//! with [`metrics_routes`](crate::metrics_routes).

use super::exposition::{render_metrics, METRICS_CONTENT_TYPE};
use crate::HttpState;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use std::sync::Arc;

#[cfg_attr(
    feature = "openapi",
    utoipa::path(
        get,
        operation_id = "get_metrics",
        extensions(
            ("x-loonfs-retry" = json!("idempotent")),
            ("x-loonfs-scope" = json!("admin")),
            ("x-fern-ignore" = json!(true)),
        ),
        path = "/metrics",
        tag = "system",
        summary = "Scrape metrics",
        description = "Returns this process's metrics in Prometheus text exposition format \
                       0.0.4. Unlike `/health` and `/readiness`, the route requires the \
                       deployment's bearer token.",
        responses(
            (status = 200, description = "Prometheus text exposition", body = String),
            (status = 401, description = "Missing or invalid bearer token", body = loonfs_types::ErrorResponse),
            crate::http::openapi::UnavailableResponses
        )
    )
)]
pub(super) async fn get_metrics(State(state): State<Arc<HttpState>>) -> Response {
    (
        [(CONTENT_TYPE, METRICS_CONTENT_TYPE)],
        render_metrics(&state),
    )
        .into_response()
}
