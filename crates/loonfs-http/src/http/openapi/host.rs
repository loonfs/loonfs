//! The OpenAPI description of the metrics route, which a host implements.

#[utoipa::path(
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
)]
#[expect(
    dead_code,
    reason = "OpenAPI metadata for a route implemented by the host"
)]
fn get_metrics() {}
