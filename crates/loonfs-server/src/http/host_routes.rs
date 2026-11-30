//! The host routes that the server adds to the contract routes: the probe
//! routes and the metrics route of `loonfs-http`.

use super::serve::AppState;
use axum::Router;
use loonfs_http::{metrics_routes, probe_routes};

pub(super) fn router(state: AppState) -> Router {
    loonfs_http::router(state.http.clone())
        .merge(probe_routes(&state.http))
        .merge(metrics_routes(&state.http))
}
