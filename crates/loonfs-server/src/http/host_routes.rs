//! The host routes the server adds to the contract routes: the probe routes
//! of `loonfs-http`, and metrics.

use super::metrics;
use super::serve::AppState;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use loonfs_http::{authenticate_routes, observe_routes, probe_routes};

pub(super) fn router(state: AppState) -> Router {
    let http = loonfs_http::router(state.http.clone());
    let authenticated = authenticate_routes(
        Router::new()
            .route("/metrics", get(get_metrics))
            .with_state(state.clone()),
        &state.http,
    );
    http.merge(probe_routes(&state.http))
        .merge(observe_routes(authenticated, &state.http))
}

async fn get_metrics(State(state): State<AppState>) -> Response {
    let rendered = metrics::render(&state);
    ([(CONTENT_TYPE, "text/plain; version=0.0.4")], rendered).into_response()
}
