//! The routes that the server adds outside `/v0`: health, readiness and
//! metrics.

use crate::common::http_split_support::test_config;
use crate::common::start_server;
use loonfs_test_support::http::raw_agent;
use tempfile::tempdir;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operational_routes_ignore_query_strings() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-query-strictness",
        "http-query-strictness",
    ))
    .await;

    // Operational routes outside `/v0` ignore query parameters used by
    // probes and scrapers.
    for path in ["health", "readiness", "metrics"] {
        let response = raw_agent()
            .get(&format!("{}/{path}?cache_buster=1", harness.server_url))
            .set("authorization", "Bearer test-token")
            .set("Loonfs-Context", "service")
            .call()
            .unwrap_or_else(|error| panic!("`/{path}` ignores query strings, got {error:?}"));
        assert_eq!(response.status(), 200);
    }

    harness.server.abort();
}
