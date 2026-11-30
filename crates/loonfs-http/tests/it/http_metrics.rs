//! What a scrape of a running host actually returns.

use crate::common::http_split_support::*;
use crate::common::{app, scrape, series, start_server};
use loonfs_client::NamespacePath;
use loonfs_test_support::http::raw_agent;
use loonfs_test_support::ids::namespace_id;
use std::collections::BTreeMap;
use tempfile::tempdir;

/// Object-store calls of every operation and outcome, summed.
fn object_store_calls(scrape: &BTreeMap<String, f64>) -> f64 {
    scrape
        .iter()
        .filter(|(series, _)| series.starts_with("loonfs_object_store_operations_total{"))
        .map(|(_, calls)| calls)
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scrape_reports_requests_object_store_calls_and_cache_metrics() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-test",
        "http-metrics",
    ))
    .await;

    let namespace = namespace_id("metered");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    let target = NamespacePath::parse("metered", "/note.txt").expect("parse path");
    harness
        .client
        .put_file_with_options(&target, b"body", &replace_file_options())
        .await
        .expect("write file");
    harness
        .client
        .get_namespace(&namespace)
        .await
        .expect("read status");

    let first = scrape(&harness.server_url, Some("test-token")).expect("scrape");

    // Requests are labeled by the route template axum matched, never by the
    // path, because the namespace ID in that path would be an unbounded label.
    // Labels render in sorted order, so a scrape of the same readings is
    // byte-stable however the instrument was registered.
    let status_route = "loonfs_server_requests_total{method=\"GET\",\
                        route=\"/v0/namespaces/{namespace_id}\",status_class=\"2xx\"}";
    assert_eq!(series(&first, status_route), 1.0);
    assert_eq!(
        series(
            &first,
            "loonfs_server_requests_total{method=\"POST\",route=\"/v0/namespaces\",\
             status_class=\"2xx\"}"
        ),
        1.0
    );
    assert!(first
        .keys()
        .all(|series| !series.contains("/v0/namespaces/metered")));
    assert!(
        series(
            &first,
            "loonfs_server_request_seconds_count{route=\"/v0/namespaces/{namespace_id}\"}"
        ) >= 1.0
    );

    // The scrape includes object-store activity from the recorder and cache
    // activity from the caches' stats.
    assert!(
        series(
            &first,
            "loonfs_object_store_operations_total{key_class=\"wal_object\",\
             operation=\"put\",result=\"ok\"}"
        ) > 0.0
    );
    assert!(
        series(
            &first,
            "loonfs_object_store_bytes_in_total{operation=\"put\"}"
        ) > 0.0
    );
    assert!(first.contains_key("loonfs_segment_cache_gets_total{tier=\"memory\",result=\"hit\"}"));
    assert!(first.contains_key("loonfs_grep_cache_gets_total{result=\"hit\"}"));
    assert!(first.contains_key("loonfs_wal_tail_cache_retained_decoded_bytes"));
    assert_eq!(
        series(&first, "loonfs_server_upload_permits_available"),
        8.0,
        "no transfer is in flight, so every configured slot is free"
    );
    for grep_steps in ["loonfs_grep_steps_running", "loonfs_grep_steps_waiting"] {
        assert_eq!(series(&first, grep_steps), 0.0, "no grep step is in flight");
    }

    // Counters are counters: a second status read moves that series and
    // only that series. The read asks for `strong`, so it confirms the head
    // with object-store calls of its own.
    harness
        .client
        .strong()
        .get_namespace(&namespace)
        .await
        .expect("read status again");
    let second = scrape(&harness.server_url, Some("test-token")).expect("second scrape");
    assert_eq!(series(&second, status_route), 2.0);
    assert!(
        object_store_calls(&second) > object_store_calls(&first),
        "the second read made object-store calls of its own"
    );

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unmatched_paths_share_one_route_label() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-test",
        "http-metrics-unmatched",
    ))
    .await;

    for path in ["/wp-login.php", "/admin", "/v0/nope"] {
        let _ = raw_agent()
            .get(&format!("{}{path}", harness.server_url))
            .call();
    }

    let scraped = scrape(&harness.server_url, Some("test-token")).expect("scrape");
    assert_eq!(
        series(
            &scraped,
            "loonfs_server_requests_total{method=\"GET\",route=\"unmatched\",\
             status_class=\"4xx\"}"
        ),
        3.0
    );
    assert!(scraped.keys().all(|series| !series.contains("wp-login")));

    harness.server.abort();
}

/// Checks that a scrape renders every counter and gauge of the metadata
/// cache and the grep cache exactly once, so the recorder's snapshot
/// doesn't include a second copy of any of them.
#[tokio::test]
async fn runtime_and_grep_cache_metrics_render_from_the_cache_stats() {
    let temp_dir = tempdir().expect("tempdir");
    let (_router, host) = app(test_config(
        temp_dir.path().join("store"),
        "cache-metrics-writer",
        "cache-metrics",
    ))
    .await;
    assert!(
        host.http.grep_service.is_some(),
        "the test config serves grep"
    );
    let rendered = loonfs_http::render_metrics(&host.http);

    for name in [
        "loonfs_head_cache_gets_total",
        "loonfs_head_cache_evictions_total",
        "loonfs_head_cache_evicted_decoded_bytes_total",
        "loonfs_head_cache_rejections_total",
        "loonfs_head_cache_rejected_decoded_bytes_total",
        "loonfs_segment_cache_gets_total",
        "loonfs_segment_cache_inserts_total",
        "loonfs_segment_cache_evictions_total",
        "loonfs_segment_cache_rejections_total",
        "loonfs_segment_cache_filter_skips_total",
        "loonfs_segment_cache_filter_false_positives_total",
        "loonfs_manifest_cache_gets_total",
        "loonfs_manifest_cache_inserts_total",
        "loonfs_manifest_cache_evictions_total",
        "loonfs_manifest_cache_rejections_total",
        "loonfs_wal_tail_cache_gets_total",
        "loonfs_wal_tail_cache_inserts_total",
        "loonfs_wal_tail_cache_evictions_total",
        "loonfs_wal_tail_cache_evicted_decoded_bytes_total",
        "loonfs_wal_tail_cache_rejections_total",
        "loonfs_wal_tail_cache_rejected_decoded_bytes_total",
        "loonfs_content_object_cache_gets_total",
        "loonfs_content_object_cache_inserts_total",
        "loonfs_content_object_cache_evictions_total",
        "loonfs_grep_cache_gets_total",
        "loonfs_grep_cache_inserts_total",
        "loonfs_grep_cache_evictions_total",
        "loonfs_grep_publications_total",
    ] {
        assert_eq!(
            rendered
                .matches(&format!("# TYPE {name} counter\n"))
                .count(),
            1,
            "counter `{name}`"
        );
    }
    for name in [
        "loonfs_segment_cache_retained_decoded_bytes",
        "loonfs_manifest_cache_retained_decoded_bytes",
        "loonfs_head_cache_retained_decoded_bytes",
        "loonfs_wal_tail_cache_retained_decoded_bytes",
        "loonfs_content_object_cache_retained_decoded_bytes",
        "loonfs_grep_cache_retained_decoded_bytes",
    ] {
        assert_eq!(
            rendered.matches(&format!("# TYPE {name} gauge\n")).count(),
            1,
            "gauge `{name}`"
        );
    }
}
