//! The Prometheus rendering of a host's metrics, which the metrics route
//! returns ([`metrics_routes`](crate::metrics_routes)).

mod caches;
mod prometheus;

use self::caches::{
    render_grep_block_cache, render_grep_worker_block_cache, render_metadata_cache,
};
pub use self::prometheus::render_metrics_snapshot;
use self::prometheus::{write_counter, write_gauge};
use crate::{GrepIndexing, HttpState, RequestLimit};
use loonfs::PermitCounts;
use loonfs_grep::GrepPublicationStats;

/// The `Content-Type` of [`render_metrics`]'s text, the Prometheus text
/// exposition format 0.0.4.
pub const METRICS_CONTENT_TYPE: &str = "text/plain; version=0.0.4";

/// Renders the metrics of the host of `state` in the Prometheus text
/// exposition format 0.0.4, as [`metrics_routes`](crate::metrics_routes)
/// returns them.
///
/// The text has the snapshot of the recorder of [`HttpState::metrics`], which
/// the HTTP API and a runtime built with that recorder report to, and then
/// the values that a scrape reads from the state: the stats of the runtime's
/// metadata cache and of grep's caches, the grep steps that are running and
/// waiting, the process's resident set size on Linux, and the free transfer
/// slots. A host without grep gets no grep series, because zeros would
/// suggest an idle cache. The snapshot is the recorder's, so a host whose
/// states report to one recorder gets the same snapshot from each state, and
/// renders it once with [`render_metrics_snapshot`].
pub fn render_metrics(state: &HttpState) -> String {
    let http = state;
    let mut rendered = render_metrics_snapshot(&http.metrics.snapshot());
    render_metadata_cache(&mut rendered, &http.runtime.metadata_cache().stats());
    // A host that doesn't serve grep has no grep cache. Reporting zeros
    // would incorrectly suggest that the cache is idle.
    if let Some(service) = &http.grep_service {
        render_grep_block_cache(&mut rendered, &service.block_cache_stats());
    }
    let grep_worker = http.grep_indexing.as_ref().map(GrepIndexing::worker);
    if let Some(worker) = grep_worker {
        render_grep_worker_block_cache(&mut rendered, &worker.block_cache_stats());
    }
    render_scrape_gauges(
        &mut rendered,
        grep_worker.map(|worker| worker.step_budget().stats()),
        http.upload_permits().available_permits(),
        http.download_permits().available_permits(),
        http.request_limit().map_or(0, RequestLimit::in_flight),
    );
    // A host that doesn't maintain grep publishes no grep entries, and
    // zeros would suggest that its index steps publish nothing.
    if let Some(worker) = grep_worker {
        render_grep_publications(&mut rendered, worker.publication_stats());
    }
    rendered
}

/// Writes how the grep worker's publications of grep's entry ended, as one
/// counter with an `outcome` label.
///
/// Listing every field makes this code fail to compile when
/// `GrepPublicationStats` gains a field, which ensures a new outcome is
/// considered for export.
fn render_grep_publications(rendered: &mut String, stats: GrepPublicationStats) {
    let GrepPublicationStats { published, refused } = stats;
    write_counter(
        rendered,
        "loonfs_grep_publications",
        "Publications of grep's entry by this server's index steps, by outcome",
        &[
            (&[("outcome", "published")], published),
            (&[("outcome", "refused")], refused),
        ],
    );
}

/// Appends current gauge values sampled during a scrape: grep steps, Linux
/// process RSS, and available transfer slots.
fn render_scrape_gauges(
    rendered: &mut String,
    grep_steps: Option<PermitCounts>,
    upload_permits: usize,
    download_permits: usize,
    in_flight_requests: usize,
) {
    if let Some(PermitCounts { running, waiting }) = grep_steps {
        for (name, description, value) in [
            (
                "loonfs_grep_steps_running",
                "Grep build and reorganize steps holding a step permit right now",
                running,
            ),
            (
                "loonfs_grep_steps_waiting",
                "Grep build and reorganize steps waiting for a step permit right now",
                waiting,
            ),
        ] {
            write_gauge(rendered, name, description, value);
        }
    }
    if let Some(resident_bytes) = process_resident_bytes() {
        write_gauge(
            rendered,
            "loonfs_process_resident_bytes",
            "Resident set size of the server process, sampled at scrape",
            resident_bytes,
        );
    }
    for (name, description, value) in [
        (
            "loonfs_server_in_flight_requests",
            "Requests holding a request permit through response completion",
            in_flight_requests,
        ),
        (
            "loonfs_server_upload_permits_available",
            "Proxied-upload slots free right now",
            upload_permits,
        ),
        (
            "loonfs_server_download_permits_available",
            "Proxied-content-read slots free right now",
            download_permits,
        ),
    ] {
        write_gauge(rendered, name, description, value);
    }
}

/// Parses `VmRSS:` (always reported in KiB) from Linux `/proc/self/status`,
/// avoiding assumptions about the host page size.
fn parse_proc_status_vm_rss_bytes(status: &str) -> Option<u64> {
    status.lines().find_map(|line| {
        let rest = line.strip_prefix("VmRSS:")?;
        let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
        Some(kib.saturating_mul(1024))
    })
}

/// Reads the Linux resident set size for this process.
#[cfg(target_os = "linux")]
fn process_resident_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    parse_proc_status_vm_rss_bytes(&status)
}

#[cfg(not(target_os = "linux"))]
fn process_resident_bytes() -> Option<u64> {
    let _ = parse_proc_status_vm_rss_bytes;
    None
}

#[cfg(test)]
mod tests;
