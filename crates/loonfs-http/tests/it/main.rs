//! The HTTP API's integration tests: the OpenAPI contract, the maintenance
//! scheduler through the crate's public API, and the HTTP API served by a
//! test host on a loopback port.

#![allow(clippy::panic, reason = "an integration test binary is test code")]

mod client_transport;
mod common;
mod direct_put_real_provider;
mod grep_modes;
mod host_routes;
mod http_admission;
mod http_attributes;
mod http_attribution;
mod http_auth;
mod http_commits;
mod http_inodes;
mod http_limits;
mod http_maintenance;
mod http_merges;
mod http_metrics;
mod http_pagination;
mod http_paths;
mod http_retry;
mod http_smoke;
mod http_snapshot_reads;
mod http_snapshots;
mod http_uploads;
#[cfg(feature = "openapi")]
mod openapi;
mod scheduler;
mod ssd_tier;
