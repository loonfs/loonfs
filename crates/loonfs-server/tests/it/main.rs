//! One binary for the crate's integration tests: every former
//! `tests/<name>.rs` file is a module here, so the suite links once and
//! runs its tests as threads instead of as separate processes.

#![allow(clippy::panic, reason = "an integration test binary is test code")]

mod check_config;
mod common;
mod config;
mod host_routes;
mod http_connections;
mod http_metrics;
mod http_tls;
mod ssd_tier;
