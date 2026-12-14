//! One binary for the crate's integration tests: every former
//! `tests/<name>.rs` file is a module here, so the suite links once and
//! runs its tests as threads instead of as separate processes.

#![allow(clippy::panic, reason = "an integration test binary is test code")]

mod common;
mod content_index;
mod content_order;
mod entry_format;
mod golden_formats;
mod grams_index;
mod grep_forks;
mod grep_page_permits;
mod grep_publication;
mod grep_reorganize;
mod grep_service_differential;
mod grep_step_permits;
mod grep_steps;
mod grep_worker;
mod large_value_rows;
mod later_pages;
mod replaced_manifests;
