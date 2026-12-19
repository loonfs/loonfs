//! One binary for the crate's integration tests: every former
//! `tests/<name>.rs` file is a module here, so the suite links once and
//! runs its tests as threads instead of as separate processes.
//!
//! `tests/operation_spans.rs` stays a binary of its own; the comment there
//! explains why it cannot share a process.

#![allow(clippy::panic, reason = "an integration test binary is test code")]

mod access_change_reload;
mod access_namespace;
mod access_reads;
mod append_read_extents;
mod attributes;
mod attribution_rows;
mod binding_version;
mod builds;
mod bulk_file_reads;
mod cache_seeding;
mod capability_conformance;
mod cold_stat_requests;
mod commit_retry;
mod common;
mod compaction_calls;
mod concurrent_folds;
mod content_ref_read_access;
mod content_request_accounting;
mod deletion_expiry;
mod derived_paths;
mod diff_reads;
mod direct_put;
mod directory_page_reads;
mod expired_deletions;
mod fork_head;
mod handles;
mod handoff;
mod immutable_view_inputs;
mod inactive_namespace_staging;
mod inline_checksum_algorithm;
mod inline_content;
mod inline_retry;
mod inode_reads;
mod invalidation;
mod maintenance;
mod maintenance_admission;
mod merge_collection;
mod merge_read_attribution;
mod merge_reads;
mod metrics_instruments;
mod namespace;
mod namespace_list;
mod newer_manifests;
mod pagination;
mod publication;
mod publish_discovery;
mod read_consistency;
mod read_view;
mod refusal_confirmation;
mod replaced_basis;
mod restore_deleted;
mod retained_views;
mod retention_window_change;
mod retired_commit;
mod runtime_config;
mod session_folds;
mod snapshot_requests;
mod snapshots;
mod spawned_commit;
mod staged_content_reclamation;
mod standalone_maintenance;
mod streamed_put;
mod streamed_read;
mod takeover_reads;
mod writer_position_reads;
