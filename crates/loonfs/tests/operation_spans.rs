//! Checks operation spans for the writer, reader, and maintenance handles,
//! and the phase spans that enclose the manifest puts of a compaction unit
//! and of a retention advance.
//!
//! This is a separate binary because the tests install a subscriber with
//! `set_default`, and tracing caches per-callsite interest for the whole
//! process.

#![allow(clippy::panic, reason = "an integration test binary is test code")]

mod capture;

use capture::take_log;
use loonfs::LoonFs;
use loonfs_test_support::block_on::block_on;
use loonfs_test_support::ids::namespace_id;
use loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS;
use tempfile::tempdir;

fn closed_spans(log: &str, span_name: &str) -> Vec<serde_json::Value> {
    log.lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("captured JSON event"))
        // `span` is the span closing; `spans` also includes its ancestors.
        // A child's close event must not count as another parent close.
        .filter(|event| event["fields"]["message"] == "close" && event["span"]["name"] == span_name)
        .collect()
}

#[test]
fn every_handle_emits_an_operation_span_with_its_namespace() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("operation-spans");
    let (captured, _guard) = capture::capture(true);

    block_on(async {
        let writer = capture::writer(temp_dir.path(), "operation-span-writer").await;
        writer
            .create_namespace(&namespace_id, &loonfs_test_support::test_actor())
            .await
            .expect("create namespace");
        writer
            .open_namespace(&namespace_id)
            .expect("open namespace")
            .update_access(
                "/",
                &loonfs_test_support::test_actor(),
                loonfs::AccessState {
                    boundary: false,
                    grants: loonfs_types::AccessGrants::default(),
                },
            )
            .await
            .expect("set the root access row");

        let reader = writer.read_only();
        let namespace = reader.namespace(&namespace_id);
        namespace.stat("/").await.expect("stat namespace root");
        namespace.metadata().await.expect("read namespace state");

        let maintenance =
            LoonFs::builder_with_store(writer.object_store(), loonfs::Context::Service)
                .writer_id(loonfs_test_support::ids::writer_id(
                    "operation-span-maintenance",
                ))
                .build()
                .await
                .expect("build maintenance")
                .maintenance();
        maintenance
            .diagnostics(&namespace_id)
            .await
            .expect("read namespace diagnostics");
        writer
            .open_namespace(&namespace_id)
            .expect("open the namespace")
            .maintain_metadata_while_due(&loonfs::MaintenanceCancellation::new())
            .await
            .expect("maintain metadata");
    });

    let log = take_log(&captured);
    for span_name in [
        "loonfs.create_namespace",
        "loonfs.update_access",
        "loonfs.stat",
        "loonfs.metadata",
        "loonfs.diagnostics",
        "loonfs.maintain_metadata_while_due",
    ] {
        let operation = span_name.trim_start_matches("loonfs.");
        assert!(
            closed_spans(&log, span_name).iter().any(|event| {
                event["span"]["namespace_id"] == "operation-spans"
                    && event["span"]["operation"] == operation
            }),
            "`{span_name}` lacks a close event with its namespace and operation in:\n{log}"
        );
    }
}

/// Checks that each compaction unit's manifest put, which the unit sends in
/// its turn of the session's publication lane after it writes its output, is
/// in the unit's `metadata_compaction_step` phase span, as its writes are.
#[test]
fn a_compaction_units_manifest_put_is_in_its_compaction_span() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("compaction-unit-span");
    let (captured, _guard) = capture::capture(true);

    let (report, log) = block_on(async {
        let writer = capture::writer(temp_dir.path(), "compaction-unit-span-writer").await;
        let actor = loonfs_test_support::test_actor();
        writer
            .create_namespace(&namespace_id, &actor)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .expect("open namespace");
        // One fold per commit leaves the delta runs that make a unit due.
        for index in 0..DEFAULT_MAX_DELTA_RUNS.get() {
            namespace
                .put_file(&format!("/note-{index}"), b"data", &actor)
                .await
                .expect("put file");
            namespace.fold_wal().await.expect("fold");
        }
        let _setup_log = take_log(&captured);
        let report = namespace
            .maintain_metadata_while_due(&loonfs::MaintenanceCancellation::new())
            .await
            .expect("maintain metadata");
        (report, take_log(&captured))
    });

    assert!(
        report.response.compaction_units > 0,
        "the call published no compaction unit: {report:?}"
    );
    let puts = manifest_put_ancestors(&log);
    assert_eq!(
        u64::try_from(puts.len()).expect("a put count"),
        report.response.compaction_units,
        "one manifest put for each unit:\n{log}"
    );
    for put in &puts {
        assert!(
            put.iter()
                .any(|span| span["phase"] == "metadata_compaction_step"),
            "a unit's manifest put is outside its compaction span: {put:?}"
        );
    }
    // The units run one after another, so each compaction span closes after
    // its own put and before the next unit's put. One put between two closes
    // means that the puts have distinct compaction spans as parents.
    let mut puts_in_unit = 0;
    let mut units = 0;
    for event in closed_spans(&log, "loonfs.phase") {
        match event["span"]["phase"].as_str() {
            Some("publish_manifest") => puts_in_unit += 1,
            Some("metadata_compaction_step") => {
                assert_eq!(puts_in_unit, 1, "one manifest put in each unit:\n{log}");
                puts_in_unit = 0;
                units += 1;
            }
            _ => {}
        }
    }
    assert_eq!(puts_in_unit, 0, "a manifest put outside a unit:\n{log}");
    assert_eq!(units, report.response.compaction_units);
}

/// Checks that the manifest of a retention advance, which folds what arrived
/// after the advance's ordinary fold and raises the floor in the same
/// manifest, is put in a `wal_fold` phase span, as every fold's manifest is.
#[test]
fn a_retention_advances_paused_fold_puts_its_manifest_in_a_fold_span() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("paused-fold-span");
    let (captured, _guard) = capture::capture(true);

    let (advanced, log) = block_on(async {
        let base = capture::writer(temp_dir.path(), "paused-fold-span-base").await;
        let (writer, clock) =
            loonfs::test_support::writer_with_offset_clock(base.object_store(), "paused-fold")
                .await;
        let actor = loonfs_test_support::test_actor();
        writer
            .create_namespace(&namespace_id, &actor)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .expect("open namespace");
        namespace
            .put_file("/note", b"data", &actor)
            .await
            .expect("put file");
        // With the tail folded, the advance's ordinary fold publishes
        // nothing, so its one put is the manifest of the paused fold.
        namespace.fold_wal().await.expect("fold");
        let _setup_log = take_log(&captured);
        let advanced = clock
            .past_the_grace_window(namespace.advance_retention_floor())
            .await
            .expect("advance the retention floor");
        (advanced, take_log(&captured))
    });

    assert!(
        advanced.retention_floor_seq.0 > 0,
        "the advance left the floor where it was: {advanced:?}"
    );
    let puts = manifest_put_ancestors(&log);
    assert_eq!(puts.len(), 1, "one manifest put for the advance:\n{log}");
    assert!(
        puts[0].iter().any(|span| span["phase"] == "wal_fold"),
        "the paused fold's manifest put is outside a fold span: {:?}",
        puts[0]
    );
}

/// Returns the spans that enclose each manifest put in `log`, from the close
/// events of its `publish_manifest` phase spans.
fn manifest_put_ancestors(log: &str) -> Vec<Vec<serde_json::Value>> {
    closed_spans(log, "loonfs.phase")
        .into_iter()
        .filter(|event| event["span"]["phase"] == "publish_manifest")
        .map(|event| {
            event["spans"]
                .as_array()
                .expect("the close event lists its spans")
                .clone()
        })
        .collect()
}

#[test]
fn delegated_writer_calls_close_one_operation_span() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("operation-span-counts");
    let (captured, _guard) = capture::capture(true);

    let (create_log, put_log) = block_on(async {
        let writer = capture::writer(temp_dir.path(), "operation-span-count-writer").await;
        writer
            .create_namespace(&namespace_id, &loonfs_test_support::test_actor())
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .expect("open namespace");
        let _setup_log = take_log(&captured);
        namespace
            .create_directory("/docs", &loonfs_test_support::test_actor())
            .await
            .expect("create directory");
        let create_log = take_log(&captured);
        namespace
            .put_file(
                "/docs/file.txt",
                b"body",
                &loonfs_test_support::test_actor(),
            )
            .await
            .expect("put file");
        let put_log = take_log(&captured);
        (create_log, put_log)
    });

    let create_directory = closed_spans(&create_log, "loonfs.create_directory");
    assert_eq!(
        create_directory.len(),
        1,
        "create_directory closed the wrong number of create_directory spans:\n{create_log}"
    );
    assert!(
        create_directory[0]["span"]["operation"] == "create_directory",
        "create_directory span lacks its operation field:\n{}",
        create_directory[0]
    );
    assert_eq!(
        closed_spans(&put_log, "loonfs.put_file").len(),
        1,
        "put_file closed the wrong number of put_file spans:\n{put_log}"
    );
    assert_eq!(
        closed_spans(&put_log, "loonfs.prepare_content").len(),
        0,
        "put_file closed a prepare_content span:\n{put_log}"
    );
    for commit_span in [
        "loonfs.commit",
        "loonfs.commit_prepared",
        "loonfs.commit_candidate",
    ] {
        assert_eq!(
            closed_spans(&put_log, commit_span).len(),
            0,
            "put_file closed a `{commit_span}` span:\n{put_log}"
        );
    }
}
