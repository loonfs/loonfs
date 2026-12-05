//! Integration tests for `capabilities` and `doctor`.

use super::common::*;
#[cfg(unix)]
use loonfs_objectstore::{keys::PROBE_RUN_PREFIX, ObjectStoreErrorKind};
use loonfs_types::{CapabilityDocument, PROTOCOL_VERSION};
use std::collections::BTreeMap;

const CHECK_NAMES: [&str; 9] = [
    "config",
    "config_decode",
    "profile",
    "provider_config",
    "connectivity",
    "auth",
    "health",
    "capabilities",
    "namespace",
];

#[test]
fn embedded_capabilities_are_the_canonical_document() {
    let harness = Harness::new();
    harness.add_embedded_profile("default");

    let output = harness.run(&["--json", "capabilities"]);
    assert_success(&output);
    let data = json_data(&output);
    assert_eq!(data["kind"], "capabilities");
    assert_eq!(data["protocol_version"], PROTOCOL_VERSION);
    assert!(data["api_groups"]
        .as_array()
        .is_some_and(|rows| !rows.is_empty()));
    assert!(data["features"].is_object());
    assert!(data["limits"].is_object());

    let human = harness.run(&["capabilities"]);
    assert_success(&human);
    let rendered = stdout_string(&human);
    for heading in [
        "protocol version",
        "API groups",
        "enabled features",
        "disabled features",
        "limits",
    ] {
        assert!(rendered.lines().any(|line| line == heading), "{rendered}");
    }
}

#[test]
fn doctor_is_read_only_when_a_local_store_root_is_missing() {
    let harness = Harness::new();
    harness.add_embedded_profile("default");
    let root = harness.store_root("default");
    assert!(!root.exists());

    let output = harness.run(&["--json", "doctor"]);
    assert_success(&output);
    assert!(!root.exists(), "doctor must not create the store root");

    let checks = json_data(&output)["checks"]
        .as_array()
        .expect("doctor checks")
        .clone();
    assert_eq!(check_names(&checks), CHECK_NAMES);
    assert_eq!(check_status(&checks, "health"), "skipped");
    assert_eq!(check_status(&checks, "capabilities"), "skipped");
    assert_eq!(check_status(&checks, "namespace"), "skipped");
}

#[test]
fn doctor_reads_an_existing_embedded_store_without_writing_it() {
    let harness = Harness::new();
    harness.add_embedded_profile("default");
    let root = harness.store_root("default");
    fs::create_dir_all(&root).expect("create empty store root");

    let output = harness.run(&["--json", "doctor"]);
    assert_success(&output);
    let checks = json_data(&output)["checks"]
        .as_array()
        .expect("doctor checks")
        .clone();
    assert_eq!(check_status(&checks, "health"), "ok");
    assert_eq!(
        checks
            .iter()
            .find(|check| check["name"] == "health")
            .expect("health check")["message"],
        "listed the store"
    );
    assert_eq!(check_status(&checks, "capabilities"), "ok");
    assert_eq!(check_status(&checks, "namespace"), "skipped");
    assert_eq!(
        fs::read_dir(&root).expect("read empty store root").count(),
        0,
        "doctor must not create store objects"
    );
}

#[test]
#[cfg(unix)]
#[allow(clippy::print_stderr, reason = "the test says why it skipped")]
fn doctor_fails_when_the_embedded_store_cannot_be_read() {
    use std::os::unix::fs::PermissionsExt;

    let harness = Harness::new();
    harness.add_embedded_profile("default");
    let root = harness.store_root("default");
    fs::create_dir_all(&root).expect("create empty store root");
    let permissions = fs::metadata(&root).expect("store metadata").permissions();
    assert!(!root.join(PROBE_RUN_PREFIX).exists());
    fs::set_permissions(&root, fs::Permissions::from_mode(0o000)).expect("make store unreadable");
    if fs::read_dir(&root).is_ok() {
        fs::set_permissions(&root, permissions).expect("restore store permissions");
        eprintln!("skipped: mode 000 doesn't block access when the test runs as root");
        return;
    }

    let output = harness.run(&["--json", "doctor", "--namespace", "demo"]);
    fs::set_permissions(&root, permissions).expect("restore store permissions");

    assert_failure(&output);
    let checks = json_data(&output)["checks"]
        .as_array()
        .expect("doctor checks")
        .clone();
    assert_eq!(check_status(&checks, "provider_config"), "ok");
    assert_eq!(check_status(&checks, "health"), "failed");
    assert_eq!(
        checks
            .iter()
            .find(|check| check["name"] == "health")
            .expect("health check")["message"],
        ObjectStoreErrorKind::PermissionDenied
            .public_message()
            .as_ref()
    );
    assert_eq!(check_status(&checks, "capabilities"), "skipped");
    assert_eq!(check_status(&checks, "namespace"), "skipped");
    assert_eq!(
        fs::read_dir(&root).expect("read empty store root").count(),
        0
    );
}

#[test]
fn doctor_renders_every_check_before_exiting_for_a_bad_config() {
    let harness = Harness::new();

    let output = harness.run(&["--json", "doctor"]);
    assert_failure(&output);
    assert!(
        output.stderr.is_empty(),
        "doctor should write results to stdout"
    );
    let checks = json_data(&output)["checks"]
        .as_array()
        .expect("doctor checks")
        .clone();
    assert_eq!(check_names(&checks), CHECK_NAMES);
    assert_eq!(check_status(&checks, "config"), "ok");
    assert_eq!(check_status(&checks, "config_decode"), "failed");
    assert_eq!(check_status(&checks, "profile"), "skipped");
}

#[test]
fn doctor_write_check_appends_the_existing_thirteen_check_probe() {
    let harness = Harness::new();
    harness.add_embedded_profile("default");

    let output = harness.run(&["--json", "doctor", "--write-check"]);
    assert_success(&output);
    let checks = json_data(&output)["checks"]
        .as_array()
        .expect("doctor checks")
        .clone();
    assert_eq!(checks.len(), 10);
    assert_eq!(checks[9]["name"], "store_probe");
    assert_eq!(
        checks[9]["store_probe"]["checks"]
            .as_array()
            .expect("store probe checks")
            .len(),
        13
    );
}

#[test]
fn remote_doctor_checks_transport_auth_health_and_capabilities() {
    let harness = Harness::new();
    let document = CapabilityDocument {
        protocol_version: PROTOCOL_VERSION.to_owned(),
        api_groups: vec!["filesystem/v0".to_owned()],
        features: BTreeMap::new(),
        limits: BTreeMap::new(),
    };
    // One health request, then capabilities and the namespace: a second
    // health request would take the namespace's response.
    let (server_url, server) = json_response_server(vec![
        serde_json::json!({}),
        serde_json::to_value(document).expect("capabilities JSON"),
        serde_json::json!({
            "namespace_id": "demo",
            "head_seq": 0,
            "created_at_ms": 1000,
            "created_by": "loonfs-cli",
            "pool_id": "pool_3s0drmj8em84yb4mnetqkz2j0x",
            "wal_tail_objects": 0,
            "retention_floor_seq": 0,
            "activity": {"content_bytes": 0, "file_revisions": 0, "mutations": 0},
            "inode_count": 0
        }),
    ]);
    harness.write_remote_listing_config(&server_url);

    let output = harness.run(&["--json", "doctor"]);
    server.join().expect("JSON server");
    assert_success(&output);
    let checks = json_data(&output)["checks"]
        .as_array()
        .expect("doctor checks")
        .clone();
    for name in ["connectivity", "auth", "health", "capabilities"] {
        assert_eq!(check_status(&checks, name), "ok", "{name}: {checks:?}");
    }
    assert_eq!(check_status(&checks, "namespace"), "ok");
}

fn check_names(checks: &[Value]) -> Vec<&str> {
    checks
        .iter()
        .map(|check| check["name"].as_str().expect("check name"))
        .collect()
}

fn check_status<'a>(checks: &'a [Value], name: &str) -> &'a str {
    checks
        .iter()
        .find(|check| check["name"] == name)
        .and_then(|check| check["status"].as_str())
        .expect("named check status")
}
