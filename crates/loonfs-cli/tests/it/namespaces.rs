//! Integration tests for `namespace list`.

use super::common::*;

/// Returns the namespaces that `namespace list` returns as JSON, with
/// `extra` after the command.
fn listed_namespaces(harness: &Harness, extra: &[&str]) -> Vec<serde_json::Value> {
    let listed = harness.run(&[&["--json", "namespace", "list"], extra].concat());
    assert_success(&listed);
    let data = json_data(&listed);
    assert_eq!(data["kind"], "namespaces_listed");
    data["namespaces"]
        .as_array()
        .expect("namespace array")
        .clone()
}

fn listed_namespace_ids(harness: &Harness) -> Vec<String> {
    listed_namespaces(harness, &[])
        .iter()
        .map(|namespace| {
            namespace["namespace_id"]
                .as_str()
                .expect("namespace ID")
                .to_owned()
        })
        .collect()
}

#[test]
fn namespace_list_returns_live_namespaces_in_key_order() {
    let harness = Harness::with_demo_namespace();
    assert_success(&harness.run(&["--json", "namespace", "create", "alpha"]));
    assert_eq!(listed_namespace_ids(&harness), ["alpha", "demo"]);

    assert_success(&harness.run(&["--json", "namespace", "delete", "demo", "--yes"]));
    assert_eq!(listed_namespace_ids(&harness), ["alpha"]);

    let human = harness.run(&["namespace", "list"]);
    assert_success(&human);
    assert!(
        stdout_string(&human)
            .lines()
            .any(|line| line.starts_with("alpha\t") && line.ends_with("\t-")),
        "{}",
        stdout_string(&human)
    );
}

#[test]
fn namespace_list_with_include_deleted_returns_a_deleted_namespace_with_its_deletion_time() {
    let harness = Harness::with_demo_namespace();
    assert_success(&harness.run(&["--json", "namespace", "create", "alpha"]));
    assert_success(&harness.run(&["--json", "namespace", "delete", "demo", "--yes"]));

    let listed = listed_namespaces(&harness, &["--include-deleted"]);
    let deleted_at_ms: Vec<_> = listed
        .iter()
        .map(|namespace| {
            (
                namespace["namespace_id"].as_str().expect("namespace ID"),
                namespace
                    .get("deleted_at_ms")
                    .map(serde_json::Value::is_u64),
            )
        })
        .collect();
    assert_eq!(deleted_at_ms, [("alpha", None), ("demo", Some(true))]);

    let human = harness.run(&["namespace", "list", "--include-deleted"]);
    assert_success(&human);
    let stdout = stdout_string(&human);
    let demo = stdout
        .lines()
        .find(|line| line.starts_with("demo\t"))
        .unwrap_or_else(|| panic!("a line for demo: {stdout}"));
    let deleted_at_ms = demo.rsplit('\t').next().expect("last column");
    assert!(deleted_at_ms.parse::<u64>().is_ok(), "{stdout}");
}
