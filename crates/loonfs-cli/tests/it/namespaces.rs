//! Integration tests for `namespace list`.

use super::common::*;

/// Returns the ID and status of each namespace that `namespace list` returns.
fn listed_namespaces(harness: &Harness) -> Vec<(String, String)> {
    let listed = harness.run(&["--json", "namespace", "list"]);
    assert_success(&listed);
    let data = json_data(&listed);
    assert_eq!(data["kind"], "namespaces_listed");
    data["namespaces"]
        .as_array()
        .expect("namespace array")
        .iter()
        .map(|namespace| {
            let field = |name: &str| namespace[name].as_str().expect(name).to_owned();
            (field("namespace_id"), field("status"))
        })
        .collect()
}

#[test]
fn namespace_list_returns_namespaces_in_key_order_with_their_status() {
    let harness = Harness::with_demo_namespace();
    let listed = |id: &str, status: &str| (id.to_owned(), status.to_owned());
    assert_success(&harness.run(&["--json", "namespace", "create", "alpha"]));
    assert_eq!(
        listed_namespaces(&harness),
        [listed("alpha", "active"), listed("demo", "active")]
    );

    assert_success(&harness.run(&["--json", "namespace", "delete", "demo", "--yes"]));
    assert_eq!(
        listed_namespaces(&harness),
        [listed("alpha", "active"), listed("demo", "deleted")]
    );

    let human = harness.run(&["namespace", "list"]);
    assert_success(&human);
    let lines: Vec<_> = stdout_string(&human).lines().map(str::to_owned).collect();
    assert!(
        lines.iter().any(|line| line.starts_with("alpha\tactive\t")),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"demo\tdeleted\t-\t-\t-\t-\t-".to_owned()),
        "{lines:?}"
    );
}
