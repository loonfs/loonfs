//! The pool that every manifest records.

use super::*;

#[tokio::test]
async fn a_create_generates_a_pool_and_every_fork_records_its_source_pool() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let setup = test_context();
    let [root, other, fork, grandchild] = ["root", "other", "fork", "grandchild"]
        .map(|name| NamespaceId::parse(name).expect("namespace"));
    let mut created = Vec::new();
    for namespace_id in [&root, &other] {
        let fixture = crate::test_support::NamespaceFixture::new(&store, namespace_id, &setup);
        let metadata = fixture.create().await.expect("create the namespace");
        created.push(metadata.pool_id);
    }
    assert_ne!(created[0], created[1], "each create generates its own pool");
    let pool_id = created[0].clone();
    for (source, target) in [(&root, &fork), (&fork, &grandchild)] {
        let fixture = crate::test_support::NamespaceFixture::new(&store, source, &setup);
        let forked = fixture
            .engine()
            .fork_namespace(
                &crate::test_support::administrator(&fixture.engine()),
                fixture
                    .fork_head(
                        fixture
                            .engine()
                            .find_fork_target(target)
                            .await
                            .expect("find the fork target"),
                    )
                    .await
                    .expect("snapshot the head"),
                &loonfs_test_support::test_actor(),
            )
            .await
            .expect("fork");
        assert_eq!(forked.pool_id, pool_id, "the fork `{target}`");
    }
    // A successor of the first manifest keeps the value.
    let grandchild_fixture =
        crate::test_support::NamespaceFixture::new(&store, &grandchild, &setup);
    write_test_file(&grandchild_fixture, "/file", "write").await;
    grandchild_fixture.folded_manifest().await.expect("fold");
    for namespace_id in [&root, &fork, &grandchild] {
        let namespace = crate::test_support::namespace_store(&store, namespace_id);
        let current = namespace
            .load_current_manifest()
            .await
            .expect("current manifest");
        assert_eq!(current.payload().pool_id, pool_id, "`{namespace_id}`");
        assert_eq!(
            namespace.load_metadata().await.expect("status").pool_id,
            pool_id
        );
    }
}
