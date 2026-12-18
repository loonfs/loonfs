//! A replay by a subject that lacks a right in the rebase's new fork, next to
//! a merge by the same subject, and a replay by that subject that skips the
//! change it lacks the right for.

use crate::{
    AccessState, AttributeChanges, Context, ErrorCode, LoonFs, Namespace, NamespaceId, Writable,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::{attribute_key, attribute_text, namespace_id, writer_id};
use loonfs_types::{
    AccessGrants, AccessRight, AccessRights, MergeConflictKind, PrincipalId, PrincipalSet, Subject,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn grants(entries: &[(&str, &[AccessRight])]) -> AccessGrants {
    AccessGrants::new(
        entries
            .iter()
            .map(|(id, rights)| {
                (
                    PrincipalId::parse(id).expect("principal id"),
                    AccessRights::from_iter(rights.iter().copied()),
                )
            })
            .collect::<BTreeMap<_, _>>(),
    )
    .expect("grants")
}

fn subject(principal: &str) -> Subject {
    Subject {
        principals: PrincipalSet::new(BTreeSet::from([
            PrincipalId::parse(principal).expect("principal id")
        ]))
        .expect("principals"),
    }
}

/// `main`, whose root row lets `prn_team` read, write, create and remove,
/// its fork `main-fork`, and the IDs of both and of the rebase's new fork
/// `main-rebase`, which a test creates once the fork changed. After the
/// fork point, `main` closes `/docs` to `prn_team`.
struct ClosedDocs {
    _directory: tempfile::TempDir,
    runtime: LoonFs<Writable>,
    main_id: NamespaceId,
    fork_id: NamespaceId,
    rebase_id: NamespaceId,
}

impl ClosedDocs {
    async fn new() -> Self {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
        let runtime = LoonFs::builder_with_store(store, Context::Service)
            .writer_id(writer_id("rebase-writer"))
            .build()
            .await
            .expect("runtime")
            .with_actor(loonfs_test_support::test_actor());
        let [main_id, fork_id, rebase_id] = ["main", "main-fork", "main-rebase"].map(namespace_id);
        runtime.create_namespace(&main_id).await.expect("main");
        crate::test_support::set_root_access(
            &runtime,
            &main_id,
            grants(&[
                ("prn_root", &[AccessRight::Admin]),
                (
                    "prn_team",
                    &[
                        AccessRight::Read,
                        AccessRight::Write,
                        AccessRight::Create,
                        AccessRight::Remove,
                    ],
                ),
            ]),
        )
        .await;
        let main = runtime.open_namespace(&main_id).await.expect("open main");
        main.create_directory("/docs").await.expect("seed");
        runtime
            .fork_namespace(&main_id, &fork_id)
            .await
            .expect("fork");
        main.update_access(
            "/docs",
            AccessState {
                boundary: true,
                grants: grants(&[("prn_other", &[AccessRight::Read])]),
            },
        )
        .await
        .expect("close /docs in main");
        Self {
            _directory: directory,
            runtime,
            main_id,
            fork_id,
            rebase_id,
        }
    }

    async fn fork(&self) -> Namespace<Writable> {
        self.runtime
            .open_namespace(&self.fork_id)
            .await
            .expect("open the fork")
    }

    async fn rebase(&self) {
        self.runtime
            .fork_namespace_for_rebase(&self.main_id, &self.fork_id, &self.rebase_id)
            .await
            .expect("the rebase's new fork");
    }

    /// Returns a handle of `namespace_id` that acts as `prn_team`.
    async fn team(&self, namespace_id: &NamespaceId) -> Namespace<Writable> {
        self.runtime
            .with_context(subject("prn_team").into())
            .open_namespace(namespace_id)
            .await
            .expect("open the namespace as prn_team")
    }

    /// Returns how many snapshots of the fork haven't expired. Each plan of
    /// a merge or a replay takes one snapshot of the fork that it reads.
    async fn fork_snapshots(&self) -> usize {
        self.fork()
            .await
            .list_snapshots()
            .page()
            .await
            .expect("the snapshots")
            .snapshots
            .len()
    }
}

/// Checks that a replay returns the error for a subject's missing right in
/// the rebase's new fork from its first plan, as a merge does, and doesn't
/// plan again as if the new fork had changed. The fork sets an attribute on
/// `/docs`, and the rebase's new fork inherits the `/docs` that `main`
/// closed, so a replay as `prn_team` returns `inode_not_found` after one
/// plan, and so does a merge of the fork into `main` as `prn_team`.
#[tokio::test]
async fn a_replay_returns_the_subjects_missing_right_from_its_first_plan() {
    let family = ClosedDocs::new().await;
    family
        .fork()
        .await
        .update_attributes(
            "/docs",
            AttributeChanges {
                set: BTreeMap::from([(attribute_key("owner"), attribute_text("source"))]),
                ..AttributeChanges::default()
            },
        )
        .await
        .expect("set an attribute on /docs in the fork");
    family.rebase().await;

    let before = family.fork_snapshots().await;
    let error = family
        .team(&family.rebase_id)
        .await
        .replay_fork(&family.fork_id)
        .await
        .expect_err("the subject has no rights on /docs in the new fork");
    let replay_plans = family.fork_snapshots().await - before;
    assert_eq!(
        (error.code(), replay_plans),
        (ErrorCode::InodeNotFound, 1),
        "{error:?}"
    );

    let before = family.fork_snapshots().await;
    let error = family
        .team(&family.main_id)
        .await
        .merge_fork(&family.fork_id)
        .await
        .expect_err("the subject has no rights on /docs in main");
    let merge_plans = family.fork_snapshots().await - before;
    assert_eq!(
        (error.code(), merge_plans),
        (ErrorCode::InodeNotFound, 1),
        "{error:?}"
    );
}

/// Checks that the rights check of a replay's plan reads only the changes
/// that the replay commit applies. The fork replaces the access row of
/// `/docs`, which conflicts with the row that `main` wrote, and creates
/// `/notes.txt`. A replay as `prn_team` skips the access change, which
/// `prn_team` couldn't make in the new fork, reports it, and commits the
/// file.
#[tokio::test]
async fn a_replays_rights_check_leaves_out_its_skipped_changes() {
    let family = ClosedDocs::new().await;
    let fork = family.fork().await;
    fork.update_access(
        "/docs",
        AccessState {
            boundary: true,
            grants: grants(&[("prn_team", &[AccessRight::Read, AccessRight::Write])]),
        },
    )
    .await
    .expect("replace the access row of /docs in the fork");
    fork.put_file("/notes.txt", b"notes")
        .await
        .expect("write in the fork");
    family.rebase().await;

    let rebase = family.team(&family.rebase_id).await;
    let replayed = rebase
        .replay_fork(&family.fork_id)
        .await
        .expect("the replay skips the access change");
    let kinds: Vec<_> = replayed
        .conflicts
        .iter()
        .map(|conflict| conflict.kind())
        .collect();
    assert_eq!(kinds, [MergeConflictKind::Access]);
    let file = rebase.read_file("/notes.txt").await.expect("the file");
    assert_eq!(file.bytes, b"notes");
}

/// Checks that a replay checks the subject's rights on the changes that it
/// applies when it also skips a conflicting change. The fork replaces the
/// access row of `/docs`, which conflicts with the row that `main` wrote,
/// and sets an attribute on `/docs`, which doesn't conflict. The replay
/// skips the access change and would apply the attribute change, which
/// `prn_team` can't make in the new fork, so it returns `inode_not_found`
/// after one plan.
#[tokio::test]
async fn a_replay_that_skips_a_conflict_checks_the_rights_for_the_rest() {
    let family = ClosedDocs::new().await;
    let fork = family.fork().await;
    fork.update_access(
        "/docs",
        AccessState {
            boundary: true,
            grants: grants(&[("prn_team", &[AccessRight::Read, AccessRight::Write])]),
        },
    )
    .await
    .expect("replace the access row of /docs in the fork");
    fork.update_attributes(
        "/docs",
        AttributeChanges {
            set: BTreeMap::from([(attribute_key("owner"), attribute_text("source"))]),
            ..AttributeChanges::default()
        },
    )
    .await
    .expect("set an attribute on /docs in the fork");
    family.rebase().await;

    let before = family.fork_snapshots().await;
    let error = family
        .team(&family.rebase_id)
        .await
        .replay_fork(&family.fork_id)
        .await
        .expect_err("the subject has no rights on /docs in the new fork");
    let plans = family.fork_snapshots().await - before;
    assert_eq!(
        (error.code(), plans),
        (ErrorCode::InodeNotFound, 1),
        "{error:?}"
    );
}
