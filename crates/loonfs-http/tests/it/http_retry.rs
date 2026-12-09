//! HTTP idempotency, replay, and writer fencing behavior.

use crate::common::http_split_support::*;
use crate::common::start_server;
use loonfs::test_support::advance_retention_floor_past_the_grace_window;
use loonfs_client::{
    ClientError, CopyOptions, DeleteOptions, MoveOptions, NamespacePath, PutFileOptions,
};
use loonfs_test_support::ids::namespace_id;
use loonfs_types::{
    AbsolutePath, ActorId, CommitId, CreateCommitRequest, DestinationBehavior, FilesystemOperation,
    RevisionNo,
};
use tempfile::tempdir;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_operation_rejects_same_commit_id_with_different_payload() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-current-conflict",
        "http-current-conflict",
    ))
    .await;

    let namespace = namespace_id("demo");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");

    let commit_id = CommitId::parse("req-phase-2a-conflict").expect("valid commit id");
    let first = harness
        .client
        .put_file_with_options(
            &NamespacePath::parse("demo", "/first.txt").expect("first target"),
            b"first payload\n",
            &PutFileOptions {
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(commit_id.clone()),
                    message: Some("first commit".to_owned()),
                },
                ..Default::default()
            },
        )
        .await
        .expect("first put");

    match harness
        .client
        .put_file_with_options(
            &NamespacePath::parse("demo", "/second.txt").expect("second target"),
            b"second payload\n",
            &PutFileOptions {
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(commit_id.clone()),
                    message: Some("second commit".to_owned()),
                },
                ..Default::default()
            },
        )
        .await
    {
        Err(ClientError::Api { response, .. }) => {
            assert_eq!(response.code, "commit_id_reuse_conflict");
            // The error carries the caller's reconciliation identity as
            // structured fields, not prose (API spec, "Standard error
            // contract"). The server decided this against the durable
            // receipt, so it reports where the ID was committed too (the one
            // read a retry needs, instead of a search of the feed).
            let details = response.details.expect("structured details");
            assert_eq!(details.commit_id, Some(commit_id));
            assert_eq!(
                details.committed.map(|committed| committed.committed_seq),
                Some(first.committed_seq)
            );
            let request_id = response.request_id.expect("request id");
            assert!(request_id.starts_with("req_"), "got `{request_id}`");
        }
        other => panic!("expected commit_id_reuse_conflict, got {other:?}"),
    }

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_put_commit_id_is_idempotent_and_conflicts_on_different_bytes() {
    let temp_dir = tempdir().expect("tempdir");
    let mut config = test_config(
        temp_dir.path().join("store"),
        "loonfs-server-put",
        "http-put",
    );
    config.runtime.inline_content.inline_content_threshold_bytes = 0;
    let harness = start_server(config).await;

    harness
        .client
        .create_namespace(Some(&namespace_id("demo")))
        .await
        .expect("create namespace");
    let target = NamespacePath::parse("demo", "/docs/retry.txt").expect("target");
    let commit_id = CommitId::parse("req-v1-put").expect("valid commit id");

    // A put's identity is which content object it attaches, so a retry
    // resends the reference the first attempt used. Stage once, then commit
    // that same reference twice.
    let staged =
        stage_uploaded_content(&harness.client, &namespace_id("demo"), b"stable bytes\n").await;
    let token = staged
        .content_token
        .clone()
        .expect("completion returns a content token");
    let commit_request = |content_ref, token| CreateCommitRequest {
        preconditions: Vec::new(),
        commit_id: commit_id.clone(),
        message: None,
        content_tokens: vec![token],
        operations: vec![FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/docs/retry.txt").expect("path"),
            content: loonfs_types::FileContent::Ref(content_ref),
            behavior: DestinationBehavior::NoReplace,
            expected_inode_id: None,
            expected_revision_no: None,
        }],
    };

    let first = harness
        .client
        .commit(
            &namespace_id("demo"),
            &commit_request(staged.content_ref.clone(), token.clone()),
        )
        .await
        .expect("first put");
    assert!(first.committed_seq.0 >= 1);

    let repeated = harness
        .client
        .commit(
            &namespace_id("demo"),
            &commit_request(staged.content_ref.clone(), token),
        )
        .await
        .expect("repeat put");
    assert_eq!(repeated, first);

    // Fresh content is a different request even when its bytes match.
    let reuploaded = harness
        .client
        .put_file_with_options(
            &target,
            b"stable bytes\n",
            &PutFileOptions {
                behavior: DestinationBehavior::NoReplace,
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(commit_id.clone()),
                    message: None,
                },
                expected_inode_id: None,
                expected_revision_no: None,
            },
        )
        .await
        .expect_err("fresh uploads must preserve the conflict");
    assert_eq!(
        reuploaded.code(),
        Some(loonfs_types::ErrorCode::CommitIdReuseConflict)
    );

    let entry = harness.client.stat(&target).await.expect("stat path");
    assert_eq!(entry.head_seq, first.committed_seq);
    let bytes = harness.client.read_file(&target).await.expect("read file");
    assert_eq!(bytes, b"stable bytes\n");

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_put_conflict_stands_when_only_the_path_changed() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-path",
        "http-path",
    ))
    .await;

    let namespace = namespace_id("demo");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    let commit_id = CommitId::parse("req-path-put").expect("valid commit id");
    let options = PutFileOptions {
        behavior: DestinationBehavior::Replace,
        commit: loonfs_types::options::CommitOptions {
            preconditions: Vec::new(),
            commit_id: Some(commit_id.clone()),
            message: Some("import batch".to_owned()),
        },
        expected_inode_id: None,
        expected_revision_no: None,
    };

    let first_target = NamespacePath::parse("demo", "/a.txt").expect("first target");
    let first = harness
        .client
        .put_file_with_options(&first_target, b"stable bytes\n", &options)
        .await
        .expect("first put");

    let second_target = NamespacePath::parse("demo", "/b.txt").expect("second target");
    match harness
        .client
        .put_file_with_options(&second_target, b"stable bytes\n", &options)
        .await
    {
        Err(ClientError::Api { response, .. }) => {
            assert_eq!(response.code, "commit_id_reuse_conflict");
            // The receipt named both halves of what was committed, so the client
            // had everything it needed and still refused.
            let details = response.details.expect("structured details");
            let committed = details.committed.expect("the receipt");
            assert_eq!(committed.committed_seq, first.committed_seq);
            let fingerprint = committed.committed_fingerprint;
            assert!(
                fingerprint.as_str().starts_with("v1:sha256:"),
                "got `{fingerprint:?}`"
            );
        }
        other => panic!("expected commit_id_reuse_conflict, got {other:?}"),
    }

    match harness.client.stat(&second_target).await {
        Err(ClientError::Api { response, .. }) => assert_eq!(response.code, "path_not_found"),
        other => panic!("the refused rerun wrote nothing, got {other:?}"),
    }
    let entry = harness.client.stat(&first_target).await.expect("stat path");
    assert_eq!(
        entry.head_seq, first.committed_seq,
        "the refused rerun published no revision"
    );

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_put_conflict_stands_when_retention_trimmed_the_committed_seq() {
    let temp_dir = tempdir().expect("tempdir");
    let mut config = test_config(
        temp_dir.path().join("store"),
        "loonfs-server-trimmed",
        "http-trimmed",
    );
    config.runtime.inline_content.inline_content_threshold_bytes = 0;
    let harness = start_server(config).await;

    let namespace = namespace_id("demo");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    let target = NamespacePath::parse("demo", "/docs/trimmed.txt").expect("target");
    let commit_id = CommitId::parse("req-trimmed-put").expect("valid commit id");
    let options = || PutFileOptions {
        behavior: DestinationBehavior::Replace,
        commit: loonfs_types::options::CommitOptions {
            preconditions: Vec::new(),
            commit_id: Some(commit_id.clone()),
            message: None,
        },
        expected_inode_id: None,
        expected_revision_no: None,
    };

    let first = harness
        .client
        .put_file_with_options(&target, b"stable bytes\n", &options())
        .await
        .expect("first put");

    // Take a snapshot of the head, then give up incremental replay below it.
    harness
        .client
        .create_snapshot_with_options(
            &namespace,
            &loonfs_client::CreateSnapshotOptions {
                name: Some("trimmed".to_owned()),
                ..loonfs_client::CreateSnapshotOptions::default()
            },
        )
        .await
        .expect("create snapshot");
    let advanced = advance_retention_floor_past_the_grace_window(harness.store.clone(), &namespace)
        .await
        .expect("advance the retention floor");
    // The advance ran as another writer, which fenced the server's session,
    // so the test releases that session, as a deployment does.
    harness
        .client
        .close_writer_session(&namespace)
        .await
        .expect("close the server's session");
    assert!(
        advanced.retention_floor_seq >= first.committed_seq,
        "the floor must cover the commit for this to test anything: floor {:?}, commit {:?}",
        advanced.retention_floor_seq,
        first.committed_seq
    );

    match harness
        .client
        .put_file_with_options(&target, b"stable bytes\n", &options())
        .await
    {
        Err(ClientError::Api { response, .. }) => {
            assert_eq!(response.code, "commit_id_reuse_conflict");
            // The server still knows where the id was committed; the feed just
            // cannot answer for that sequence any more.
            let details = response.details.expect("structured details");
            assert_eq!(
                details.committed.map(|committed| committed.committed_seq),
                Some(first.committed_seq)
            );
        }
        other => panic!("expected commit_id_reuse_conflict, got {other:?}"),
    }

    let bytes = harness.client.read_file(&target).await.expect("read file");
    assert_eq!(
        bytes, b"stable bytes\n",
        "the refused rerun changed nothing"
    );

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_delete_move_and_copy_commit_ids_are_idempotent() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-ops",
        "http-ops",
    ))
    .await;

    harness
        .client
        .create_namespace(Some(&namespace_id("demo")))
        .await
        .expect("create namespace");
    let source = NamespacePath::parse("demo", "/docs/source.txt").expect("source");
    harness
        .client
        .put_file_with_options(&source, b"source bytes\n", &replace_file_options())
        .await
        .expect("seed source");

    let copied = NamespacePath::parse("demo", "/docs/copied.txt").expect("copied");
    let copy_first = harness
        .client
        .copy_path_with_options(
            &source,
            &copied,
            &CopyOptions {
                behavior: DestinationBehavior::NoReplace,
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(CommitId::parse("req-v1-copy").expect("valid commit id")),
                    message: None,
                },
                expected_destination_inode_id: None,
                expected_destination_revision_no: None,
            },
        )
        .await
        .expect("copy first");
    let copy_repeated = harness
        .client
        .copy_path_with_options(
            &source,
            &copied,
            &CopyOptions {
                behavior: DestinationBehavior::NoReplace,
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(CommitId::parse("req-v1-copy").expect("valid commit id")),
                    message: None,
                },
                expected_destination_inode_id: None,
                expected_destination_revision_no: None,
            },
        )
        .await
        .expect("copy repeat");
    assert_eq!(copy_repeated, copy_first);
    let source_entry = harness.client.stat(&source).await.expect("source stat");
    let copied_entry = harness.client.stat(&copied).await.expect("copied stat");
    assert_ne!(source_entry.inode_id, copied_entry.inode_id);
    // A copy of a small file is a put of its bytes under a new content ID.
    assert_eq!(
        source_entry
            .content_ref()
            .map(|content_ref| (content_ref.size_bytes, &content_ref.checksum)),
        copied_entry
            .content_ref()
            .map(|content_ref| (content_ref.size_bytes, &content_ref.checksum))
    );

    let moved = NamespacePath::parse("demo", "/docs/moved.txt").expect("moved");
    let move_first = harness
        .client
        .move_path_with_options(
            &copied,
            &moved,
            &MoveOptions {
                behavior: DestinationBehavior::NoReplace,
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(CommitId::parse("req-v1-move").expect("valid commit id")),
                    message: None,
                },
                expected_destination_inode_id: None,
                expected_destination_revision_no: None,
            },
        )
        .await
        .expect("move first");
    let move_repeated = harness
        .client
        .move_path_with_options(
            &copied,
            &moved,
            &MoveOptions {
                behavior: DestinationBehavior::NoReplace,
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(CommitId::parse("req-v1-move").expect("valid commit id")),
                    message: None,
                },
                expected_destination_inode_id: None,
                expected_destination_revision_no: None,
            },
        )
        .await
        .expect("move repeat");
    assert_eq!(move_repeated, move_first);
    match harness.client.stat(&copied).await {
        Err(ClientError::Api { response, .. }) => assert_eq!(response.code, "path_not_found"),
        other => panic!("expected path_not_found for moved-from path, got {other:?}"),
    }
    let moved_entry = harness.client.stat(&moved).await.expect("moved stat");
    assert_eq!(moved_entry.inode_id, copied_entry.inode_id);

    let delete_first = harness
        .client
        .delete_path_with_options(
            &moved,
            &DeleteOptions {
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(CommitId::parse("req-v1-delete").expect("valid commit id")),
                    message: None,
                },
                ..Default::default()
            },
        )
        .await
        .expect("delete first");
    let delete_repeated = harness
        .client
        .delete_path_with_options(
            &moved,
            &DeleteOptions {
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(CommitId::parse("req-v1-delete").expect("valid commit id")),
                    message: None,
                },
                ..Default::default()
            },
        )
        .await
        .expect("delete repeat");
    assert_eq!(delete_repeated, delete_first);
    match harness.client.stat(&moved).await {
        Err(ClientError::Api { response, .. }) => assert_eq!(response.code, "path_not_found"),
        other => panic!("expected path_not_found for deleted path, got {other:?}"),
    }

    harness.server.abort();
}

// Both listeners and their clients run while writer ownership changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_servers_share_one_store_and_the_displaced_server_stays_fenced() {
    let temp_dir = tempdir().expect("tempdir");
    let store_root = temp_dir.path().join("store");
    let server_a = start_server(test_config(
        store_root.clone(),
        "loonfs-server-a",
        "two-server-smoke",
    ))
    .await;
    let server_b = start_server(test_config(
        store_root.clone(),
        "loonfs-server-b",
        "two-server-smoke",
    ))
    .await;
    let store = loonfs_objectstore::local_fs_store::LocalFsStore::with_key_prefix(
        &store_root,
        Some("two-server-smoke"),
    )
    .expect("store");
    let writer_state = || async {
        loonfs_core::test_support::namespace_store(&store, &namespace_id("demo"))
            .load_current_manifest()
            .await
            .expect("read the current manifest")
            .payload()
            .clone()
    };
    let client_a = server_a.client.clone();
    let client_b = server_b.client.clone();

    client_a
        .create_namespace(Some(&namespace_id("demo")))
        .await
        .expect("create namespace");
    let host_a_target = NamespacePath::parse("demo", "/docs/host-a.txt").expect("host a target");
    client_a
        .put_file_with_options(&host_a_target, b"host a\n", &replace_file_options())
        .await
        .expect("host a write");

    // Server B's first semantic write acquires the epoch immediately:
    // there is no lease to wait out, only last-writer-wins fencing.
    let host_b_target = NamespacePath::parse("demo", "/docs/host-b.txt").expect("host b target");
    let moved = client_b
        .move_path_with_options(
            &host_a_target,
            &host_b_target,
            &MoveOptions {
                behavior: DestinationBehavior::NoReplace,
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: None,
                    message: None,
                },
                expected_destination_inode_id: None,
                expected_destination_revision_no: None,
            },
        )
        .await
        .expect("host b takes over on first write");
    assert!(
        moved.committed_seq.0 >= 2,
        "expected later commit seq, got {}",
        moved.committed_seq.0
    );

    // Server A's session finds server B's claim. Server A returns
    // `writer_fenced`, which identifies server B, for that write and for the
    // next one, and it claims nothing.
    let host_c_target = NamespacePath::parse("demo", "/docs/host-c.txt").expect("host c target");
    let claimed = writer_state().await;
    let server_b_writer = claimed.writer.clone().expect("the claim's writer block");
    assert!(
        server_b_writer
            .writer_id
            .as_str()
            .starts_with("loonfs-server-b-srv_"),
        "{}",
        server_b_writer.writer_id
    );
    for _ in 0..2 {
        match client_a
            .put_file_with_options(&host_c_target, b"another write\n", &replace_file_options())
            .await
        {
            Err(ClientError::Api { response, .. }) => {
                assert_eq!(response.code, "writer_fenced");
                let active_writer = response
                    .details
                    .expect("fence details")
                    .active_writer
                    .expect("the newer writer");
                assert_eq!(active_writer.active_writer_id, server_b_writer.writer_id);
            }
            other => panic!("expected writer_fenced from the displaced server, got {other:?}"),
        }
    }
    assert_eq!(writer_state().await.writer_epoch, claimed.writer_epoch);

    // Server B still writes the namespace, without a new claim.
    client_b
        .put_file_with_options(&host_c_target, b"another write\n", &replace_file_options())
        .await
        .expect("the writer's server commits");
    assert_eq!(writer_state().await.writer_epoch, claimed.writer_epoch);

    // A release drops server A's fenced session, and server A's next write
    // claims the namespace in a new session.
    client_a
        .close_writer_session(&namespace_id("demo"))
        .await
        .expect("close server a's fenced session");
    client_a
        .put_file_with_options(
            &host_c_target,
            b"after a release\n",
            &replace_file_options(),
        )
        .await
        .expect("server a claims after its release");
    let reclaimed = writer_state().await;
    assert_eq!(reclaimed.writer_epoch.0, claimed.writer_epoch.0 + 1);
    assert!(reclaimed
        .writer
        .expect("the claim's writer block")
        .writer_id
        .as_str()
        .starts_with("loonfs-server-a-srv_"));

    // Server A reads the file that server B moved.
    let host_b_entry = client_a
        .stat(&host_b_target)
        .await
        .expect("stat host b file");
    assert!(host_b_entry.head_seq.0 > moved.committed_seq.0);
    let host_b_bytes = client_a
        .read_file(&host_b_target)
        .await
        .expect("read host b file");
    assert_eq!(host_b_bytes, b"host a\n");

    server_a.server.abort();
    server_b.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_puts_replay_and_changed_options_conflict() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "prepared-put",
        "prepared-put",
    ))
    .await;
    let namespace = namespace_id("demo");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("namespace");
    for streamed in [false, true] {
        let target =
            NamespacePath::parse("demo", &format!("/prepared-{streamed}.txt")).expect("path");
        let bytes = b"prepared exactly once";
        let prepared = if streamed {
            harness
                .client
                .prepare_content_stream(
                    &namespace,
                    loonfs_client::PayloadSource::reader(&bytes[..]),
                )
                .await
        } else {
            harness.client.prepare_content(&namespace, bytes).await
        }
        .expect("prepare content");
        let mut options = PutFileOptions::default();
        options.commit.commit_id = Some(CommitId::generate());
        let first = harness
            .client
            .put_file_prepared_with_options(&target, prepared.clone(), &options)
            .await
            .expect("first publication");
        let repeated = harness
            .client
            .put_file_prepared_with_options(&target, prepared.clone(), &options)
            .await
            .expect("exact replay despite create-only behavior");
        assert_eq!(repeated, first);
        let actor = loonfs_test_support::test_actor();
        let mut changed = Vec::new();
        let mut candidate = options.clone();
        candidate.commit.message = Some("different".to_owned());
        changed.push((actor.clone(), candidate));
        changed.push((
            ActorId::parse("another-actor").expect("actor"),
            options.clone(),
        ));
        let mut candidate = options.clone();
        candidate.behavior = DestinationBehavior::Replace;
        changed.push((actor.clone(), candidate));
        let mut candidate = options.clone();
        candidate.expected_inode_id = Some(loonfs_types::InodeId(123));
        changed.push((actor.clone(), candidate));
        let mut candidate = options.clone();
        candidate.expected_revision_no = Some(RevisionNo(123));
        changed.push((actor.clone(), candidate));
        for (candidate_actor, candidate) in changed {
            let error = harness
                .client
                .with_actor(candidate_actor)
                .put_file_prepared_with_options(&target, prepared.clone(), &candidate)
                .await
                .expect_err("changed options must not replay");
            assert_eq!(
                error.code(),
                Some(loonfs_types::ErrorCode::CommitIdReuseConflict)
            );
        }
        assert_eq!(
            harness
                .client
                .read_file(&target)
                .await
                .expect("read published bytes"),
            bytes
        );
    }
    harness.server.abort();
}
