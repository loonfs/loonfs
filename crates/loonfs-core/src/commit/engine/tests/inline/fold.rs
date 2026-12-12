//! Inline materialization ordering, failure, and concurrent fold contracts.

use super::*;
use crate::test_support::WriterAt;
use loonfs_objectstore::layout::{parse_object_key, DurableObjectFamily};
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::stores::{FailStore, InjectedError, OperationSelector};
use loonfs_types::ErrorCode;
use std::assert_matches;

fn family(operation: &RecordedOperation) -> Option<DurableObjectFamily> {
    parse_object_key(operation.key()).map(|key| key.family())
}

fn assembles_content(operation: &RecordedOperation) -> bool {
    matches!(operation, RecordedOperation::Assemble { .. })
        && family(operation) == Some(DurableObjectFamily::ContentBlob)
}

fn content_assemblies(store: &RecordingStore<LocalFsStore>) -> Vec<String> {
    store
        .snapshot()
        .iter()
        .filter(|operation| assembles_content(operation))
        .map(|operation| operation.key().to_owned())
        .collect()
}

/// Checks that a session's fold moves a position that the session loaded
/// again while the fold ran, so the position keeps only the commit after the
/// fold, and a retried commit finds its receipt there without reading the WAL.
#[tokio::test]
async fn an_own_fold_moves_a_position_loaded_again_during_the_fold() {
    let (_directory, store, mut engine, context) = setup().await;
    let before = candidate("before", vec![inline(Bytes::from_static(b"before"))]);
    publish(&mut engine, &context, before)
        .await
        .expect("before");
    let input = engine.writer_position().expect("fold input");
    engine.invalidate_projection();
    let during = candidate("during", vec![inline(Bytes::from_static(b"during"))]);
    publish(&mut engine, &context, during.clone())
        .await
        .expect("during");
    let folded = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
        .fold_wal_tail_in_lane(
            &input,
            &engine.publication_lane(),
            &OperationClock::start(0, Arc::new(StdMonotonicTimer::default())),
        )
        .await
        .expect("fold");
    let moved = engine.writer_position().expect("the position moved");
    assert_eq!(
        moved.read_basis().basis.manifest(),
        &folded.current.manifest().manifest()
    );
    assert_eq!(
        moved.read_basis().head.folded_wal_no,
        input.read_basis().head.wal_no
    );
    assert_eq!(moved.wal_tail_objects(), 1);
    store.reset();
    publish(&mut engine, &context, during)
        .await
        .expect("retained receipt");
    let operations = store.take();
    assert!(
        !operations.iter().any(|operation| {
            matches!(operation, RecordedOperation::Put { .. })
                || operation
                    .key()
                    .starts_with(&wal_prefix(&engine.namespace.namespace_id))
        }),
        "{operations:?}"
    );
}

#[tokio::test]
async fn an_own_fold_discovers_later_commits_after_the_projection_is_dropped() {
    // A receipt replay does not write a WAL object, so it also tests that discovery
    // itself refreshes the tip and basis observations.
    for replay_receipt in [false, true] {
        let (_directory, store, mut engine, context) = setup().await;
        let directory = |name: &str| {
            CommitCandidate::new(CommitIntent::single(
                CommitId::generate(),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::CreateDirectory {
                    path: AbsolutePath::parse(name).expect("path"),
                    parents: false,
                },
            ))
        };
        publish(&mut engine, &context, directory("/before"))
            .await
            .expect("before fold");
        let timer = Arc::new(loonfs_test_support::clock::ManualClock::new(0));
        engine.namespace.timer = timer.clone();
        let input = engine.writer_position().expect("fold input");
        let during = directory("/during");
        engine
            .publish_batch_alone(
                [during.clone()],
                &OperationClock::start(context.now_ms, timer.clone()),
            )
            .await
            .results
            .pop()
            .expect("result")
            .expect("during fold");
        engine.invalidate_projection();
        let folded = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
            .fold_wal_tail_in_lane(
                &input,
                &engine.publication_lane(),
                &OperationClock::start(0, timer.clone()),
            )
            .await
            .expect("fold");
        assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
        timer.advance_ms(100);
        store.reset();

        let candidate = if replay_receipt {
            during
        } else {
            directory("/during/child")
        };
        engine
            .publish_batch_alone(
                [candidate],
                &OperationClock::start(context.now_ms, timer.clone()),
            )
            .await
            .results
            .pop()
            .expect("result")
            .expect("discover the commit made during the fold");
        let operations = store.take();
        let wal_gets = operations
            .iter()
            .filter(|operation| {
                matches!(operation, RecordedOperation::Get { .. })
                    && family(operation) == Some(DurableObjectFamily::WalObject)
            })
            .map(|operation| {
                loonfs_objectstore::layout::wal_no_of(operation.key()).expect("WAL number")
            })
            .collect::<Vec<_>>();
        assert!(wal_gets.contains(
            &input
                .read_basis()
                .head
                .wal_no
                .successor()
                .expect("next WAL")
        ));
        assert!(wal_gets
            .iter()
            .all(|number| *number > input.read_basis().head.wal_no));
        let gets = |wanted: DurableObjectFamily| {
            operations
                .iter()
                .filter(|operation| {
                    matches!(
                        operation,
                        RecordedOperation::Get { .. } | RecordedOperation::GetWithMetadata { .. }
                    ) && family(operation) == Some(wanted)
                })
                .count()
        };
        assert_eq!(
            gets(DurableObjectFamily::Boundary),
            3,
            "the search for the newest manifest reads the manifest boundary twice, and the \
             check of the loaded manifest once more; {operations:?}"
        );
        assert_eq!(
            gets(DurableObjectFamily::MetadataManifest),
            1,
            "the fold's manifest; {operations:?}"
        );
        assert_eq!(
            operations
                .iter()
                .filter(|operation| matches!(operation, RecordedOperation::Head { .. }))
                .count(),
            1,
            "the anchor's successor check; {operations:?}"
        );
        if replay_receipt {
            assert!(!operations
                .iter()
                .any(|operation| matches!(operation, RecordedOperation::Put { .. })));
        }
        assert_eq!(
            engine
                .position
                .current
                .get()
                .expect("basis")
                .basis()
                .checked()
                .age_ms(),
            0
        );
    }
}

#[tokio::test]
async fn a_takeover_after_an_own_fold_fences_the_writer_without_a_view() {
    let (_directory, store, mut engine, context) = setup().await;
    let before = candidate("before", vec![inline(Bytes::from_static(b"before"))]);
    publish(&mut engine, &context, before)
        .await
        .expect("before fold");
    let input = engine.writer_position().expect("fold input");
    engine.invalidate_projection();
    let folded = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
        .fold_wal_tail_in_lane(
            &input,
            &engine.publication_lane(),
            &OperationClock::start(0, Arc::new(StdMonotonicTimer::default())),
        )
        .await
        .expect("fold");
    assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
    crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
        .acquire_writer(
            &WriterAt {
                writer_id: WriterId::parse("successor").expect("writer"),
                now_ms: 1_000,
            }
            .writer_id,
        )
        .await
        .expect("claim and fence");
    let after = candidate("after", vec![inline(Bytes::from_static(b"after"))]);
    let error = publish(&mut engine, &context, after)
        .await
        .expect_err("fenced");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
}

fn assert_content_before_metadata(store: &RecordingStore<LocalFsStore>, count: usize) {
    let operations = store.snapshot();
    let first_metadata = operations
        .iter()
        .position(|operation| {
            matches!(operation, RecordedOperation::Put { .. })
                && matches!(
                    family(operation),
                    Some(
                        DurableObjectFamily::MetadataSegment
                            | DurableObjectFamily::MetadataManifest
                    )
                )
        })
        .expect("metadata write");
    assert_eq!(content_assemblies(store).len(), count);
    assert_eq!(
        operations[..first_metadata]
            .iter()
            .filter(|operation| assembles_content(operation))
            .count(),
        count
    );
}

/// Checks that a fold that fails at its manifest put, and a fold over its
/// budget, keep the objects that they wrote, and that a retry writes the
/// span object again under a new ID. The folds run with an inline threshold
/// of 0, so that they write the nonempty value to an object. The empty
/// value's layout is one empty whole extent, and no fold writes its object.
#[tokio::test]
async fn failed_manifest_and_over_budget_retries_keep_materialized_content() {
    let (_directory, store, mut engine, context) = setup().await;
    let values = vec![
        inline(Bytes::from_static(b"retained")),
        inline(Bytes::new()),
    ];
    let values = publish_values(&mut engine, &context, candidate("retry-fold", values)).await;
    let input = engine.writer_position().expect("tail");
    let failing = FailStore::new(
        store.clone(),
        KeyPredicate::manifest(&engine.namespace.namespace_id),
        OperationSelector::Put,
        InjectedError::PermissionDenied("manifest failure".to_owned()),
    );
    failing.fail_all();
    store.reset();
    assert!(matches!(
        crate::test_support::namespace_store(&failing, &engine.namespace.namespace_id)
            .folding_to_objects()
            .fold_wal_tail_in_lane(
                &input,
                &engine.publication_lane(),
                &crate::time::OperationClock::start(0, Arc::new(StdMonotonicTimer::default()))
            )
            .await,
        Err(CoreError::Store {
            kind: loonfs_objectstore::ObjectStoreErrorKind::PermissionDenied,
            ..
        })
    ));
    assert_content_before_metadata(&store, 1);
    let keys = content_assemblies(&store);
    assert_eq!(
        crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest")
            .manifest(),
        *input.read_basis().basis.manifest()
    );
    for value in &values {
        let key = folded_key(&store, value.content_ref()).await;
        let stored = store.get(&key, None).await.expect("get");
        if value.content_ref().size_bytes == 0 {
            assert_eq!(stored, None, "no fold writes an empty object");
        } else {
            assert_eq!(stored.expect("retained object"), value.bytes().as_ref());
        }
    }
    failing.clear();
    store.reset();
    let timer = Arc::new(ManualClock::stepping(20 * 60 * 1000));
    assert!(matches!(
        crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
            .folding_to_objects()
            .fold_wal_tail_in_lane(
                &input,
                &engine.publication_lane(),
                &crate::time::OperationClock::start(0, timer.clone())
            )
            .await,
        Err(CoreError::MetadataPublicationBudgetExceeded { .. })
    ));
    assert_eq!(store.counts().puts, 1);
    assert_eq!(store.counts().deletes, 0);
    assert_eq!(content_assemblies(&store).len(), 1);
    assert_eq!(
        crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest")
            .manifest(),
        *input.read_basis().basis.manifest()
    );
    store.reset();
    let folded = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
        .folding_to_objects()
        .fold_wal_tail_in_lane(
            &input,
            &engine.publication_lane(),
            &crate::time::OperationClock::start(0, Arc::new(StdMonotonicTimer::default())),
        )
        .await
        .expect("retry");
    assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
    assert_content_before_metadata(&store, 1);
    // The retry writes the span object again under a new ID, and the object
    // of the failed attempt stays for garbage collection. No attempt writes
    // an object for the empty value.
    let retry_keys = content_assemblies(&store);
    assert_eq!(retry_keys.len(), keys.len());
    for value in &values {
        let pool_id = pool_id(&store).await;
        let content_id = &value.content_ref().content_id;
        let whole = loonfs_objectstore::keys::content_blob(&pool_id, content_id);
        let written = |keys: &[String]| -> Vec<String> {
            keys.iter()
                .filter(|key| key.starts_with(&whole))
                .cloned()
                .collect()
        };
        if value.content_ref().size_bytes == 0 {
            assert!(written(&keys).is_empty() && written(&retry_keys).is_empty());
        } else {
            let [first] = <[String; 1]>::try_from(written(&keys)).expect("one span object");
            let [retried] = <[String; 1]>::try_from(written(&retry_keys)).expect("one span object");
            assert_ne!(first, retried);
            // The first attempt, the attempt over its budget, and the retry
            // each wrote one span object.
            let stored = crate::test_support::span_object_keys(&store, &pool_id, content_id).await;
            assert_eq!(stored.len(), 3);
            assert!(stored.contains(&first) && stored.contains(&retried));
        }
    }
}

/// Checks that a fold whose new span object's key is already occupied by
/// other bytes reports corruption and publishes no manifest. No other write
/// generates the same span object ID, so the occupied key can't be another
/// writer's copy of the same pieces. The fold runs with an inline threshold
/// of 0, so that it writes the value to a span object.
#[tokio::test]
async fn an_occupied_span_key_is_corruption_and_stops_manifest_publication() {
    let (_directory, store, mut engine, context) = setup().await;
    let value = publish_values(
        &mut engine,
        &context,
        candidate("conflict", vec![inline(Bytes::from_static(b"right"))]),
    )
    .await
    .remove(0);
    let input = engine.writer_position().expect("tail");
    let occupied = loonfs_test_support::stores::LostCreateStore::new(
        store.clone(),
        span_keys(&store, value.content_ref()).await,
        Bytes::from_static(b"wrong"),
    );
    store.reset();
    let mut session = NamespaceCommitEngine {
        namespace: crate::test_support::namespace_store(&occupied, &engine.namespace.namespace_id)
            .folding_to_objects(),
        writer_id: engine.writer_id.clone(),
        lane: engine.lane.clone(),
        position: engine.position,
    };
    let error = session
        .fold()
        .await
        .map(|folded| folded.response)
        .expect_err("occupied span key");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt);
    assert_matches!(error, CoreError::NamespaceCorrupt(_));
    // The one put is the other bytes that the store wrote at the fold's key
    // just before the fold's own create, which the store refused.
    let operations = store.snapshot();
    let key = folded_key(&store, value.content_ref()).await;
    assert_eq!(store.counts().puts, 1);
    assert_matches!(
        operations.as_slice(),
        [.., RecordedOperation::Put { key: planted, .. }, RecordedOperation::Head { .. }]
            if *planted == key
    );
    assert_eq!(
        crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest")
            .manifest(),
        *input.read_basis().basis.manifest()
    );
    assert_eq!(
        store
            .get(&key, None)
            .await
            .expect("get")
            .expect("object")
            .as_ref(),
        b"wrong"
    );
}

/// Checks that a transport failure of a fold's content write is retryable,
/// and that the fold publishes no manifest. The fold runs with an inline
/// threshold of 0, so that it writes the value to a span object.
#[tokio::test]
async fn a_materialization_transport_failure_remains_retryable() {
    let (_directory, store, mut engine, context) = setup().await;
    let value = publish_values(
        &mut engine,
        &context,
        candidate("transport", vec![inline(Bytes::from_static(b"right"))]),
    )
    .await
    .remove(0);
    let input = engine.writer_position().expect("tail");
    let failing = FailStore::new(
        store.clone(),
        KeyPredicate::content_blob(),
        OperationSelector::Put,
        InjectedError::Transport("assembly failure".to_owned()),
    )
    .apply_then_fail();
    failing.fail_all();
    store.reset();
    let mut session = NamespaceCommitEngine {
        namespace: crate::test_support::namespace_store(&failing, &engine.namespace.namespace_id)
            .folding_to_objects(),
        writer_id: engine.writer_id.clone(),
        lane: engine.lane.clone(),
        position: engine.position,
    };
    let error = session
        .fold()
        .await
        .map(|folded| folded.response)
        .expect_err("assembly failure");
    assert_matches!(
        error,
        CoreError::Store {
            kind: loonfs_objectstore::ObjectStoreErrorKind::RetryableTransport,
            ..
        }
    );
    let key = folded_key(&store, value.content_ref()).await;
    assert_eq!(store.counts().puts, 1);
    assert_eq!(content_assemblies(&store), vec![key]);
    assert_eq!(
        crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest")
            .manifest(),
        *input.read_basis().basis.manifest()
    );
}

#[tokio::test]
async fn a_fold_reanchors_with_only_the_commits_published_since_it_began() {
    let (_directory, store, mut engine, context) = setup().await;
    // The engine and the fold share a segment cache, as they do in a runtime.
    engine.namespace.segment_cache = Arc::new(crate::test_support::segment_cache());
    let before = candidate("before", vec![inline(Bytes::from_static(b"before"))]);
    publish(&mut engine, &context, before)
        .await
        .expect("before fold");
    let input = engine.writer_position().expect("fold input");
    let mut expected = crate::wal::ProjectedWalTail::default();
    for name in ["during-one", "during-two"] {
        let value = inline(Bytes::from_static(b"during"));
        publish(&mut engine, &context, candidate(name, vec![value.clone()]))
            .await
            .expect("during fold");
        let key = store
            .snapshot()
            .into_iter()
            .rev()
            .find_map(|operation| match operation {
                RecordedOperation::Put { key, .. }
                    if key.starts_with(&wal_prefix(&engine.namespace.namespace_id)) =>
                {
                    Some(key)
                }
                _ => None,
            })
            .expect("published WAL key");
        let bytes = store
            .get(&key, None)
            .await
            .expect("WAL read")
            .expect("WAL object");
        let wal_object = decode_wal_object_envelope_zstd(&bytes).expect("WAL decode");
        expected
            .push_object(
                &wal_object.payload().namespace_id,
                &wal_object.payload().body,
                bytes.len(),
            )
            .expect("later rows");
    }
    let cached = engine
        .writer_position()
        .expect("the tail with the commits since the fold began")
        .tail;
    let folded = crate::NamespaceStore {
        segment_cache: Arc::clone(&engine.namespace.segment_cache),
        ..crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
    }
    .fold_wal_tail_in_lane(
        &input,
        &engine.publication_lane(),
        &OperationClock::start(0, Arc::new(StdMonotonicTimer::default())),
    )
    .await
    .expect("fold");
    assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
    let position = engine.position.current.get().expect("retained position");
    assert_eq!(
        position.read_basis().basis.manifest(),
        &folded.current.manifest().manifest()
    );
    assert_eq!(position.wal_tail_objects(), 2);
    assert_eq!(
        position.read_basis().head.folded_wal_no,
        input.read_basis().head.wal_no
    );
    let reanchored = engine
        .writer_position()
        .expect("the moved position keeps its tail")
        .tail;
    assert_eq!(reanchored.combined_rows(), expected.combined_rows());
    assert_eq!(reanchored.contents(), expected.contents());
    assert!(
        reanchored.chunks().len() == 2
            && reanchored
                .chunks()
                .iter()
                .zip(&cached.chunks()[cached.chunks().len() - 2..])
                .all(|(folded, cached)| Arc::ptr_eq(folded, cached)),
        "the fold tail shares the cached tail's chunks for the commits since the fold began"
    );
    store.reset();
    let after = candidate("after", vec![inline(Bytes::from_static(b"after"))]);
    publish(&mut engine, &context, after)
        .await
        .expect("after fold");
    assert!(store.snapshot().iter().all(|operation| !matches!(operation,
        RecordedOperation::Get { key, .. } | RecordedOperation::GetWithMetadata { key, .. }
        if key.ends_with("boundary.json") || key.starts_with(&wal_prefix(&engine.namespace.namespace_id))
    )));
}

/// Checks that a fold manifest that this runtime published moves the
/// engine's position together with its tail, with no cache involved: the
/// moved position keeps only the commit after the fold, its inline bytes
/// come from that tail, and reads and folds take the same tail.
#[tokio::test]
async fn a_published_fold_moves_the_position_with_its_tail() {
    let (_directory, store, mut engine, context) = setup().await;
    let folded_value = inline(Bytes::from_static(b"folded"));
    publish(
        &mut engine,
        &context,
        candidate("folded", vec![folded_value]),
    )
    .await
    .expect("commit before the fold");
    // A fold of the session's lane from the position that the engine kept,
    // as the session's runtime folds.
    let position = engine
        .writer_position()
        .expect("the position before the fold");
    let folded = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
        .fold_wal_tail_in_lane(&position, &engine.publication_lane(), &context.clock())
        .await
        .expect("a maintenance fold");
    let published = folded.published().expect("the fold publishes a manifest");
    let kept = publish_values(
        &mut engine,
        &context,
        candidate("kept", vec![inline(Bytes::from_static(b"kept"))]),
    )
    .await
    .remove(0);

    let moved = engine.writer_position().expect("the position moved");
    assert_eq!(
        moved.read_basis().basis.manifest(),
        &published.manifest().manifest()
    );
    assert_eq!(moved.tail.chunks().len(), 1);
    assert_eq!(engine.wal_tail_objects(), Some(1));
    assert_eq!(engine.wal_tail_inline_bytes(), Some(kept.bytes().len()));
    let receipt = |commit_id| {
        engine.writer_position().is_some_and(|position| {
            position
                .tail
                .find_commit_receipt(&CommitId::parse(commit_id).expect("id"))
                .is_some()
        })
    };
    assert!(receipt("kept") && !receipt("folded"));
    assert!(
        Arc::ptr_eq(
            &moved.tail,
            &engine.writer_position().expect("a fold input").tail
        ),
        "reads and folds take the position's one tail"
    );
}

/// Checks that a tail of few large commits stops new commits at
/// `MAX_UNFOLDED_WAL_BYTES` of WAL bytes, long before the WAL object stop,
/// and that the refusal names the byte stop.
#[tokio::test]
async fn new_commits_wait_at_the_byte_write_stop_and_the_refusal_names_it() {
    use crate::limits::{MAX_UNFOLDED_WAL_BYTES, MAX_UNFOLDED_WAL_OBJECTS};
    use loonfs_types::format::wal::{
        MAX_WAL_INLINE_CONTENT_BYTES, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
    };

    let (_directory, _store, mut engine, context) = setup().await;
    // The inline tail limit stays above the byte write stop.
    engine.namespace.inline_content_tail_limit_bytes = 2 * MAX_UNFOLDED_WAL_BYTES;
    let values_per_commit = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES / MAX_WAL_INLINE_CONTENT_BYTES;
    let mut commits = 0;
    while engine.wal_tail_bytes().unwrap_or(0) < MAX_UNFOLDED_WAL_BYTES {
        let values = (0..values_per_commit)
            .map(|value| {
                let seed = u64::try_from(commits * values_per_commit + value).expect("a seed");
                inline(Bytes::from(
                    loonfs_test_support::bytes::incompressible_bytes(
                        seed,
                        MAX_WAL_INLINE_CONTENT_BYTES,
                    ),
                ))
            })
            .collect();
        publish(
            &mut engine,
            &context,
            candidate(&format!("large-{commits}"), values),
        )
        .await
        .expect("a commit below the write stop");
        commits += 1;
    }
    assert!(engine.wal_tail_objects() < Some(MAX_UNFOLDED_WAL_OBJECTS));
    let refused = publish(
        &mut engine,
        &context,
        candidate("refused", vec![inline(Bytes::from_static(b"small"))]),
    )
    .await
    .expect_err("a new commit at the byte write stop");
    assert_matches!(
        &refused,
        CoreError::MaintenanceRequired { reason, .. } if reason.contains("write stop of 64 MiB"),
        "{refused}"
    );
}

/// Checks that a commit that takes the tail to the namespace's inline tail
/// limit publishes, that the next commit is refused with a reason that names
/// the inline stop, and that a commit publishes again once a fold frees the
/// tail.
#[tokio::test]
async fn new_commits_wait_at_the_inline_tail_limit_until_a_fold() {
    let (_directory, store, mut engine, context) = setup().await;
    engine.namespace.inline_content_tail_limit_bytes = 4;
    publish(
        &mut engine,
        &context,
        candidate("past", vec![inline(Bytes::from_static(b"five!"))]),
    )
    .await
    .expect("the commit that takes the tail to the limit");
    let refused = publish(
        &mut engine,
        &context,
        candidate("refused", vec![inline(Bytes::from_static(b"next"))]),
    )
    .await
    .expect_err("a new commit at the inline tail limit");
    assert_matches!(
        &refused,
        CoreError::MaintenanceRequired { reason, .. }
            if reason.contains("at the write stop of 4 inline content bytes"),
        "{refused}"
    );
    crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
        .fold_wal_tail_in_lane(
            &engine.writer_position().expect("a writer position"),
            &engine.publication_lane(),
            &OperationClock::start(0, Arc::new(StdMonotonicTimer::default())),
        )
        .await
        .expect("fold");
    assert_eq!(engine.wal_tail_inline_bytes(), Some(0));
    publish(
        &mut engine,
        &context,
        candidate("resumed", vec![inline(Bytes::from_static(b"next"))]),
    )
    .await
    .expect("a commit after the fold");
}

/// A commit of `operations` that includes `values` as its inline content.
fn commit_of(
    commit_id: &str,
    operations: Vec<FilesystemOperation>,
    values: Vec<InlineContent>,
) -> CommitCandidate {
    CommitCandidate::with_inline_content(
        CommitIntent {
            commit_id: CommitId::parse(commit_id).expect("commit"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            preconditions: Vec::new(),
            operations,
        },
        Vec::new(),
        values,
    )
}

fn append_to(path: &str, bytes: &[u8]) -> FilesystemOperation {
    FilesystemOperation::AppendFile {
        path: AbsolutePath::parse(path).expect("path"),
        inline_content: bytes.to_vec(),
        expected_inode_id: None,
        expected_revision_no: None,
    }
}

/// Reads the current bytes of `path` from a view loaded from the store.
async fn current_bytes(store: &RecordingStore<LocalFsStore>, path: &str) -> Result<Vec<u8>> {
    crate::test_support::namespace_store(store, &namespace_id())
        .load_current_metadata_view()
        .await
        .expect("view")
        .read_file_bytes(
            path,
            None,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .map(|file| file.bytes)
}

/// Checks that a second commit of one inline value starts a new chain while
/// a fold of the first file's put and append is in flight. The fold
/// publishes after the second put, with or without one more append to the
/// first file before the second put. The first file reads and copies after
/// the fold publishes, and the next fold publishes.
#[tokio::test]
async fn a_second_put_of_one_inline_value_during_a_fold_starts_a_new_chain() {
    for append_again in [false, true] {
        let (_directory, store, mut engine, context) = setup().await;
        let value = inline(Bytes::from(vec![b'c'; 100]));
        let mut q_bytes = [[b'c'; 100].as_slice(), &[0xaa; 50]].concat();
        publish(
            &mut engine,
            &context,
            commit_of(
                "put-q",
                vec![put("/q", value.content_ref())],
                vec![value.clone()],
            ),
        )
        .await
        .expect("put /q");
        publish(
            &mut engine,
            &context,
            commit_of("append-q", vec![append_to("/q", &[0xaa; 50])], Vec::new()),
        )
        .await
        .expect("append to /q");
        // The fold builds its segments from this position, then /p is put
        // and /q may be appended to, and only then does the fold publish.
        let input = engine.writer_position().expect("fold input");
        let clock = OperationClock::start(0, Arc::new(StdMonotonicTimer::default()));
        let namespace = crate::test_support::namespace_store(&store, &namespace_id());
        let writes = match namespace
            .write_fold_segments(&input, &clock)
            .await
            .expect("build the fold's segments")
        {
            crate::FoldWriteOutcome::Written(writes) => writes,
            crate::FoldWriteOutcome::AlreadyFolded(_) => panic!("the tail has commits to fold"),
        };
        publish(
            &mut engine,
            &context,
            commit_of(
                "put-p",
                vec![put("/p", value.content_ref())],
                vec![value.clone()],
            ),
        )
        .await
        .expect("put the same inline value to /p");
        if append_again {
            publish(
                &mut engine,
                &context,
                commit_of(
                    "append-q-again",
                    vec![append_to("/q", &[0xbb; 20])],
                    Vec::new(),
                ),
            )
            .await
            .expect("append to /q again");
            q_bytes.extend_from_slice(&[0xbb; 20]);
        }
        let lane = engine.publication_lane();
        let mut guard = lane.lock().await;
        let turn = guard.turn().expect("the session has its epoch");
        let folded = Box::pin(namespace.publish_fold_in_turn(
            turn,
            crate::FoldWriteOutcome::Written(writes),
            &clock,
        ))
        .await
        .expect("the fold in flight publishes");
        drop(guard);
        assert_eq!(folded.response.outcome, FoldWalOutcome::Published);

        let case = format!("append again: {append_again}");
        assert_eq!(
            current_bytes(&store, "/q")
                .await
                .map_err(|error| error.to_string()),
            Ok(q_bytes.clone()),
            "{case}: a read of /q after the fold in flight"
        );
        let copied = publish(
            &mut engine,
            &context,
            commit_of(
                "copy-q",
                vec![FilesystemOperation::CopyPath {
                    source_path: AbsolutePath::parse("/q").expect("path"),
                    destination_path: AbsolutePath::parse("/q-copy").expect("path"),
                    precondition: Default::default(),
                }],
                Vec::new(),
            ),
        )
        .await;
        assert!(copied.is_ok(), "{case}: a copy of /q: {copied:?}");
        let folded = engine.fold().await.expect("the next fold");
        assert_eq!(
            folded.response.outcome,
            FoldWalOutcome::Published,
            "{case}: the next fold"
        );
        for (path, bytes) in [
            ("/q", &q_bytes),
            ("/q-copy", &q_bytes),
            ("/p", &vec![b'c'; 100]),
        ] {
            assert_eq!(
                &current_bytes(&store, path)
                    .await
                    .expect("read after the next fold"),
                bytes,
                "{case}: {path}"
            );
        }
    }
}

/// Checks that a fold reports corruption, and publishes no manifest, when
/// its tail has a piece at offset 0 of a chain whose layout row is in the
/// fold's basis, also when a longer layout from a later commit in the tail
/// is the chain's greatest layout in the fold's view (`masked`). Each commit
/// of inline bytes starts a new chain, so only WAL objects written by hand,
/// as here, reach this state.
#[tokio::test]
async fn a_piece_at_offset_0_of_a_chain_in_the_basis_is_corruption() {
    let basis_bytes = b"in the basis";
    let put_again = b"put again, longer than the basis";
    for masked in [false, true] {
        let (_directory, store, mut engine, context) = setup().await;
        let namespace_id = engine.namespace.namespace_id.clone();
        let (inode_id, original) = folded_file(&store, &mut engine, &context, basis_bytes).await;
        commit_piece(
            &store,
            &namespace_id,
            (inode_id, RevisionNo(2)),
            &original.content_id,
            put_again,
            0,
            None,
        )
        .await;
        if masked {
            // An append after the piece, whose layout of the 32 bytes before
            // it is longer than the basis's layout.
            commit_piece(
                &store,
                &namespace_id,
                (inode_id, RevisionNo(3)),
                &original.content_id,
                &[put_again.as_slice(), b"!"].concat(),
                put_again.len(),
                None,
            )
            .await;
            let greatest =
                crate::test_support::content_layout(&store, &namespace_id, &original.content_id)
                    .await
                    .expect("a layout");
            assert_eq!(
                greatest.size_bytes(),
                loonfs_types::u64_from_usize(put_again.len()),
                "the tail's layout is the greatest"
            );
        }
        engine.invalidate_projection();
        let before = crate::test_support::namespace_store(&store, &namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest")
            .manifest();
        let error = engine
            .fold()
            .await
            .map(|folded| folded.response)
            .expect_err("a piece at offset 0 of a chain in the basis");
        assert_matches!(
            &error,
            CoreError::NamespaceCorrupt(message)
                if message.contains(&original.content_id.to_string())
                    && message.contains("offset 0"),
            "masked: {masked}"
        );
        assert_eq!(
            crate::test_support::namespace_store(&store, &namespace_id)
                .load_current_manifest()
                .await
                .expect("manifest")
                .manifest(),
            before
        );
    }
}
