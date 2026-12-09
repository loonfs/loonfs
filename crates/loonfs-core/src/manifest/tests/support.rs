//! Shared test helpers for manifest, compaction, cache, and retention tests.

pub(super) use super::super::error::ManifestLoadError;
pub(super) use super::super::load;
pub(super) use super::super::load::{
    append_rows_to_metadata, load_manifest_metadata_state_for_inspection_from_manifest,
    load_manifest_segments_for_inspection, load_manifest_state_for_inspection,
};
pub(super) use super::super::publish::ManifestPublicationOutcome;
pub(super) use crate::block_cache::ObjectStoreScope;
pub(super) use crate::changes::list_changes_after;
pub(super) use crate::compaction::group_compaction::run_metadata_compaction;
pub(super) use crate::compaction::plan;
pub(super) use crate::compaction::plan::MetadataCompactionSpec;
pub(super) use crate::compaction::publication::input_segments;
pub(super) use crate::compaction::retention::retention_clusters;
pub(super) use crate::compaction::run_iterator::locality_of;
pub(super) use crate::compaction::step::MaintenanceCancellation;
pub(super) use crate::compaction::{CompactionBuild, CompactionUnitOutcome};
pub(super) use crate::error::{CoreError, ErrorCode, MetadataProjectionLoadError};
pub(super) use crate::metadata::{MetadataState, MetadataStateBuilder};
pub(super) use crate::namespace::state::NamespaceReadState;
pub(super) use crate::path::read::{stat_current_files_by_inode, CurrentFile, CurrentFileState};
pub(super) use crate::publish::{
    CommitCandidate, CommitIntent, FilesystemOperation, NamespaceCommitEngine,
};
pub(super) use crate::segment::cache::SegmentBlockKind;
pub(super) use crate::segment::cache::{MetadataSegmentCache, SharedSegmentBlocks};
pub(super) use crate::segment::row::{manifest_rows_for_family, metadata_states_equivalent};
pub(super) use crate::segment::runs::{
    flatten_manifest_segments, runs_newest_first, runs_oldest_first, MetadataFamilyGroup,
    MetadataFamilySegments, MetadataRunManifest, MetadataRunPolicy, DEFAULT_MAX_DELTA_RUNS,
};
pub(super) use crate::segment::{data_block_load, index_block_load, row, scan};
pub(super) use crate::storage::content::prepare_stored_content;
pub(super) use crate::test_support::WriterAt;
pub(super) use crate::time::{OperationClock, StdMonotonicTimer};
pub(super) use async_trait::async_trait;
pub(super) use bytes::Bytes;
pub(super) use loonfs_objectstore::keys::{
    boundary, metadata_manifest_object, metadata_manifest_prefix, metadata_segment_object_key,
};
pub(super) use loonfs_objectstore::local_fs_store::LocalFsStore;
pub(super) use loonfs_objectstore::ObjectStoreExtension;
pub(super) use loonfs_objectstore::{ByteRange, ObjectStore, ObjectStoreError, PutMode};
pub(super) use loonfs_test_support::stores::{
    BlockingStore, FailStore, InjectedError, KeyPredicate, LostCreateStore, OperationSelector,
    RecordingStore,
};
pub(super) use loonfs_types::format::manifest::{
    encode_namespace_manifest_json, lookup_keys, MetadataRow,
    MetadataRowFamily as ApiMetadataRowFamily, MetadataRunRef, MetadataSegmentRef,
    NamespaceManifestEnvelope, NamespaceManifestPayload, RunTier,
};
pub(super) use loonfs_types::format::segment_blocks::{
    decode_data_block, string_prefix_upper_bound, BlockHandle, DecodedDataBlock,
    SegmentBlocksBuilder, SegmentIndexEntry, DEFAULT_TARGET_BLOCK_BYTES,
};
pub(super) use loonfs_types::RetentionTarget;
pub(super) use loonfs_types::{
    AbsolutePath, CommitId, CommitSeq, DestinationBehavior, EffectiveLimit, InodeId, ManifestNo,
    NameKey, NamespaceId, RevisionNo, RunNo, SnapshotId,
};
pub(super) use std::collections::{BTreeMap, BTreeSet, HashMap};
pub(super) use std::num::{NonZeroU32, NonZeroUsize};
pub(super) use std::sync::Arc;
pub(super) use tempfile::tempdir;

pub(super) async fn load_manifest_projection_metadata_state<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> crate::error::Result<(NamespaceReadState, MetadataState)> {
    let namespace = crate::test_support::namespace_store(store, namespace_id);
    let projection = namespace
        .load_manifest_projection(crate::test_support::observed_now())
        .await?;
    let tail_rows = projection.tail_state.combined_rows();
    let mut metadata_state = MetadataStateBuilder::default();
    for family in ApiMetadataRowFamily::ALL {
        let mut rows = projection
            .manifest_segments
            .scan_range(
                family,
                "",
                None,
                usize::MAX,
                None,
                scan::BlocksPerRefill::One,
            )
            .await?
            .into_iter()
            .map(|(_, row)| row)
            .collect::<Vec<_>>();
        rows.extend(manifest_rows_for_family(&tail_rows, family));
        rows.sort_by_key(|row| row.row_key_for_family(family));
        append_rows_to_metadata(&mut metadata_state, family, "snapshot projection", &rows)?;
    }
    Ok((projection.head().clone(), metadata_state.build()))
}

/// Every lifecycle test in this file takes snapshots as one user owner; owner-specific
/// behavior (fork owners, distinct-owner records) is exercised explicitly
/// where it matters.
pub(crate) async fn create_snapshot<S: ObjectStore + Clone>(
    fixture: &crate::test_support::NamespaceFixture<S>,
) -> crate::error::Result<loonfs_types::SnapshotRecord> {
    let manifest = fixture.folded_manifest().await?;
    fixture
        .namespace()
        .create_snapshot_record(
            loonfs_types::format::control::SnapshotOwner::User {
                name: Some("test-snapshot".to_owned()),
                expires_at_ms: None,
                deleted_at_ms: None,
            },
            manifest,
            &fixture.namespace().start_clock(),
        )
        .await
        .map(|(record, _)| crate::snapshot::snapshot_record_summary(record))
}

pub(crate) use crate::test_support::writer_at;

/// Puts a new file at `path` under `commit_id` through `fixture`'s writer
/// session, with the content `body\n` stored as a content object first.
pub(crate) async fn write_test_file<S: ObjectStore + Clone>(
    fixture: &crate::test_support::NamespaceFixture<S>,
    path: &str,
    commit_id: &str,
) {
    let namespace = fixture.namespace();
    let stored = namespace
        .store_bytes_as_content(b"body\n")
        .await
        .expect("store content");
    let content_ref = stored.content_ref().clone();
    let live_context = namespace
        .load_manifest_context()
        .await
        .expect("load the namespace's read context");
    let prepared = prepare_stored_content(&live_context, stored);
    fixture
        .publish_candidates(vec![CommitCandidate::prepared(
            CommitIntent::single(
                CommitId::parse(commit_id).expect("commit id"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::PutFile {
                    path: AbsolutePath::parse(path).expect("path"),
                    content: loonfs_types::FileContent::Ref(content_ref),
                    behavior: DestinationBehavior::NoReplace,
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            ),
            vec![prepared],
        )])
        .await
        .pop()
        .expect("one result")
        .expect("write file");
}

#[derive(Debug)]
pub(crate) struct CurrentProjection {
    pub(crate) head: NamespaceReadState,
    pub(crate) manifest: crate::namespace::control::LoadedManifest,
    pub(crate) metadata_state: MetadataState,
}

pub(crate) async fn bootstrap_namespace<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    context: &WriterAt,
) -> crate::error::Result<loonfs_types::NamespaceMetadata> {
    let fixture = crate::test_support::NamespaceFixture::new(store, namespace_id, context);
    let summary = fixture.create().await?;
    fixture
        .engine()
        .fold_in_new_session()
        .await
        .expect("acquire the fixture writer and publish the first manifest");
    Ok(summary)
}

/// The retention floor of the namespace's current manifest, which is the
/// floor of a view of the namespace.
pub(super) async fn read_floor_seq<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> CommitSeq {
    crate::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("resolve retention floor")
        .retention_floor_seq()
}

/// Folds the WAL tail and advances the retention floor to `deletion_seq`,
/// which expires the deletion committed at that sequence and every older
/// one, at a time when every commit is a grace window old.
pub(super) async fn advance_floor_through<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    deletion_seq: CommitSeq,
    context: &WriterAt,
) {
    // One writer session folds and advances, on a wall clock that moves one
    // grace window on between the two.
    let clock = Arc::new(loonfs_test_support::clock::ManualClock::new(context.now_ms));
    let fixture = crate::test_support::NamespaceFixture::writer(
        crate::test_support::namespace_store_with_wall_clock(store, namespace_id, clock.clone()),
        crate::test_support::writer_at("test-writer", 0).writer_id,
    );
    fixture.folded_manifest().await.expect("fold the deletion");
    clock.advance_ms(crate::limits::GC_GRACE_WINDOW_MS);
    let advanced = fixture
        .advance_retention_floor(RetentionTarget::Seq {
            to_seq: deletion_seq,
        })
        .await
        .expect("advance the floor to the deletion");
    assert_eq!(advanced.retention_floor_seq, deletion_seq);
}

/// Creates a snapshot, then compacts every delta run into the base through
/// compaction units, returning the resulting current manifest number. The
/// old synchronous rebuild produced this shape in one snapshot call;
/// tests that need a compacted base with a specific segmentation policy use
/// this instead.
pub(super) async fn snapshot_then_compact<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    context: &WriterAt,
    policy: MetadataRunPolicy,
) -> ManifestNo {
    let fixture = crate::test_support::NamespaceFixture::new(store, namespace_id, context);
    create_snapshot(&fixture).await.expect("create snapshot");
    fixture
        .drain_compaction(MetadataRunPolicy {
            max_delta_runs: NonZeroUsize::MIN,
            ..policy
        })
        .await
        .0
}

pub(super) fn compact_rows_with_retention(
    group: MetadataFamilyGroup,
    rows_by_family: &mut BTreeMap<ApiMetadataRowFamily, Vec<MetadataRow>>,
    floor_seq: CommitSeq,
) -> crate::error::Result<()> {
    for cluster in retention_clusters(group) {
        // The stream a compaction sees: the cluster's rows by locality, then family,
        // then row key.
        let mut stream: Vec<(ApiMetadataRowFamily, String, MetadataRow)> = Vec::new();
        for family in cluster.families {
            for row in rows_by_family.get(family).map_or(&[][..], Vec::as_slice) {
                stream.push((*family, row.row_key_for_family(*family), row.clone()));
            }
        }
        stream.sort_by(|left, right| {
            locality_of(left.0, &left.1, cluster.locality)
                .cmp(locality_of(right.0, &right.1, cluster.locality))
                .then(left.0.cmp(&right.0))
                .then(left.1.cmp(&right.1))
        });

        let mut kept: BTreeMap<ApiMetadataRowFamily, Vec<MetadataRow>> = cluster
            .families
            .iter()
            .map(|family| (*family, Vec::new()))
            .collect();
        let mut operator = cluster.rule.operator(
            plan::CompactionPlacement::Base {
                output_seq: floor_seq,
                window: plan::BaseWindow::EveryRun,
            },
            crate::compaction::retention::RevisedChains::All,
        );
        let mut locality: Option<String> = None;
        for (family, row_key, row) in stream {
            let row_locality = locality_of(family, &row_key, cluster.locality);
            if locality.as_deref() != Some(row_locality) {
                operator.close_group();
                locality = Some(row_locality.to_owned());
            }
            if let Some((family, row)) = operator.push(family, row, floor_seq)? {
                kept.entry(family).or_default().push(row);
            }
        }
        for (family, rows) in kept {
            rows_by_family.insert(family, rows);
        }
    }
    Ok(())
}

/// Runs a unit over a plan made earlier, against the current manifest, the
/// way `NamespaceEngine::build_metadata_compaction_unit` runs the plan it
/// makes, and installs it.
///
/// For a test that has to do something between the plan and the compaction, which
/// stands for other publications during a long compaction.
pub(super) async fn run_planned_compaction<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    policy: MetadataRunPolicy,
    spec: &MetadataCompactionSpec,
) -> CompactionUnitOutcome {
    run_planned_compaction_under(
        store,
        namespace_id,
        policy,
        spec,
        &MaintenanceCancellation::default(),
    )
    .await
}

/// The same, with the token a test that cancels the unit sets.
pub(super) async fn run_planned_compaction_under<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    policy: MetadataRunPolicy,
    spec: &MetadataCompactionSpec,
    cancellation: &MaintenanceCancellation,
) -> CompactionUnitOutcome {
    let (build, report) =
        match build_planned_compaction_under(store, namespace_id, policy, spec, cancellation).await
        {
            Ok(built) => built,
            Err(ended) => return *ended,
        };
    publish_compaction_over_current(
        &crate::test_support::NamespaceFixture::new(
            store,
            namespace_id,
            &crate::test_support::writer_at("test-writer", 0),
        ),
        build,
        report,
        cancellation,
    )
    .await
    .expect("publish the planned unit")
}

/// Builds the compaction unit that `spec` plans from the current manifest,
/// without installing it, and returns the build and its report.
pub(crate) async fn build_planned_compaction<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    policy: MetadataRunPolicy,
    spec: &MetadataCompactionSpec,
) -> (CompactionBuild, crate::CompactionBuildReport) {
    build_planned_compaction_under(
        store,
        namespace_id,
        policy,
        spec,
        &MaintenanceCancellation::default(),
    )
    .await
    .expect("the planned unit builds")
}

/// The same, with the token a test that cancels the unit sets. Returns how
/// the unit ended when it builds nothing.
async fn build_planned_compaction_under<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    policy: MetadataRunPolicy,
    spec: &MetadataCompactionSpec,
    cancellation: &MaintenanceCancellation,
) -> std::result::Result<(CompactionBuild, crate::CompactionBuildReport), Box<CompactionUnitOutcome>>
{
    let current = crate::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest");
    let segments = crate::manifest::metadata_basis_from_manifest(store, None, &current).segments;
    let Some(input_keys) = input_segments(&segments.scan_runs, spec.group(), spec.inputs()) else {
        return Err(Box::new(CompactionUnitOutcome::Refused(
            crate::InstallRefusal::InputsGone,
        )));
    };
    let compacted = run_metadata_compaction(
        &segments,
        &crate::cache::MetadataSegmentCache::unshared(0),
        namespace_id,
        spec,
        policy,
        cancellation,
    )
    .await
    .expect("compact the planned window")
    .map_err(Box::new)?;
    drop(segments);
    let (output_segments, report) = crate::compaction::step::split_group_report(compacted);
    Ok((
        CompactionBuild::new(current.manifest(), spec, input_keys, output_segments),
        report,
    ))
}

/// Installs `build`, a compaction unit's build result whose build wrote
/// `report`, as one publication of the lane of `fixture`'s writer session,
/// which claims the namespace first when it has no epoch. A unit that
/// `cancellation` cancelled by its turn publishes nothing, as a session's
/// unit doesn't.
pub(super) async fn publish_compaction_over_current<S: ObjectStore + Clone>(
    fixture: &crate::test_support::NamespaceFixture<S>,
    build: CompactionBuild,
    report: crate::CompactionBuildReport,
    cancellation: &MaintenanceCancellation,
) -> crate::error::Result<CompactionUnitOutcome> {
    let mut session = fixture.session().await;
    session.claim_alone().await?;
    let verified = match fixture
        .namespace()
        .verify_build(crate::Build::Compaction(build.clone()))
        .await?
    {
        Ok(verified) => verified,
        Err(refusal) => return Ok(CompactionUnitOutcome::Refused(refusal)),
    };
    let lane = session.publication_lane();
    let mut guard = lane.lock().await;
    let turn = guard.turn().expect("the session has its writer epoch");
    if cancellation.is_cancelled() {
        return Ok(CompactionUnitOutcome::Cancelled);
    }
    let installed = fixture.namespace().install_in_turn(turn, &verified).await?;
    Ok(CompactionUnitOutcome::installed(
        build.summary(),
        report,
        &installed.value,
    ))
}

/// What a reader sees right now: every visible inode, resolved the way a
/// read resolves it, at what path and at what revision.
///
/// This is the answer that must not move while a fold or a compaction runs.
/// Comparing rows would say the opposite of what is wanted: both drop rows
/// precisely because no read can observe them, so the row set is meant to
/// change and this is not.
pub(super) async fn visible_namespace<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> Vec<CurrentFileState> {
    // Every inode with a stored row, and the root, which has no row until a
    // compaction stores one. A base compaction removes the rows of an inode
    // that an expired deletion hides, so the answer keeps only the visible
    // inodes: a hidden inode that a read wrongly reported as visible before
    // the removal would still change the answer.
    let state = load_current_projection(store, namespace_id)
        .await
        .expect("load the current projection")
        .metadata_state;
    let inode_ids: Vec<InodeId> = std::iter::once(loonfs_types::ROOT_INODE_ID)
        .chain(
            manifest_rows_for_family(&state, ApiMetadataRowFamily::Inodes)
                .into_iter()
                .map(|row| match row {
                    MetadataRow::Inode(record) => record.inode_id,
                    other => panic!("the inodes family holds a foreign row: {other:?}"),
                }),
        )
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let namespace = crate::test_support::namespace_store(store, namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("load the read view");
    stat_current_files_by_inode(
        &view,
        &inode_ids,
        &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
    )
    .await
    .expect("resolve every inode the namespace knows")
    .into_iter()
    .filter(|state| matches!(state.file, CurrentFile::Visible { .. }))
    .collect()
}

/// Copies every file below `from` to the same relative path below `to`, so
/// a test can run two operations on identical durable state, including the
/// same generated inode and content IDs.
pub(super) fn copy_directory(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(from).expect("read directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            std::fs::create_dir_all(&target).expect("create directory");
            copy_directory(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy file");
        }
    }
}

/// Rebuilds one family group through a compaction unit and publishes the
/// swap, answering with the staged object keys the manifest now names.
///
/// For a caller that needs a namespace whose manifest references segments
/// under the compaction segment directory: the collector's tests, which have
/// to tell a published job's output from an orphan.
pub(crate) async fn compact_a_family_group<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> BTreeSet<String> {
    let (policy, spec) = plan_a_family_group_compaction(store, namespace_id).await;
    publish_planned_compaction(store, namespace_id, policy, &spec).await;
    segment_keys_of_the_current_manifest(store, namespace_id).await
}

/// Plans one family group's compaction unit without running it.
///
/// For a caller that has to do something between the plan and the
/// publication, such as the collector's tests, which run a collection across
/// that gap.
pub(crate) async fn plan_a_family_group_compaction<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> (MetadataRunPolicy, MetadataCompactionSpec) {
    let policy = MetadataRunPolicy {
        max_delta_runs: NonZeroUsize::MIN,
        ..MetadataRunPolicy::default()
    };
    let current = crate::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest");
    let payload = current.payload();
    let spec = plan::plan_compaction(payload, &runs_newest_first(payload), policy)
        .expect("a namespace with delta runs plans a unit");
    (policy, spec)
}

/// The staged object keys the namespace's current manifest names.
pub(crate) async fn segment_keys_of_the_current_manifest<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> BTreeSet<String> {
    let segment_prefix = loonfs_objectstore::keys::metadata_segment_prefix(namespace_id);
    let manifest_number = current_manifest_number(store, namespace_id).await;
    let staged: BTreeSet<String> =
        load_manifest_segments_for_inspection(store, None, namespace_id, &manifest_number)
            .await
            .expect("load the published manifest")
            .manifest()
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .map(metadata_segment_object_key)
            .filter(|key| key.starts_with(&segment_prefix))
            .collect();
    assert!(
        !staged.is_empty(),
        "a published job's output is referenced from the segment directory"
    );
    staged
}

/// The keys of the segments that `manifest` lists.
pub(crate) fn segment_keys(
    manifest: &crate::namespace::control::LoadedManifest,
) -> BTreeSet<String> {
    manifest
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .map(metadata_segment_object_key)
        .collect()
}

/// Returns the segments that `previous` lists and `current` doesn't.
pub(crate) fn dropped_segments(
    previous: &crate::namespace::control::LoadedManifest,
    current: &crate::namespace::control::LoadedManifest,
) -> BTreeSet<String> {
    let dropped: BTreeSet<_> = segment_keys(previous)
        .difference(&segment_keys(current))
        .cloned()
        .collect();
    assert!(!dropped.is_empty());
    dropped
}

/// Runs one planned job, where anything but a publication is a test failure.
pub(crate) async fn publish_planned_compaction<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    policy: MetadataRunPolicy,
    spec: &MetadataCompactionSpec,
) {
    let outcome = run_planned_compaction(store, namespace_id, policy, spec).await;
    assert_matches!(
        outcome,
        CompactionUnitOutcome::Published { .. },
        "the planned job must publish, got {outcome:?}"
    );
}

pub(super) async fn current_manifest_number<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> ManifestNo {
    crate::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("read metadata manifest")
        .manifest()
        .manifest_no
}

pub(super) async fn current_manifest_key<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> String {
    metadata_manifest_object(
        namespace_id,
        &current_manifest_number(store, namespace_id).await,
    )
}

pub(crate) async fn load_current_projection<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> crate::error::Result<CurrentProjection> {
    let (head, metadata_state) =
        load_manifest_projection_metadata_state(store, namespace_id).await?;
    let manifest = crate::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await?;
    Ok(CurrentProjection {
        head,
        manifest,
        metadata_state,
    })
}

/// Every base-tier segment the manifest holds, gathered per family.
///
/// One family group has at most one base run, but the groups rebuild
/// separately and each rebuild writes a run of its own, so a manifest holds
/// as many base runs as it has rebuilt groups. A caller asking about "the
/// base" means all of them.
pub(super) fn base_tier(manifest: &NamespaceManifestEnvelope) -> Vec<MetadataFamilySegments> {
    let base_runs = runs_newest_first(manifest.payload())
        .into_iter()
        .filter(|run| run.tier == RunTier::Base)
        .collect::<Vec<_>>();
    assert!(!base_runs.is_empty(), "base tier");
    ApiMetadataRowFamily::ALL
        .into_iter()
        .map(|family| MetadataFamilySegments {
            family,
            segments: base_runs
                .iter()
                .flat_map(|run| &run.segments)
                .filter(|family_segments| family_segments.family == family)
                .flat_map(|family_segments| family_segments.segments.clone())
                .collect(),
        })
        .collect()
}

pub(super) fn delta_runs(manifest: &NamespaceManifestEnvelope) -> Vec<MetadataRunManifest> {
    runs_oldest_first(manifest.payload())
        .into_iter()
        .filter(|run| run.tier == RunTier::Delta)
        .collect()
}

/// Every run that holds rows of one family group right now.
pub(super) fn group_runs(
    manifest: &NamespaceManifestEnvelope,
    group: &[ApiMetadataRowFamily],
) -> Vec<MetadataRunManifest> {
    runs_newest_first(manifest.payload())
        .into_iter()
        .filter(|run| {
            run.segments.iter().any(|family_segments| {
                group.contains(&family_segments.family) && !family_segments.segments.is_empty()
            })
        })
        .collect()
}

/// The base-tier runs one family group holds right now.
///
/// A group holds at most one: only a compaction that starts at the group's oldest
/// run writes a base run, and such a compaction always replaces the one that was
/// there. Manifest loading rejects multiple base runs for a group.
pub(super) fn group_base_runs(
    manifest: &NamespaceManifestEnvelope,
    group: &[ApiMetadataRowFamily],
) -> Vec<MetadataRunManifest> {
    group_runs(manifest, group)
        .into_iter()
        .filter(|run| run.tier == RunTier::Base)
        .collect()
}

/// The delta runs one family group holds right now.
pub(super) fn group_delta_runs(
    manifest: &NamespaceManifestEnvelope,
    group: &[ApiMetadataRowFamily],
) -> Vec<MetadataRunManifest> {
    group_runs(manifest, group)
        .into_iter()
        .filter(|run| run.tier == RunTier::Delta)
        .collect()
}

/// Every family group's base-tier runs, for a caller asserting that none of
/// them has fragmented.
pub(super) fn base_runs_per_family_group(
    manifest: &NamespaceManifestEnvelope,
) -> Vec<(&'static [ApiMetadataRowFamily], Vec<MetadataRunManifest>)> {
    MetadataFamilyGroup::ALL
        .into_iter()
        .map(|group| {
            (
                group.families(),
                group_base_runs(manifest, group.families()),
            )
        })
        .collect()
}

pub(super) fn group_containing(family: ApiMetadataRowFamily) -> &'static [ApiMetadataRowFamily] {
    MetadataFamilyGroup::ALL
        .into_iter()
        .find(|group| group.families().contains(&family))
        .expect("every family belongs to a compaction group")
        .families()
}

pub(crate) fn test_context() -> WriterAt {
    writer_at("test-writer", 1_000)
}

pub(super) fn manifest_no(seq: CommitSeq) -> ManifestNo {
    ManifestNo(seq.0)
}

pub(super) async fn write_file_and_create_snapshot(
    store: &LocalFsStore,
    namespace_id: &NamespaceId,
    context: &WriterAt,
    index: u64,
) -> CommitSeq {
    let path = format!("/docs/file-{index}.txt");
    let bytes = format!("file {index}\n");
    let fixture = crate::test_support::NamespaceFixture::new(store, namespace_id, context);
    fixture
        .write_file_bytes(&path, bytes.as_bytes(), None)
        .await
        .expect("write file");
    create_snapshot(&fixture)
        .await
        .expect("create snapshot")
        .captured_seq
}

pub(super) use super::super::fold::next_run_no_after;
pub(super) use crate::segment::build::debug_assert_manifest_segments_do_not_overlap;
pub(super) use std::assert_matches;

pub(super) fn delta_run_count(payload: &NamespaceManifestPayload) -> usize {
    payload
        .runs
        .iter()
        .filter(|run| run.tier == RunTier::Delta)
        .count()
}

// Test support: a manifest built directly from a MetadataState, used to
// author arbitrary layouts without driving the full snapshot pipeline.
pub(crate) struct ManifestMetadataSource<'a> {
    pub(crate) head: &'a NamespaceReadState,
    pub(crate) basis_manifest_no: Option<ManifestNo>,
    pub(crate) retention_floor_seq: CommitSeq,
    pub(crate) metadata_state: &'a MetadataState,
}

pub(crate) async fn build_namespace_manifest_from_metadata_state<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    source: ManifestMetadataSource<'_>,
    policy: MetadataRunPolicy,
    manifest_no: ManifestNo,
) -> crate::error::Result<NamespaceManifestEnvelope> {
    let head = source.head;
    let metadata_state = source.metadata_state;
    let head_seq = head.seq;
    let previous_manifest = match source.basis_manifest_no {
        Some(previous_id) => {
            Some(load_manifest_state_for_inspection(store, namespace_id, previous_id).await?)
        }
        _ => None,
    };

    // Same allocation rule as the production fold: the manifest that first
    // names a run takes the number, and a manifest that writes no run leaves
    // the counter alone.
    let run_no = previous_manifest
        .as_ref()
        .map_or(RunNo(0), |previous| previous.manifest.payload().next_run_no);
    let mut next_run_no = next_run_no_after(run_no)?;
    let delta_basis = previous_manifest.filter(|previous| {
        !is_bootstrap_seed_manifest(previous.manifest.payload())
            && delta_run_count(previous.manifest.payload()) < policy.max_delta_runs.get()
    });
    let runs = if let Some(previous) = delta_basis {
        let mut runs = previous.manifest.payload().runs.clone();
        if previous.manifest.payload().head_seq < head_seq {
            runs.push(MetadataRunRef {
                run_no,
                run_seq: head_seq,
                tier: RunTier::Delta,
                segments: flatten_manifest_segments(
                    crate::NamespaceStore {
                        run_policy: policy,
                        ..crate::test_support::namespace_store(store, namespace_id)
                    }
                    .build_manifest_delta_run_segments(
                        previous.manifest.payload().head_seq,
                        metadata_state,
                        Default::default(),
                    )
                    .await?,
                ),
            });
        } else {
            next_run_no = run_no;
        }
        runs
    } else {
        let run_segments = crate::NamespaceStore {
            run_policy: policy,
            ..crate::test_support::namespace_store(store, namespace_id)
        }
        .build_manifest_segments(metadata_state, Default::default())
        .await?;
        debug_assert_manifest_segments_do_not_overlap(&run_segments);
        vec![MetadataRunRef {
            run_no,
            run_seq: head_seq,
            tier: RunTier::Base,
            segments: flatten_manifest_segments(run_segments),
        }]
    };

    // The test's head is the namespace's current head, so when its writer
    // epoch is above 0, the current manifest has that epoch's writer block.
    let writer = if head.writer_epoch > loonfs_types::WriterEpoch(0) {
        let current = crate::test_support::namespace_store(store, namespace_id)
            .load_current_manifest()
            .await?;
        assert_eq!(
            current.payload().writer_epoch,
            head.writer_epoch,
            "the test's head is the namespace's current head"
        );
        current.payload().writer.clone()
    } else {
        None
    };
    Ok(encode_namespace_manifest_json(NamespaceManifestPayload {
        activity: Default::default(),
        created_at_ms: head.created_at_ms,
        created_by: head.created_by.clone(),
        retention_window_ms: None,
        fork_basis: head.fork_basis.clone(),
        pool_id: head.pool_id.clone(),
        status: head.status,
        writer,
        folded_wal_no: head.wal_no,
        namespace_id: namespace_id.clone(),
        manifest_no,
        publication_id: loonfs_types::PublicationId::generate(),

        head_seq,
        writer_epoch: head.writer_epoch,
        next_run_no,
        retention_floor_seq: source.retention_floor_seq,
        runs,
        extensions: Default::default(),
    })
    .map(|encoded| encoded.into_envelope())
    .expect("a test namespace manifest should encode"))
}

pub(super) fn is_bootstrap_seed_manifest(payload: &NamespaceManifestPayload) -> bool {
    payload.head_seq == CommitSeq(0) && payload.base_seq() == CommitSeq(0)
}

pub(crate) async fn write_namespace_manifest<S: ObjectStore + ?Sized>(
    store: &S,
    payload: NamespaceManifestPayload,
) -> crate::error::Result<NamespaceManifestEnvelope> {
    let key = metadata_manifest_object(&payload.namespace_id, &payload.manifest_no);
    let (envelope, bytes) = encode_namespace_manifest_json(payload)
        .expect("fixture envelope")
        .into_parts();
    store
        .put_if_absent(&key, Bytes::from(bytes))
        .await
        .map_err(|error| CoreError::store(&key, &error))?;
    Ok(envelope)
}

/// Returns the requests for the namespace's manifest boundary and manifests in
/// `operations`, as a request kind and a key, with each run of HEAD requests
/// sorted by key (see `sort_head_runs`).
pub(crate) fn control_requests(
    namespace_id: &NamespaceId,
    operations: &[loonfs_test_support::stores::RecordedOperation],
) -> Vec<(&'static str, String)> {
    use loonfs_test_support::stores::RecordedOperation;
    let manifests = metadata_manifest_prefix(namespace_id);
    let boundary = boundary(namespace_id);
    let mut operations = operations
        .iter()
        .filter(|operation| operation.key() == boundary || operation.key().starts_with(&manifests))
        .cloned()
        .collect::<Vec<_>>();
    loonfs_test_support::stores::sort_head_runs(&mut operations);
    operations
        .iter()
        .map(|operation| {
            let kind = match operation {
                RecordedOperation::Head { .. } => "head",
                RecordedOperation::Get { .. } | RecordedOperation::GetWithMetadata { .. } => "get",
                RecordedOperation::Put {
                    mode: PutMode::CompareAndSwap { .. },
                    ..
                } => "cas",
                RecordedOperation::Put { .. } | RecordedOperation::PutStreamed { .. } => "put",
                RecordedOperation::Assemble { .. } => "assemble",
                RecordedOperation::Delete { .. } => "delete",
                RecordedOperation::List { .. } => "list",
            };
            (kind, operation.key().to_owned())
        })
        .collect()
}

/// Publishes `payload` with one put, over the current manifest that it loads
/// first.
pub(super) async fn publish_once<S: ObjectStore + ?Sized>(
    store: &S,
    payload: NamespaceManifestPayload,
) -> crate::error::Result<ManifestPublicationOutcome> {
    let deadline = OperationClock::start(0, Arc::new(StdMonotonicTimer::default()));
    publish_once_within(store, payload, &deadline).await
}

/// The same, under the caller's deadline.
pub(super) async fn publish_once_within<S: ObjectStore + ?Sized>(
    store: &S,
    payload: NamespaceManifestPayload,
    deadline: &OperationClock,
) -> crate::error::Result<ManifestPublicationOutcome> {
    let namespace = crate::test_support::namespace_store(store, &payload.namespace_id);
    let basis = namespace
        .load_current_basis(crate::test_support::observed_now())
        .await?;
    namespace
        .publish_manifest_from(
            payload,
            crate::manifest::publish::AddedSegments::WrittenUnderClock,
            deadline,
            Some(&basis),
        )
        .await
}

pub(crate) async fn publish_manifest_with_segments<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    manifest_no: ManifestNo,
    head_seq: CommitSeq,
    segments: Vec<MetadataSegmentRef>,
) -> ManifestNo {
    let manifest_number = manifest_no;
    let manifest = encode_namespace_manifest_json(NamespaceManifestPayload {
        activity: Default::default(),
        created_at_ms: 1_000,
        created_by: loonfs_test_support::test_actor(),
        retention_window_ms: None,
        fork_basis: None,
        pool_id: loonfs_test_support::ids::numbered_pool_id(1),
        status: loonfs_types::format::control::NamespaceStatus::Active {},
        writer: Some(loonfs_types::format::control::WriterBlock {
            writer_id: loonfs_test_support::ids::writer_id("writer"),
            acquired_at_ms: 1_000,
        }),
        folded_wal_no: loonfs_types::WalNo(0),
        namespace_id: namespace_id.clone(),
        manifest_no,
        publication_id: loonfs_types::PublicationId::generate(),

        head_seq,

        writer_epoch: loonfs_types::WriterEpoch(1),
        next_run_no: RunNo(1),
        retention_floor_seq: CommitSeq(0),
        runs: vec![MetadataRunRef {
            run_no: RunNo(0),
            run_seq: head_seq,
            tier: RunTier::Base,
            segments,
        }],
        extensions: Default::default(),
    })
    .expect("manifest envelope")
    .into_envelope();
    write_namespace_manifest(store, manifest.payload().clone())
        .await
        .expect("write manifest");
    manifest_number
}
