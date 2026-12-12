//! The turns of a writer session's publication lane: a namespace's
//! publication refuses another namespace's turn and writes, and the
//! session's folds and compaction units publish over each other.

use super::session_folds::{deadline, Writer};
use super::*;
use crate::commit::publish_view::WriterPosition;
use crate::{CompactionBuild, CompactionBuildOutcome, FoldWalOutcome, FoldWriteOutcome};

impl Writer {
    /// Returns the namespace's store components, without a segment cache.
    fn namespace(&self) -> crate::namespace::store::NamespaceStore<&RecordingStore<LocalFsStore>> {
        crate::test_support::namespace_store(&*self.store, &self.namespace_id)
    }

    /// Returns an engine of the session's writer, which writes compaction
    /// units from the session's position.
    fn compaction_engine(&self) -> crate::NamespaceWriterEngine<Arc<RecordingStore<LocalFsStore>>> {
        crate::NamespaceWriterEngine::writer(
            crate::test_support::namespace_store(Arc::clone(&self.store), &self.namespace_id),
            self.context.writer_id.clone(),
        )
    }

    /// Commits one file and folds it at a time, until a compaction unit is
    /// due on the session's newest manifest, and returns the session's
    /// position.
    async fn fold_until_compaction_due(&mut self) -> WriterPosition {
        let engine = self.compaction_engine();
        for index in 0..16 {
            let path = format!("/file-{index}");
            self.commit(&format!("file-{index}"), Vec::new(), &[&path])
                .await;
            let folded = self.engine.fold().await.expect("fold");
            if engine.compaction_due(folded.current.manifest()) {
                return self
                    .engine
                    .load_position_alone()
                    .await
                    .expect("the session's position");
            }
        }
        panic!("sixteen folds should make a compaction unit due");
    }

    /// Builds a compaction unit from `position`, which the run policy makes
    /// due.
    async fn write_unit(&self, position: &WriterPosition) -> CompactionBuild {
        match self
            .compaction_engine()
            .build_compaction_from(position)
            .await
            .expect("build a compaction unit")
        {
            CompactionBuildOutcome::Built { build, .. } => build,
            CompactionBuildOutcome::Ended(outcome) => {
                panic!("a unit is due, but it ended {outcome:?}")
            }
        }
    }

    /// Checks the outputs of `build` with their HEADs.
    async fn verify_unit(&self, build: CompactionBuild) -> crate::VerifiedBuild {
        self.namespace()
            .verify_build(crate::Build::Compaction(build))
            .await
            .expect("head the unit's outputs")
            .expect("the unit's outputs are written")
    }

    /// Installs `verified` in the session's publication lane.
    async fn install_unit(&self, verified: crate::VerifiedBuild) -> crate::InstallTurnOutcome {
        let lane = self.engine.publication_lane();
        let mut guard = lane.lock().await;
        self.namespace()
            .install_in_turn(guard.acquired_turn(), &verified)
            .await
            .expect("install a compaction unit")
            .value
    }

    /// Installs `build` in the session's publication lane.
    async fn publish_unit(&self, build: CompactionBuild) -> CompactionUnitOutcome {
        self.namespace()
            .install_compaction_in_lane(
                build,
                crate::CompactionBuildReport::default(),
                &self.engine.publication_lane(),
            )
            .await
            .expect("install a compaction unit")
    }
}

/// Returns the current manifest of `writer`'s namespace, with the manifest
/// boundary.
async fn current_basis(
    writer: &Writer,
) -> crate::namespace::Held<crate::namespace::control::LoadedManifest> {
    writer
        .namespace()
        .load_current_basis(crate::test_support::observed_now())
        .await
        .expect("the current manifest")
}

/// Checks that a publication refuses a turn of another namespace's lane,
/// here a window change built from that turn's basis, before any request.
#[tokio::test]
#[should_panic(expected = "a publication takes a turn of its own namespace's publication lane")]
async fn a_publication_refuses_a_turn_of_another_namespaces_lane() {
    let mut source = Writer::open_namespace("turn-source").await;
    let other = Writer::open_namespace("turn-other").await;
    source
        .engine
        .load_position_alone()
        .await
        .expect("the source's session claims");
    let basis = current_basis(&source).await;
    let payload = NamespaceManifestPayload {
        retention_window_ms: loonfs_types::RetentionWindow::new(
            2 * crate::limits::GC_GRACE_WINDOW_MS,
        )
        .ok(),
        ..basis.manifest().payload().clone()
    };
    let lane = source.engine.publication_lane();
    let mut guard = lane.lock().await;
    let _ = other
        .namespace()
        .publish_manifest_in_turn(
            guard.acquired_turn(),
            payload,
            crate::manifest::publish::AddedSegments::WrittenUnderClock,
            &deadline(),
        )
        .await;
}

/// Checks that a fold's publication refuses the segments that a fold wrote
/// for another namespace's tail.
#[tokio::test]
#[should_panic(expected = "a fold publishes the segments that it wrote for its own namespace")]
async fn a_fold_publication_refuses_another_namespaces_writes() {
    let mut source = Writer::open_namespace("fold-source").await;
    source.commit("first", Vec::new(), &["/a"]).await;
    let position = source.engine.writer_position().expect("the source's tail");
    let FoldWriteOutcome::Written(writes) = source
        .namespace()
        .write_fold_segments(&position, &deadline())
        .await
        .expect("write the source's fold")
    else {
        panic!("the source's tail has a commit to fold");
    };
    let mut other = Writer::open_namespace("fold-other").await;
    other
        .engine
        .load_position_alone()
        .await
        .expect("the other session claims");
    let lane = other.engine.publication_lane();
    let mut guard = lane.lock().await;
    let _ = other
        .namespace()
        .publish_fold_in_turn(guard.acquired_turn(), writes, &deadline())
        .await;
}

/// Checks that the install of a unit built from another namespace's runs
/// returns `invalid_request` before any request, whatever the result lists,
/// as a result decoded from another process can.
#[tokio::test]
async fn a_compaction_install_refuses_another_namespaces_build() {
    let mut source = Writer::open_namespace("unit-source").await;
    let position = source.fold_until_compaction_due().await;
    let build = source.write_unit(&position).await;
    let other = Writer::open_namespace("unit-other").await;
    other.store.reset();
    let error = other
        .namespace()
        .verify_build(crate::Build::Compaction(build))
        .await
        .expect_err("a build of another namespace");
    assert_eq!(error.code(), crate::ErrorCode::InvalidRequest, "{error:?}");
    assert_eq!(
        loonfs_test_support::stores::request_lines(&other.store.take()),
        Vec::<String>::new()
    );
}

/// Checks that a compaction unit's result that lists no input run, no
/// input segment, or an input run twice can't be built, so no install meets
/// a result with no run to place its output beside, and no lane turn
/// collects a run's descriptors more than once.
#[tokio::test]
async fn a_compaction_build_without_inputs_or_with_a_run_twice_is_an_invalid_request() {
    let mut writer = Writer::open_namespace("no-inputs").await;
    let position = writer.fold_until_compaction_due().await;
    let built = writer.write_unit(&position).await;
    let mut run_twice = built.input_runs.clone();
    run_twice.push(built.input_runs[0]);
    for (input_runs, input_segments) in [
        (Vec::new(), built.input_segments.clone()),
        (built.input_runs.clone(), Vec::new()),
        (run_twice, built.input_segments.clone()),
    ] {
        let error = CompactionBuild::from_parts(
            built.planned_from().clone(),
            built.group,
            built.planned_tier,
            input_runs,
            input_segments,
            Vec::new(),
        )
        .expect_err("a result without inputs");
        assert_eq!(error.code(), crate::ErrorCode::InvalidRequest, "{error:?}");
    }
}

/// Checks that a result whose input segments the manifest that the install
/// publishes over doesn't list with equal descriptors is refused because its
/// inputs are gone: segments that the input runs don't list at all, and the
/// input runs' own segment IDs with another stored checksum. So no input set
/// that a decoded result names reaches the placement of its output.
#[tokio::test]
async fn a_unit_whose_input_segments_differ_from_the_basis_is_refused() {
    let mut writer = Writer::open_namespace("unlisted-inputs").await;
    let position = writer.fold_until_compaction_due().await;
    let built = writer.write_unit(&position).await;
    let mut other_checksum = built.input_segments.clone();
    other_checksum[0].checksum = loonfs_types::Checksum::crc64nvme(b"other bytes");
    for input_segments in [built.output_segments.clone(), other_checksum] {
        let build = CompactionBuild::from_parts(
            built.planned_from().clone(),
            built.group,
            built.planned_tier,
            built.input_runs.clone(),
            input_segments,
            built.output_segments.clone(),
        )
        .expect("a result with inputs");
        let verified = writer.verify_unit(build).await;
        assert_matches!(
            writer.install_unit(verified).await,
            crate::InstallTurnOutcome::Refused(crate::InstallRefusal::InputsGone)
        );
    }
}

/// Checks that a result that planned its output as the group's base is
/// refused in its turn, without a request, when the manifest that the
/// install publishes over lists a run of the group older than every input
/// run, at the head that the result planned from, so no output that dropped
/// a base's rows stands above that run. A displaced session whose manifest
/// still lists runs that a newer manifest's install replaced meets such a
/// result. The result's inputs are the built unit's window without the
/// group's oldest run, which the manifest still lists, and its output is
/// empty, as a base's is when the floor drops every row, so the candidate
/// would pass every other check.
#[tokio::test]
async fn a_unit_planned_as_a_base_above_an_older_run_is_refused() {
    let mut writer = Writer::open_namespace("base-above-older-run").await;
    let position = writer.fold_until_compaction_due().await;
    let built = writer.write_unit(&position).await;
    let current = writer
        .namespace()
        .load_current_manifest()
        .await
        .expect("the manifest that the unit planned from");
    let runs = crate::segment::runs::runs_newest_first(current.payload());
    let above_oldest = match built.planned_tier {
        RunTier::Base => built.input_runs[1..].to_vec(),
        RunTier::Delta => built.input_runs.clone(),
    };
    let input_segments =
        crate::compaction::publication::input_segments(&runs, built.group, &above_oldest)
            .expect("the manifest lists the window's runs");
    let build = CompactionBuild::from_parts(
        built.planned_from().clone(),
        built.group,
        RunTier::Base,
        above_oldest,
        input_segments,
        Vec::new(),
    )
    .expect("a result with inputs");
    let verified = writer.verify_unit(build).await;
    writer.store.reset();
    assert_matches!(
        writer.install_unit(verified).await,
        crate::InstallTurnOutcome::Refused(crate::InstallRefusal::OlderRunBelowBase)
    );
    assert_eq!(
        loonfs_test_support::stores::request_lines(&writer.store.take()),
        Vec::<String>::new()
    );
}

/// Checks that a compaction unit whose input runs a publication of its
/// session replaced before the unit's turn (here a unit of the same group,
/// planned from the same position) publishes nothing, sends no request in
/// its turn, and is refused because its inputs are gone.
#[tokio::test]
async fn a_unit_whose_inputs_moved_before_its_turn_is_refused_without_a_request() {
    let mut writer = Writer::open_namespace("moved-inputs").await;
    let position = writer.fold_until_compaction_due().await;
    let first = writer.write_unit(&position).await;
    let second = writer.write_unit(&position).await;
    let second = writer.verify_unit(second).await;
    assert_matches!(
        writer.publish_unit(first).await,
        CompactionUnitOutcome::Published { .. }
    );
    writer.store.reset();
    assert_matches!(
        writer.install_unit(second).await,
        crate::InstallTurnOutcome::Refused(crate::InstallRefusal::InputsGone)
    );
    assert_eq!(
        loonfs_test_support::stores::request_lines(&writer.store.take()),
        Vec::<String>::new()
    );
}

/// Checks that a compaction unit publishes over a fold that its session
/// published after the unit planned, at the next manifest number, that the
/// unit's manifest keeps the fold's run and head, and that the unit's base
/// stands at the head of the manifest that it planned from, below the fold's.
#[tokio::test]
async fn a_unit_publishes_over_a_fold_of_its_session_and_keeps_the_folds_run() {
    let mut writer = Writer::open_namespace("unit-over-fold").await;
    let position = writer.fold_until_compaction_due().await;
    let planned_head_seq = position.read_basis().basis.manifest().head_seq;
    let build = writer.write_unit(&position).await;
    writer
        .commit("after-plan", Vec::new(), &["/after-plan"])
        .await;
    let folded = writer.engine.fold().await.expect("fold");
    assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
    let fold = folded.current.manifest().payload();
    let fold_run = fold.runs.last().expect("the fold's run").clone();
    let CompactionUnitOutcome::Published { manifest, .. } = writer.publish_unit(build).await else {
        panic!("the unit's inputs are still listed");
    };
    assert_eq!(
        manifest.manifest_no(),
        folded
            .current
            .manifest_no()
            .successor()
            .expect("next number")
    );
    let unit = manifest.manifest().payload();
    assert!(
        unit.runs.contains(&fold_run),
        "the unit's manifest lists the fold's run: {:?}",
        unit.runs
    );
    assert_eq!(
        (unit.head_seq, unit.folded_wal_no),
        (fold.head_seq, fold.folded_wal_no)
    );
    let base = unit
        .runs
        .iter()
        .find(|run| run.run_no == fold.next_run_no)
        .expect("the unit's run");
    assert_eq!((base.tier, base.run_seq), (RunTier::Base, planned_head_seq));
    assert!(planned_head_seq < fold.head_seq);
}

/// Checks that a fold whose segments were written before a compaction unit
/// of its session published publishes over the unit's manifest, at the next
/// manifest number, and lists the unit's runs and then the fold's run.
#[tokio::test]
async fn a_fold_publishes_over_a_unit_of_its_session() {
    let mut writer = Writer::open_namespace("fold-over-unit").await;
    writer.fold_until_compaction_due().await;
    writer
        .commit("before-unit", Vec::new(), &["/before-unit"])
        .await;
    let position = writer
        .engine
        .load_position_alone()
        .await
        .expect("the session's position");
    let build = writer.write_unit(&position).await;
    let FoldWriteOutcome::Written(fold) = writer
        .namespace()
        .write_fold_segments(&position, &deadline())
        .await
        .expect("write the fold")
    else {
        panic!("the tail has a commit to fold");
    };
    let CompactionUnitOutcome::Published { manifest, .. } = writer.publish_unit(build).await else {
        panic!("nothing published since the unit planned");
    };
    let lane = writer.engine.publication_lane();
    let folded = writer
        .namespace()
        .publish_fold_in_turn(lane.lock().await.acquired_turn(), fold, &deadline())
        .await
        .expect("publish the fold");
    assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
    assert_eq!(
        folded.current.manifest_no(),
        manifest.manifest_no().successor().expect("next number")
    );
    let unit = manifest.manifest().payload();
    let runs = &folded.current.manifest().payload().runs;
    assert_eq!(runs[..runs.len() - 1], unit.runs[..]);
    let fold_run = runs.last().expect("the fold's run");
    assert_eq!(
        (fold_run.run_no, fold_run.tier),
        (unit.next_run_no, RunTier::Delta)
    );
}
