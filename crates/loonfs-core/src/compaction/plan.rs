//! Plans one metadata compaction unit: the family group it compacts, the
//! window of runs, and the tier and sequence of the output run.

use crate::segment::index_block_load::segment_object_bytes;
use crate::segment::runs::{
    runs_in_compaction_order, MetadataFamilyGroup, MetadataRunManifest, MetadataRunPolicy,
};
use loonfs_types::format::manifest::{
    MetadataRowFamily, MetadataSegmentRef, NamespaceManifestPayload, RunTier,
};
use loonfs_types::{CommitSeq, MetadataCompactionId, RunNo};
use std::num::NonZeroUsize;

/// The size ratio within which a run joins a compaction window.
///
/// A run joins a size tier when its stored bytes are at most this many times
/// the smallest run already in the tier. At the delta run limit, a run older
/// than the window's two newest runs joins the window when its stored bytes
/// are at most this many times the total of the runs already in the window.
const COMPACTION_SIZE_RATIO: u64 = 4;

/// The immutable plan of one compaction unit.
///
/// Everything about the unit is set here before it starts: which group it
/// rebuilds, which runs it reads, where its output stands, and the retention
/// floor every row is judged against. A unit run again from the same spec
/// against the same durable state produces the same rows, which is what makes
/// a cancelled attempt free to throw away.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MetadataCompactionSpec {
    job_id: MetadataCompactionId,
    group: MetadataFamilyGroup,
    /// A contiguous window of at most the run policy's
    /// `max_input_runs_per_step` runs, in oldest-first order.
    inputs: Vec<RunNo>,
    /// Rows those runs list for the group, from their descriptors. What the
    /// unit reports it is about to read. The rows it writes are fewer by
    /// whatever the floor lets go.
    input_rows: u64,
    placement: CompactionPlacement,
    frozen_floor_seq: CommitSeq,
}

impl MetadataCompactionSpec {
    pub(crate) fn new(
        group: MetadataFamilyGroup,
        inputs: Vec<RunNo>,
        input_rows: u64,
        placement: CompactionPlacement,
        frozen_floor_seq: CommitSeq,
    ) -> Self {
        assert!(!inputs.is_empty(), "a compaction plan must have input");
        Self {
            job_id: MetadataCompactionId::generate(),
            group,
            inputs,
            input_rows,
            placement,
            frozen_floor_seq,
        }
    }

    /// The family group this unit rebuilds.
    pub(crate) fn group(&self) -> MetadataFamilyGroup {
        self.group
    }

    pub(crate) fn job_id(&self) -> &MetadataCompactionId {
        &self.job_id
    }

    /// The families this unit rebuilds, for a caller reporting what it started.
    pub(crate) fn families(&self) -> &'static [MetadataRowFamily] {
        self.group.families()
    }

    /// How many runs the unit reads.
    pub(crate) fn input_runs(&self) -> usize {
        self.inputs.len()
    }

    /// How many rows those runs contain.
    pub(crate) fn input_rows(&self) -> u64 {
        self.input_rows
    }

    pub(crate) fn inputs(&self) -> &[RunNo] {
        &self.inputs
    }

    pub(crate) fn frozen_floor_seq(&self) -> CommitSeq {
        self.frozen_floor_seq
    }

    pub(crate) fn placement(&self) -> CompactionPlacement {
        self.placement
    }
}

/// Plans the compaction unit that a manifest warrants, from its descriptors.
///
/// The plan compacts the window of the family group with the most delta runs,
/// among the groups that have a window to compact. A window has at most eight
/// complete runs, and its sizes come from the manifest's block handles, so
/// planning reads no data.
pub(crate) fn plan_compaction(
    payload: &NamespaceManifestPayload,
    runs: &[MetadataRunManifest],
    run_policy: MetadataRunPolicy,
) -> Option<MetadataCompactionSpec> {
    let group = select_family_group(runs, payload, run_policy)?;
    plan_group(payload, runs, group, run_policy)
}

/// Plans a unit over `group`'s window, if the group has one to compact.
pub(crate) fn plan_group(
    payload: &NamespaceManifestPayload,
    runs: &[MetadataRunManifest],
    group: MetadataFamilyGroup,
    run_policy: MetadataRunPolicy,
) -> Option<MetadataCompactionSpec> {
    let candidates = group_candidates(runs, group);
    let range = select_compaction_window(&candidates, group, run_policy)?;
    let bottom_anchored = range.start == 0;
    let selected = candidates[range]
        .iter()
        .map(|run| (*run).clone())
        .collect::<Vec<_>>();
    Some(MetadataCompactionSpec::new(
        group,
        selected.iter().map(|run| run.run_no).collect(),
        selected
            .iter()
            .flat_map(|run| group_run_descriptors(run, group))
            .map(|descriptor| descriptor.row_count)
            .sum(),
        compaction_placement(
            bottom_anchored,
            selected.iter().map(|run| run.run_seq),
            payload.head_seq,
        ),
        payload.retention_floor_seq,
    ))
}

/// Determines a compaction's output level, sequence, and retention behavior.
///
/// A compaction that includes the group's oldest run writes a base-tier run at the
/// manifest head. Its input includes the previous base run and all older rows
/// needed by retention rules, so it may remove rows below the retention floor.
/// Replacing the previous base leaves the group with at most one base run.
///
/// A compaction that starts above the base writes a delta-tier run and preserves
/// every input row. The output uses its newest input sequence so it remains in
/// the same position relative to runs outside the selected window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompactionPlacement {
    /// The window includes the group's oldest run. The output is the base run,
    /// and retention may remove related row pairs because both the older row
    /// and its newer cancellation row are included (format spec,
    /// "Retention and compaction").
    Base { output_seq: CommitSeq },
    /// The window started above the group's oldest run. The output is a delta
    /// run at the newest input's sequence, and nothing is dropped.
    Delta { output_seq: CommitSeq },
}

impl CompactionPlacement {
    pub(super) fn output_seq(self) -> CommitSeq {
        match self {
            Self::Base { output_seq } | Self::Delta { output_seq } => output_seq,
        }
    }

    pub(super) fn output_tier(self) -> RunTier {
        match self {
            Self::Base { .. } => RunTier::Base,
            Self::Delta { .. } => RunTier::Delta,
        }
    }

    pub(super) fn may_drop_rows_below_the_retention_floor(self) -> bool {
        matches!(self, Self::Base { .. })
    }
}

/// Where the output of the selected window stands, from whether the window
/// includes the group's oldest run, the sequences of the window's runs, and
/// the head of the manifest that the unit planned from.
fn compaction_placement(
    bottom_anchored: bool,
    input_seqs: impl Iterator<Item = CommitSeq>,
    planned_head_seq: CommitSeq,
) -> CompactionPlacement {
    if bottom_anchored {
        return CompactionPlacement::Base {
            output_seq: planned_head_seq,
        };
    }
    CompactionPlacement::Delta {
        output_seq: input_seqs
            .max()
            .expect("a delta compaction window should hold at least one run"),
    }
}

/// Returns where the output of a unit over `inputs`, a window of `group`'s
/// runs that `runs` lists, stands among `runs`, the runs of the manifest that
/// an install publishes over.
///
/// The output is the group's base at `planned_head_seq`, the head of the
/// manifest that the unit planned from, when the window includes the group's
/// oldest run in `runs`, and otherwise a delta at the newest input's
/// sequence.
pub(crate) fn installed_placement(
    runs: &[MetadataRunManifest],
    group: MetadataFamilyGroup,
    inputs: &[RunNo],
    planned_head_seq: CommitSeq,
) -> CompactionPlacement {
    let candidates = group_candidates(runs, group);
    let bottom_anchored = candidates
        .first()
        .is_some_and(|oldest| inputs.contains(&oldest.run_no));
    compaction_placement(
        bottom_anchored,
        candidates
            .iter()
            .filter(|run| inputs.contains(&run.run_no))
            .map(|run| run.run_seq),
        planned_head_seq,
    )
}

fn group_candidates(
    runs: &[MetadataRunManifest],
    group: MetadataFamilyGroup,
) -> Vec<&MetadataRunManifest> {
    runs_in_compaction_order(
        runs.iter()
            .filter(|run| run_has_group_rows(run, group))
            .collect(),
    )
}

/// Returns the runs a size tier needs before it's compacted. A compaction above the
/// group's oldest run needs at least two runs (format spec, "Compaction
/// windows"), so a minimum of one acts as two.
fn effective_min_compaction_runs(run_policy: MetadataRunPolicy) -> usize {
    run_policy.min_compaction_runs.get().max(2)
}

/// Selects the contiguous window of `candidates`, which are in compaction order,
/// that a unit compacts for `group`, or `None` when the group has nothing due.
/// Sizes come from the manifest's block handles, so planning needs no data
/// reads.
fn select_compaction_window(
    candidates: &[&MetadataRunManifest],
    group: MetadataFamilyGroup,
    run_policy: MetadataRunPolicy,
) -> Option<std::ops::Range<usize>> {
    let max_runs = run_policy.max_input_runs_per_step.get();
    let stored_bytes = candidates
        .iter()
        .map(|run| {
            group_run_descriptors(run, group)
                .map(segment_object_bytes)
                .sum::<u64>()
        })
        .collect::<Vec<_>>();
    let min_runs = effective_min_compaction_runs(run_policy);
    let window = tiered_window(&stored_bytes, min_runs, max_runs).or_else(|| {
        capped_window(
            candidates,
            &stored_bytes,
            run_policy.max_delta_runs,
            max_runs,
        )
    })?;
    window_is_valid(candidates, &window).then_some(window)
}

/// Returns the newest size tier that has at least `min_runs` runs.
///
/// A tier starts at one run and grows toward older runs while the next older
/// run's stored bytes are at most [`COMPACTION_SIZE_RATIO`] times the smallest
/// run already in it, so the largest tier the ratio allows is compacted. A tier
/// longer than `max_runs` compacts its oldest runs, and the newer ones wait for
/// the next unit. `stored_bytes` lists the runs in compaction order, oldest first.
fn tiered_window(
    stored_bytes: &[u64],
    min_runs: usize,
    max_runs: usize,
) -> Option<std::ops::Range<usize>> {
    (1..=stored_bytes.len()).rev().find_map(|end| {
        let mut start = end - 1;
        let mut smallest = stored_bytes[start];
        while start > 0 && stored_bytes[start - 1] <= smallest.saturating_mul(COMPACTION_SIZE_RATIO)
        {
            start -= 1;
            smallest = smallest.min(stored_bytes[start]);
        }
        (end - start >= min_runs).then(|| start..end.min(start.saturating_add(max_runs)))
    })
}

/// Returns the window a group compacts once the group has `max_delta_runs`
/// delta runs and no size tier is ready, so the number of runs a read checks
/// stays bounded.
///
/// The window starts with the two newest runs, because compacting one run
/// wouldn't reduce the group's run count. It grows toward older runs while
/// the next older run's stored bytes are at most [`COMPACTION_SIZE_RATIO`]
/// times the total stored bytes of the runs already in it, up to `max_runs`.
/// `stored_bytes` lists the runs in compaction order, oldest first.
fn capped_window(
    candidates: &[&MetadataRunManifest],
    stored_bytes: &[u64],
    max_delta_runs: NonZeroUsize,
    max_runs: usize,
) -> Option<std::ops::Range<usize>> {
    let delta_runs = candidates
        .iter()
        .filter(|run| run.tier == RunTier::Delta)
        .count();
    if delta_runs < max_delta_runs.get() {
        return None;
    }
    let end = stored_bytes.len();
    let mut start = end - 1;
    let mut window_bytes = stored_bytes[start];
    while start > 0
        && end - start < max_runs
        && (end - start == 1
            || stored_bytes[start - 1] <= window_bytes.saturating_mul(COMPACTION_SIZE_RATIO))
    {
        start -= 1;
        window_bytes = window_bytes.saturating_add(stored_bytes[start]);
    }
    Some(start..end)
}

/// Checks that a window compacts at least two runs, or promotes the group's
/// oldest run from a delta to the base. A one-run compaction of anything else
/// would rewrite the run without changing the group.
fn window_is_valid(candidates: &[&MetadataRunManifest], window: &std::ops::Range<usize>) -> bool {
    match window.len() {
        0 => false,
        1 => window.start == 0 && candidates[0].tier == RunTier::Delta,
        _ => true,
    }
}

fn run_has_group_rows(run: &MetadataRunManifest, group: MetadataFamilyGroup) -> bool {
    group_run_descriptors(run, group).next().is_some()
}

pub(crate) fn group_run_descriptors(
    run: &MetadataRunManifest,
    group: MetadataFamilyGroup,
) -> impl Iterator<Item = &MetadataSegmentRef> {
    run.segments
        .iter()
        .filter(move |family_segments| group.families().contains(&family_segments.family))
        .flat_map(|family_segments| &family_segments.segments)
}

pub(crate) fn select_family_group(
    runs: &[MetadataRunManifest],
    payload: &NamespaceManifestPayload,
    run_policy: MetadataRunPolicy,
) -> Option<MetadataFamilyGroup> {
    ranked_family_groups(payload).into_iter().find(|group| {
        select_compaction_window(&group_candidates(runs, *group), *group, run_policy).is_some()
    })
}

/// Returns the groups that have delta rows, the group with the most delta
/// runs first, and groups with the same number of delta runs in the group
/// order.
///
/// Each fold adds one delta run that has rows of every group the fold
/// writes, so a group's count of delta runs shows how many folds its
/// compaction is behind. A group whose folds write few rows can be as far
/// behind as a group whose folds write many, and a ranking by rows would
/// serve the group with few rows only when no group with more rows had a
/// window due.
pub(super) fn ranked_family_groups(payload: &NamespaceManifestPayload) -> Vec<MetadataFamilyGroup> {
    let mut ranked = MetadataFamilyGroup::ALL
        .into_iter()
        .map(|group| (group_delta_runs(payload, group), group))
        .filter(|(runs, _)| *runs > 0)
        .collect::<Vec<_>>();
    ranked.sort_by(|(left_runs, left), (right_runs, right)| {
        right_runs.cmp(left_runs).then_with(|| left.cmp(right))
    });
    ranked.into_iter().map(|(_, group)| group).collect()
}

/// Counts the delta runs that have rows of `group`.
fn group_delta_runs(payload: &NamespaceManifestPayload, group: MetadataFamilyGroup) -> usize {
    payload
        .runs
        .iter()
        .filter(|run| run.tier == RunTier::Delta)
        .filter(|run| {
            run.segments.iter().any(|descriptor| {
                group.families().contains(&descriptor.family) && descriptor.row_count > 0
            })
        })
        .count()
}

#[cfg(test)]
mod planning_tests {
    use super::*;
    use crate::segment::runs::runs_newest_first;
    use loonfs_types::format::manifest::{decode_namespace_manifest_json, MetadataRowFamily};
    use loonfs_types::RunNo;
    use std::num::NonZeroUsize;
    use std::ops::Range;

    const MIB: u64 = 1024 * 1024;

    /// A manifest whose only group, the inodes, has one run of each size in
    /// MiB, in compaction order: a base, then delta runs from oldest to newest.
    ///
    /// The planner only reads descriptors, so the runs share the fixture's
    /// descriptor and differ only in the stored length its index block
    /// implies. That exercises GiB-scale layouts without allocating their
    /// data.
    fn manifest(sizes_mib: &[u64]) -> NamespaceManifestPayload {
        let mut payload = fixture_payload();
        let mut template = payload.runs[0].clone();
        template
            .segments
            .retain(|segment| segment.family == MetadataRowFamily::Inodes);
        payload.runs = sizes_mib
            .iter()
            .enumerate()
            .map(|(index, size_mib)| {
                let mut run = template.clone();
                run.run_no = RunNo(index as u64);
                run.run_seq = CommitSeq(index as u64);
                run.tier = if index == 0 {
                    RunTier::Base
                } else {
                    RunTier::Delta
                };
                let index_block = &mut run.segments[0].index_block;
                index_block.offset = size_mib * MIB - u64::from(index_block.stored_bytes);
                run
            })
            .collect();
        payload.head_seq = CommitSeq(sizes_mib.len() as u64);
        payload.next_run_no = RunNo(sizes_mib.len() as u64);
        payload
    }

    /// The golden manifest fixture, whose one delta run has segments of the
    /// inodes and the content layouts.
    fn fixture_payload() -> NamespaceManifestPayload {
        let document = include_bytes!("../../../loonfs-types/tests/golden/manifest.v1.json");
        let stored = zstd::stream::encode_all(&document[..], 0).expect("compress fixture");
        let fixture = decode_namespace_manifest_json(&stored).expect("manifest fixture");
        fixture.payload().clone()
    }

    /// A manifest whose runs, in compaction order, have the rows that
    /// `runs` lists for each family, a base first and then delta runs.
    fn manifest_with_rows(runs: &[&[(MetadataRowFamily, u64)]]) -> NamespaceManifestPayload {
        let mut payload = fixture_payload();
        let template = payload.runs[0].clone();
        payload.runs = runs
            .iter()
            .enumerate()
            .map(|(index, rows)| {
                let mut run = template.clone();
                run.run_no = RunNo(index as u64);
                run.run_seq = CommitSeq(index as u64);
                run.tier = if index == 0 {
                    RunTier::Base
                } else {
                    RunTier::Delta
                };
                run.segments
                    .retain(|segment| rows.iter().any(|(family, _)| *family == segment.family));
                for segment in &mut run.segments {
                    segment.row_count = rows
                        .iter()
                        .find(|(family, _)| *family == segment.family)
                        .map(|(_, row_count)| *row_count)
                        .expect("the segment's family has rows");
                }
                run
            })
            .collect();
        payload.head_seq = CommitSeq(runs.len() as u64);
        payload.next_run_no = RunNo(runs.len() as u64);
        payload
    }

    /// Checks that the planner serves the group with the most delta runs
    /// first: the content layouts, with two delta runs of one row each, come
    /// before the inodes, with one delta run of 600 rows. With one delta run
    /// each, the groups keep the group order, even though the content
    /// layouts, the later group, have more rows.
    #[test]
    fn the_group_with_the_most_delta_runs_is_selected_before_the_group_with_the_most_rows() {
        const BASE: &[(MetadataRowFamily, u64)] = &[
            (MetadataRowFamily::Inodes, 6),
            (MetadataRowFamily::ContentLayouts, 1),
        ];
        const BOTH: &[(MetadataRowFamily, u64)] = &[
            (MetadataRowFamily::Inodes, 600),
            (MetadataRowFamily::ContentLayouts, 1),
        ];
        const LAYOUTS: &[(MetadataRowFamily, u64)] = &[(MetadataRowFamily::ContentLayouts, 1)];
        const MORE_LAYOUTS: &[(MetadataRowFamily, u64)] = &[
            (MetadataRowFamily::Inodes, 1),
            (MetadataRowFamily::ContentLayouts, 600),
        ];
        // Every group with a delta run has a window at this limit, so the
        // selection follows the ranking.
        let at_the_limit = MetadataRunPolicy {
            max_delta_runs: NonZeroUsize::MIN,
            ..MetadataRunPolicy::default()
        };
        for (runs, expected) in [
            (
                &[BASE, BOTH, LAYOUTS][..],
                [
                    MetadataFamilyGroup::ContentLayouts,
                    MetadataFamilyGroup::Inodes,
                ],
            ),
            (
                &[BASE, MORE_LAYOUTS][..],
                [
                    MetadataFamilyGroup::Inodes,
                    MetadataFamilyGroup::ContentLayouts,
                ],
            ),
        ] {
            let payload = manifest_with_rows(runs);
            assert_eq!(ranked_family_groups(&payload), expected);
            assert_eq!(
                select_family_group(&runs_newest_first(&payload), &payload, at_the_limit),
                Some(expected[0])
            );
        }
    }

    /// The positions, in compaction order, of the runs the planner compacts.
    fn planned(
        payload: &NamespaceManifestPayload,
        policy: MetadataRunPolicy,
    ) -> Option<Range<u64>> {
        let spec = plan_compaction(payload, &runs_newest_first(payload), policy)?;
        let inputs = spec.inputs();
        let window = inputs[0].0..inputs[inputs.len() - 1].0 + 1;
        assert_eq!(
            inputs,
            window.clone().map(RunNo).collect::<Vec<_>>(),
            "a window is contiguous"
        );
        Some(window)
    }

    fn tiered(sizes_mib: &[u64]) -> Option<Range<u64>> {
        planned(&manifest(sizes_mib), MetadataRunPolicy::default())
    }

    fn min_compaction_runs() -> usize {
        MetadataRunPolicy::default().min_compaction_runs.get()
    }

    fn max_input_runs() -> usize {
        MetadataRunPolicy::default().max_input_runs_per_step.get()
    }

    #[test]
    fn a_lone_delta_is_promoted_at_the_delta_run_limit_but_a_lone_base_is_not() {
        let at_the_limit = MetadataRunPolicy {
            max_delta_runs: NonZeroUsize::MIN,
            ..MetadataRunPolicy::default()
        };
        for (tier, policy, expected) in [
            (RunTier::Delta, MetadataRunPolicy::default(), None),
            (RunTier::Delta, at_the_limit, Some(0..1)),
            (RunTier::Base, at_the_limit, None),
        ] {
            let mut payload = manifest(&[1024]);
            payload.runs[0].tier = tier;
            assert_eq!(planned(&payload, policy), expected, "{tier:?}");
        }
    }

    #[test]
    fn a_tier_is_due_at_min_compaction_runs_and_not_one_run_earlier() {
        let tier = min_compaction_runs();
        // Similar runs, the base among them.
        assert_eq!(tiered(&vec![1; tier - 1]), None);
        assert_eq!(tiered(&vec![1; tier]), Some(0..tier as u64));
        // Similar delta runs above a base too large to join them.
        let mut sizes = vec![1024];
        sizes.extend(vec![1; tier - 1]);
        assert_eq!(tiered(&sizes), None);
        sizes.push(1);
        assert_eq!(tiered(&sizes), Some(1..1 + tier as u64));
    }

    #[test]
    fn the_planner_compacts_the_largest_tier_the_ratio_allows() {
        let tier = min_compaction_runs() as u64;
        // Every delta run, not just the first `tier` of them.
        assert_eq!(tiered(&[1024, 1, 1, 1, 1, 1, 1]), Some(1..7));
        // The base joins when it is at most four times the smallest run.
        assert_eq!(tiered(&[4, 1, 1, 1, 1, 1]), Some(0..6));
        assert_eq!(tiered(&[5, 1, 1, 1, 1, 1]), Some(1..6));
        // A tier stops at a run more than four times its smallest run, so a
        // large delta waits for runs of its own size, like a large base.
        assert_eq!(tiered(&[4096, 256, 1, 1, 1, 1]), Some(2..6));
        assert_eq!(tiered(&[4096, 256, 64, 64, 64]), Some(1..5));
        assert_eq!(tiered(&[1024, 255, 255, 255, 255]), Some(1..5));
        assert_eq!(tiered(&[1024, 256, 256, 256, 256]), Some(0..5));
        // A small newest run doesn't keep an older tier from being compacted.
        assert_eq!(tiered(&[1024, 16, 16, 16, 16, 1]), Some(1..1 + tier));
    }

    #[test]
    fn a_group_at_the_delta_run_limit_compacts_its_newest_runs_when_no_tier_is_ready() {
        let policy = MetadataRunPolicy::default();
        let limit = policy.max_delta_runs.get();
        // Each run is five times the next newer one, so no two runs form a tier.
        let sizes = (0..=u32::try_from(limit).expect("the test limit fits a u32"))
            .rev()
            .map(|power| 5_u64.pow(power))
            .collect::<Vec<_>>();
        assert_eq!(tiered(&sizes[1..]), None, "one delta run below the limit");
        // The window starts with the two newest runs, 1 and 5 MiB, and the
        // next older run is more than four times their total.
        let runs = sizes.len() as u64;
        assert_eq!(tiered(&sizes), Some(runs - 2..runs));
    }

    /// The window the planner compacts for a group at the delta run limit, with
    /// a tier minimum above the group's run count so that no size tier is due.
    fn capped(sizes_mib: &[u64]) -> Option<Range<u64>> {
        let policy = MetadataRunPolicy {
            max_delta_runs: NonZeroUsize::new(sizes_mib.len() - 1)
                .expect("the group should have a delta run"),
            min_compaction_runs: NonZeroUsize::new(sizes_mib.len() + 1)
                .expect("a run count plus one is nonzero"),
            ..MetadataRunPolicy::default()
        };
        planned(&manifest(sizes_mib), policy)
    }

    #[test]
    fn a_capped_window_takes_the_two_newest_runs_and_each_older_run_within_the_ratio() {
        for (sizes, expected) in [
            // An earlier output more than four times the small runs above it
            // stays out of their compaction.
            (vec![50_000, 12_000, 8, 8, 8], 2..5),
            // The two newest runs are compacted whatever their sizes, so the output
            // joins one small run.
            (vec![50_000, 12_000, 8], 1..3),
            // After the two newest runs, the window keeps growing while the
            // next older run is within four times their total: 40 is at most
            // four times 31.
            (vec![50_000, 40, 30, 1], 1..4),
            // Each delta run below the two newest is at most four times the
            // total of the runs above it (16, 24, 48, and 144), and the base
            // is more than four times 444.
            (vec![50_000, 300, 96, 24, 8, 8, 8], 1..7),
            // 600 is more than four times 144, so the window stops above it.
            (vec![50_000, 600, 96, 24, 8, 8, 8], 2..7),
        ] {
            assert_eq!(capped(&sizes), Some(expected), "{sizes:?}");
        }
        // The window keeps its newest runs when more are within the ratio
        // than one unit compacts.
        let fan_in = max_input_runs() as u64;
        let mut sizes = vec![50_000];
        sizes.extend([1; 10]);
        assert_eq!(capped(&sizes), Some(11 - fan_in..11));
    }

    #[test]
    fn a_backlog_is_compacted_in_contiguous_windows_with_bounded_fan_in() {
        let fan_in = max_input_runs() as u64;
        assert_eq!(tiered(&[1; 100]), Some(0..fan_in));
        let mut sizes = vec![4096];
        sizes.extend([1; 100]);
        assert_eq!(tiered(&sizes), Some(1..1 + fan_in));
    }

    /// What a sequence of folds did to a group, from [`fold_and_compact`].
    struct FoldOutcome {
        /// The largest total size of the group's runs after a fold and the
        /// compactions that it made due.
        peak_stored: u64,
        /// The folds, counted from one, after which a compaction included
        /// the base.
        base_compaction_folds: Vec<usize>,
    }

    /// Replaces the runs of `window` in `sizes`, a group's run sizes in
    /// compaction order, with the output of a compaction of them, and returns
    /// whether the compaction included the base.
    ///
    /// A delta-only compaction keeps every row, so its output is the
    /// window's total. A base compaction drops the rows that the retention
    /// floor lets go, which `live` stands for: the output is at most `live`,
    /// the size of the rows that every retained view needs.
    fn compact(sizes: &mut Vec<u64>, window: Range<u64>, live: u64) -> bool {
        let window = usize::try_from(window.start).expect("a run position fits a usize")
            ..usize::try_from(window.end).expect("a run position fits a usize");
        let base = window.start == 0;
        let total = sizes[window.clone()].iter().sum::<u64>();
        sizes.splice(window, [if base { total.min(live) } else { total }]);
        base
    }

    /// Adds a delta run of each size in `folds` to `sizes`, a group's run
    /// sizes in compaction order, and after each one runs the compactions
    /// that the default policy makes due until none is.
    fn fold_and_compact(
        sizes: &mut Vec<u64>,
        live: u64,
        folds: impl IntoIterator<Item = u64>,
    ) -> FoldOutcome {
        let mut outcome = FoldOutcome {
            peak_stored: 0,
            base_compaction_folds: Vec::new(),
        };
        for (fold, size) in (1..).zip(folds) {
            sizes.push(size);
            while let Some(window) = planned(&manifest(sizes), MetadataRunPolicy::default()) {
                if compact(sizes, window, live) {
                    outcome.base_compaction_folds.push(fold);
                }
            }
            outcome.peak_stored = outcome.peak_stored.max(sizes.iter().sum());
        }
        outcome
    }

    /// Checks that a group that starts empty and receives equal folds keeps
    /// compacting its base, so the group stays within twice the size that
    /// a base compaction keeps (the measured peak is 1.27 times), and the
    /// last base compaction is among the last 256 folds (they run about
    /// every 70 folds).
    #[test]
    fn a_group_that_receives_equal_folds_keeps_compacting_its_base() {
        let (live, folds) = (256, 4_000);
        let outcome = fold_and_compact(&mut Vec::new(), live, std::iter::repeat_n(1, folds));
        assert!(outcome.peak_stored <= 2 * live, "{}", outcome.peak_stored);
        let last = outcome.base_compaction_folds.last();
        assert!(
            last.is_some_and(|last| *last > folds - 256),
            "{:?}",
            outcome.base_compaction_folds
        );
    }

    /// Checks that a group whose oldest delta run has grown far past its base,
    /// as steady folds leave it with a delta run limit as large as the
    /// compaction limit, compacts its base once newer folds build up, and
    /// keeps compacting it after that. The first base compaction is at fold
    /// 3,427 and the later ones are about 260 folds apart.
    #[test]
    fn a_group_with_a_large_delta_above_a_small_base_compacts_its_base() {
        let mut sizes = vec![46, 41_398, 7_223, 1_261, 60, 10, 1, 1];
        let outcome = fold_and_compact(&mut sizes, 1_000, std::iter::repeat_n(1, 5_000));
        let folds = &outcome.base_compaction_folds;
        assert!(
            folds.first().is_some_and(|first| *first <= 4_500),
            "{folds:?}"
        );
        assert!(folds.last().is_some_and(|last| *last > 4_500), "{folds:?}");
    }
}
