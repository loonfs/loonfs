//! Grep index reorganization: bounded rewrites of a window of index runs,
//! picked by size, into one run.
//!
//! Reorganization picks its windows by the rule of metadata compaction
//! ([Compaction windows](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#102-compaction-windows)),
//! over the runs ordered by size, so the cost of a reorganization follows
//! the size of the runs that it merges and not the size of the index.

use super::index_rows::IndexRows;
use super::pruning::{first_step_filters, re_reference_check_fails, RetainedReferences};
use super::tables::{
    decide_output_table, read_translations, run_filter, table_ordinal, TableReader, Translation,
};
use super::{GramIndexBuildPolicy, GrepReorganizeOutcome, GrepSteps};
use crate::codec::{lookup, IndexRow, TextRow};
use crate::entry::{
    GrepEntry, GrepReorganizeState, INDEX_GRAMS_BASE_LEVEL, INDEX_GRAMS_DELTA_LEVEL,
};
use crate::reads::NamespaceReads;
use crate::segments::{GrepSegments, RunWriter};
use crate::{GrepError, Result};
use loonfs::engine::{
    refill_iterators, select_next_iterator, SegmentBlockLoader, SegmentRowIterator,
};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::lookup_keys::after_row_key;
use loonfs_types::format::manifest::{ExtensionRunRef, ExtensionSegmentRef};
use loonfs_types::format::segment_blocks::{
    DecodedDataBlock, SegmentIndexEntry, DEFAULT_MAX_COMPACTION_INPUT_BYTES,
    DEFAULT_MAX_COMPACTION_INPUT_RUNS,
};
use loonfs_types::{ExtensionSegmentId, RunNo};
use std::cmp::Reverse;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;

/// The size ratio within which a run joins a reorganization window.
///
/// A run joins a size tier when its stored bytes are at most this many times
/// the smallest run already in the tier. At the run limit, a run before the
/// window's last two runs joins the window when its stored bytes are at most
/// this many times the total of the runs already in the window.
const REORGANIZE_SIZE_RATIO: u64 = 4;

/// The reorganization one step continues or starts, or the run count of an
/// entry that needs none.
enum ReorganizePlan {
    Continue(GrepReorganizeState),
    /// A new reorganization, whose run number the step takes from the
    /// entry.
    Start(GrepReorganizeState),
    NotNeeded {
        runs: usize,
    },
}

impl<S: ObjectStore + Clone> GrepSteps<'_, S> {
    /// Runs one partitioned reorganize step, from the entry that the run's
    /// earlier steps left pending.
    ///
    /// A step that has runs to reorganize waits for a step permit before it reads
    /// index segments, and keeps it until it writes its output. A step with
    /// nothing to reorganize takes no permit. The step ends by publishing the
    /// run's pending change when it's due. A step that finds a segment of
    /// the pending entry missing from the store returns `manifest_replaced`,
    /// `index_corrupt`, or, for the run's own unpublished output,
    /// [`GrepError::UnpublishedSegmentMissing`](crate::GrepError::UnpublishedSegmentMissing),
    /// as [`GrepSteps`] describes.
    ///
    /// Each step translates the inputs' posting ordinals to the output run's
    /// ordinals, through one read of the input runs' value tables beside
    /// the output run's, a block of each at a time, so it keeps four bytes
    /// for each input value. The first step decides the output run's table
    /// and writes it as it decides it.
    ///
    /// A reorganization into the base level drops the content values and the
    /// `content_revisions` rows that no retained revision refers to. Its
    /// first step scans the namespace's revisions once and writes the
    /// revision filter in the output run, and its last step abandons the
    /// reorganization when a commit since the filters' sequence brings back
    /// a value that it drops.
    pub async fn reorganize_step(
        &mut self,
        policy: GramIndexBuildPolicy,
    ) -> Result<GrepReorganizeOutcome> {
        // The step's future is boxed as a `Send` future. Without the box,
        // the step's nested reads go deeper than the compiler's recursion
        // limit when the compiler lays out a future that awaits the step
        // (such as a builder's run) or checks that a host's index call is
        // `Send`.
        let step: Pin<Box<dyn Future<Output = Result<GrepReorganizeOutcome>> + Send + '_>> =
            Box::pin(self.run_reorganize_step(policy));
        let result = step.await;
        self.classify_index_result(result).await
    }

    async fn run_reorganize_step(
        &mut self,
        policy: GramIndexBuildPolicy,
    ) -> Result<GrepReorganizeOutcome> {
        let pending = self.pending().await?;
        let Some(entry) = pending.enabled_entry().cloned() else {
            return Ok(GrepReorganizeOutcome::NotEnabled);
        };
        let mut reorganize = match plan_reorganize(&entry, policy) {
            ReorganizePlan::Continue(reorganize) => reorganize,
            ReorganizePlan::Start(start) => GrepReorganizeState {
                output_run_no: entry.next_run_no()?,
                ..start
            },
            ReorganizePlan::NotNeeded { runs } => {
                return self
                    .finish_step(
                        GrepReorganizeOutcome::NotNeeded { runs },
                        GrepReorganizeOutcome::Refused,
                    )
                    .await
            }
        };
        let input_runs = input_runs(&entry, &reorganize);
        let _permit = self.worker.step_budget.permit().await;
        let segments = GrepSegments {
            store: &self.worker.store,
            namespace_id: &self.namespace_id,
            block_cache: Some(&self.worker.blocks),
        };
        let reads = self.worker.reads(&self.namespace_id);
        let (translations, filters, mut new_segments) = step_tables(
            &segments,
            &reads,
            &entry,
            &mut reorganize,
            &input_runs,
            policy.max_rows_per_segment,
        )
        .await?;
        let combined = segments
            .combine_range(
                &input_runs,
                &reorganize.cursor_row_key,
                policy.max_decoded_input_rows_per_step.get(),
                &CombineTables {
                    translations: &translations,
                    revisions: filters.as_ref(),
                },
            )
            .await?;
        let completed = combined.exhausted;
        if completed
            && re_reference_check_fails(&reads, &reorganize, &segments, &translations).await?
        {
            self.abandon_reorganization(&entry).await?;
            return self
                .finish_step(
                    GrepReorganizeOutcome::Abandoned,
                    GrepReorganizeOutcome::Refused,
                )
                .await;
        }
        new_segments.extend(
            segments
                .write_run(combined.rows.into_rows(), policy.max_rows_per_segment)
                .await?,
        );
        let segments_written = new_segments.len() as u64;
        reorganize.output_segment_ids.extend(
            new_segments
                .iter()
                .map(|segment| segment.segment_id.clone()),
        );
        let mut runs = entry.runs().to_vec();
        match runs
            .iter_mut()
            .find(|run| run.run_no == reorganize.output_run_no)
        {
            Some(output) => output.segments.extend(new_segments),
            None if new_segments.is_empty() => {}
            None => runs.push(ExtensionRunRef {
                run_no: reorganize.output_run_no,
                level: reorganize.output_level,
                segments: new_segments,
            }),
        }
        let reorganize = if completed {
            let input_ids: BTreeSet<&ExtensionSegmentId> =
                reorganize.input_segment_ids.iter().collect();
            without_segments(&mut runs, &input_ids);
            None
        } else {
            reorganize.cursor_row_key = combined.next_cursor;
            Some(reorganize)
        };
        self.pending().await?.set_entry(
            GrepEntry::new(entry.status().clone(), reorganize, runs)
                .expect("a reorganize step should keep a valid entry valid"),
        );
        self.finish_step(
            GrepReorganizeOutcome::UnitWritten {
                combined_rows: combined.rows_read,
                segments_written,
                completed,
            },
            GrepReorganizeOutcome::Refused,
        )
        .await
    }

    /// Drops the reorganization from the pending entry, with the outputs that
    /// its earlier steps listed. The inputs stay listed, so no value that the
    /// reorganization would drop leaves the index, and the outputs are left
    /// to the collector.
    async fn abandon_reorganization(&mut self, entry: &GrepEntry) -> Result<()> {
        let Some(reorganize) = entry.reorganization() else {
            return Ok(());
        };
        let outputs: BTreeSet<&ExtensionSegmentId> = reorganize.output_segment_ids.iter().collect();
        let mut runs = entry.runs().to_vec();
        without_segments(&mut runs, &outputs);
        self.pending().await?.set_entry(
            GrepEntry::new(entry.status().clone(), None, runs)
                .expect("dropping a reorganization should keep a valid entry valid"),
        );
        Ok(())
    }
}

/// Returns the posting translations and revision filters that one reorganize
/// step merges with, and the segments that the step writes for them.
///
/// The first step decides the output run's value table, and for a base
/// reorganization its revision filter. A later step reads the translations
/// and the filter back from the outputs that the first step wrote, and
/// writes no segments.
async fn step_tables<S: ObjectStore>(
    segments: &GrepSegments<'_, S>,
    reads: &NamespaceReads,
    entry: &GrepEntry,
    reorganize: &mut GrepReorganizeState,
    input_runs: &BTreeMap<RunNo, Vec<ExtensionSegmentRef>>,
    max_rows_per_segment: NonZeroUsize,
) -> Result<(
    BTreeMap<RunNo, Translation>,
    Option<RetainedReferences>,
    Vec<ExtensionSegmentRef>,
)> {
    let inputs: Vec<ExtensionSegmentRef> = input_runs.values().flatten().cloned().collect();
    let base = reorganize.output_level == INDEX_GRAMS_BASE_LEVEL;
    let first_step = reorganize.cursor_row_key.is_empty();
    if first_step {
        let filters = if base {
            Some(first_step_filters(reads, reorganize, &inputs).await?)
        } else {
            None
        };
        // The first step writes the output run's filter and value table
        // in segments of their own as it decides them, so it keeps
        // neither table.
        let mut writer = RunWriter::new(segments, max_rows_per_segment);
        for row in filters
            .as_ref()
            .map(RetainedReferences::filter_rows)
            .unwrap_or_default()
        {
            writer.push(&row).await?;
        }
        let translations =
            decide_output_table(segments, input_runs, filters.as_ref(), &mut writer).await?;
        let new_segments = writer.finish().await?;
        Ok((translations, filters, new_segments))
    } else {
        let outputs: Vec<ExtensionSegmentRef> = entry
            .segments()
            .filter(|segment| reorganize.output_segment_ids.contains(&segment.segment_id))
            .cloned()
            .collect();
        let translations =
            read_translations(segments, input_runs, reorganize.output_run_no, &outputs).await?;
        let filters = if base {
            let revisions =
                run_filter(segments, &outputs)
                    .await?
                    .ok_or_else(|| GrepError::IndexCorrupt {
                        message: format!(
                            "the outputs of grep reorganization run {} have no revision filter",
                            reorganize.output_run_no
                        ),
                    })?;
            Some(RetainedReferences::written(revisions))
        } else {
            None
        };
        Ok((translations, filters, Vec::new()))
    }
}

/// Returns whether the next step over `entry` is a reorganize step, which
/// it is when the entry records a reorganization or a window of its runs is
/// due under `policy`.
pub(super) fn reorganize_due(entry: &GrepEntry, policy: GramIndexBuildPolicy) -> bool {
    !matches!(
        plan_reorganize(entry, policy),
        ReorganizePlan::NotNeeded { .. }
    )
}

/// Continues the reorganization that `entry` records, or starts one over the
/// window of runs that is due.
///
/// A window that includes the first run of the reorganization order, the
/// largest run, prunes and writes a base-level run. Any other window writes a
/// delta-level run, whatever the levels of its inputs, because a
/// reorganization that doesn't prune unions its inputs.
fn plan_reorganize(entry: &GrepEntry, policy: GramIndexBuildPolicy) -> ReorganizePlan {
    if let Some(reorganize) = entry.reorganization() {
        return ReorganizePlan::Continue(reorganize.clone());
    }
    let runs = runs_in_reorganize_order(entry.runs());
    let Some(window) = select_reorganize_window(&runs, policy) else {
        return ReorganizePlan::NotNeeded { runs: runs.len() };
    };
    let output_level = if window.start == 0 {
        INDEX_GRAMS_BASE_LEVEL
    } else {
        INDEX_GRAMS_DELTA_LEVEL
    };
    let input_segment_ids = runs[window]
        .iter()
        .flat_map(|(run, _)| &run.segments)
        .map(|segment| segment.segment_id.clone())
        .collect();
    ReorganizePlan::Start(GrepReorganizeState {
        input_segment_ids,
        output_segment_ids: Vec::new(),
        cursor_row_key: String::new(),
        output_level,
        // The step takes the run's number from the entry.
        output_run_no: RunNo(0),
        pruning: None,
    })
}

/// Returns `runs` with their stored bytes, in reorganization order: the run
/// with more stored bytes first, and then the lower run number. A run's
/// level plays no part.
///
/// A reorganization unions its inputs, so grep's runs have no order of
/// their own. The first run of this order stands where metadata
/// compaction's oldest run stands, and the last run where its newest run
/// stands.
fn runs_in_reorganize_order(runs: &[ExtensionRunRef]) -> Vec<(&ExtensionRunRef, u64)> {
    let mut ordered = runs
        .iter()
        .map(|run| (run, run_stored_bytes(run)))
        .collect::<Vec<_>>();
    ordered.sort_by_key(|(run, stored_bytes)| (Reverse(*stored_bytes), run.run_no));
    ordered
}

/// Returns the bytes that `run`'s segment objects store, from their
/// descriptors, so planning reads no data.
fn run_stored_bytes(run: &ExtensionRunRef) -> u64 {
    run.segments.iter().fold(0, |total, segment| {
        total.saturating_add(
            segment
                .index_block
                .offset
                .saturating_add(u64::from(segment.index_block.stored_bytes)),
        )
    })
}

/// Selects the window of `runs`, which are in reorganization order, that a
/// new reorganization rewrites, or `None` when no window is due.
fn select_reorganize_window(
    runs: &[(&ExtensionRunRef, u64)],
    policy: GramIndexBuildPolicy,
) -> Option<Range<usize>> {
    let stored_bytes = runs.iter().map(|(_, bytes)| *bytes).collect::<Vec<_>>();
    let max_input_runs = DEFAULT_MAX_COMPACTION_INPUT_RUNS.get();
    // A reorganization of one run that isn't the entry's only run wouldn't
    // change the entry, so a minimum of one acts as two.
    let min_runs = policy.min_reorganize_runs.get().max(2);
    let window = tiered_window(&stored_bytes, min_runs, max_input_runs).or_else(|| {
        (runs.len() >= policy.max_runs.get()).then(|| capped_window(&stored_bytes, max_input_runs))
    })?;
    window_is_valid(runs, &window).then_some(window)
}

/// Returns the size tier nearest the end of `stored_bytes` that has at least
/// `min_runs` runs.
///
/// A tier starts at one run and grows toward the front while the next run's
/// stored bytes are at most [`REORGANIZE_SIZE_RATIO`] times the smallest run
/// already in it. A tier longer than `max_runs` reorganizes its first runs,
/// and the later ones wait for the next reorganization.
fn tiered_window(stored_bytes: &[u64], min_runs: usize, max_runs: usize) -> Option<Range<usize>> {
    (1..=stored_bytes.len()).rev().find_map(|end| {
        let mut start = end - 1;
        let mut smallest = stored_bytes[start];
        while start > 0 && stored_bytes[start - 1] <= smallest.saturating_mul(REORGANIZE_SIZE_RATIO)
        {
            start -= 1;
            smallest = smallest.min(stored_bytes[start]);
        }
        (end - start >= min_runs).then(|| start..end.min(start.saturating_add(max_runs)))
    })
}

/// Returns the window of an entry at the run limit with no size tier ready,
/// so the number of runs that a query and a build step read stays bounded.
///
/// The window starts with the last two runs, because reorganizing one run
/// wouldn't reduce the entry's run count. It grows toward the front while
/// the next run's stored bytes are at most [`REORGANIZE_SIZE_RATIO`] times
/// the total stored bytes of the runs already in it, up to `max_runs`.
fn capped_window(stored_bytes: &[u64], max_runs: usize) -> Range<usize> {
    let end = stored_bytes.len();
    let mut start = end
        .checked_sub(1)
        .expect("an entry at the run limit should have a run");
    let mut window_bytes = stored_bytes[start];
    while start > 0
        && end - start < max_runs
        && (end - start == 1
            || stored_bytes[start - 1] <= window_bytes.saturating_mul(REORGANIZE_SIZE_RATIO))
    {
        start -= 1;
        window_bytes = window_bytes.saturating_add(stored_bytes[start]);
    }
    start..end
}

/// Checks that a window rewrites at least two runs, or rewrites the entry's
/// only run from the delta level into the base level, so a lone run is
/// pruned once. A reorganization of one other run would rewrite the run
/// without changing the entry.
fn window_is_valid(runs: &[(&ExtensionRunRef, u64)], window: &Range<usize>) -> bool {
    match window.len() {
        0 => false,
        1 => runs.len() == 1 && runs[0].0.level == INDEX_GRAMS_DELTA_LEVEL,
        _ => true,
    }
}

/// Returns the segments of `reorganize`'s inputs that `entry` lists, by the
/// number of the run that each belongs to.
fn input_runs(
    entry: &GrepEntry,
    reorganize: &GrepReorganizeState,
) -> BTreeMap<RunNo, Vec<ExtensionSegmentRef>> {
    let input_ids: BTreeSet<&ExtensionSegmentId> = reorganize.input_segment_ids.iter().collect();
    let input_runs: BTreeMap<RunNo, Vec<ExtensionSegmentRef>> = entry
        .runs()
        .iter()
        .map(|run| {
            let inputs = run
                .segments
                .iter()
                .filter(|segment| input_ids.contains(&segment.segment_id))
                .cloned()
                .collect::<Vec<_>>();
            (run.run_no, inputs)
        })
        .filter(|(_, inputs)| !inputs.is_empty())
        .collect();
    assert_eq!(
        input_runs.values().map(Vec::len).sum::<usize>(),
        input_ids.len(),
        "a valid grep entry should list its reorganization's inputs"
    );
    input_runs
}

/// Removes the segments in `segment_ids` from `runs`, and the runs that
/// have no segments left.
fn without_segments(runs: &mut Vec<ExtensionRunRef>, segment_ids: &BTreeSet<&ExtensionSegmentId>) {
    runs.retain_mut(|run| {
        run.segments
            .retain(|segment| !segment_ids.contains(&segment.segment_id));
        !run.segments.is_empty()
    });
}

/// The translations and the revision filter that one reorganize step merges
/// its input rows by.
struct CombineTables<'a> {
    /// Each input run's translation to the output run's ordinals.
    translations: &'a BTreeMap<RunNo, Translation>,
    /// The revisions whose `content_revisions` rows the step keeps, or
    /// `None` to keep every row.
    revisions: Option<&'a RetainedReferences>,
}

struct CombinedRange {
    rows: IndexRows,
    next_cursor: String,
    exhausted: bool,
    rows_read: u64,
}

impl<S: ObjectStore + ?Sized> GrepSegments<'_, S> {
    /// Combines the rows of `inputs` from `cursor` on, stopping after the key
    /// that brings the combination to `max_rows` rows, and keeps what `tables`
    /// keep. The combination ends at the inputs' value tables, which the output's
    /// table replaces.
    async fn combine_range(
        &self,
        inputs: &BTreeMap<RunNo, Vec<ExtensionSegmentRef>>,
        cursor: &str,
        max_rows: usize,
        tables: &CombineTables<'_>,
    ) -> Result<CombinedRange> {
        let loader = CombineInputs(self);
        let start = (!cursor.is_empty()).then(|| cursor.to_owned());
        let start = &start;
        // A reorganization's first step writes its output's filter and value
        // table rows before rows with lower keys, so a run's list order isn't
        // key order, and each segment has an iterator of its own. An
        // iterator's sort key is its segment's run number.
        let mut readers: Vec<SegmentRowIterator<IndexRow, ExtensionSegmentRef, RunNo>> = inputs
            .iter()
            .flat_map(|(run_no, run)| {
                run.iter().map(move |segment| {
                    SegmentRowIterator::new(*run_no, vec![segment.clone()], start.clone())
                })
            })
            .collect();
        let mut combined = CombinedRange {
            rows: IndexRows::default(),
            next_cursor: String::new(),
            exhausted: false,
            rows_read: 0,
        };
        let mut text_tables = BTreeMap::new();
        let mut last_key = String::new();
        while combined.rows_read < max_rows as u64 {
            refill_iterators(
                &loader,
                &mut readers,
                DEFAULT_MAX_COMPACTION_INPUT_BYTES.get(),
            )
            .await?;
            let Some(position) = select_next_iterator(&readers, |_, row_key| row_key) else {
                combined.exhausted = true;
                return Ok(combined);
            };
            let key = readers[position]
                .head()
                .expect("the selected iterator should have a row")
                .0
                .to_owned();
            if key.as_str() >= lookup::VALUE_ROW_PREFIX {
                combined.exhausted = true;
                return Ok(combined);
            }
            loop {
                refill_iterators(
                    &loader,
                    &mut readers,
                    DEFAULT_MAX_COMPACTION_INPUT_BYTES.get(),
                )
                .await?;
                let mut found = false;
                for reader in &mut readers {
                    while reader.head().is_some_and(|(row_key, _)| row_key == key) {
                        let (object_key, run_no) = current_segment(reader, self);
                        let duplicate = reader.take_head();
                        self.combine_row(
                            &mut combined,
                            duplicate,
                            &object_key,
                            run_no,
                            tables,
                            &mut text_tables,
                        )
                        .await?;
                        found = true;
                    }
                }
                if !found {
                    break;
                }
            }
            last_key = key;
        }
        refill_iterators(
            &loader,
            &mut readers,
            DEFAULT_MAX_COMPACTION_INPUT_BYTES.get(),
        )
        .await?;
        if readers.iter().any(|reader| {
            reader
                .head()
                .is_some_and(|(row_key, _)| row_key < lookup::VALUE_ROW_PREFIX)
        }) {
            combined.next_cursor = after_row_key(&last_key);
        } else {
            combined.exhausted = true;
        }
        Ok(combined)
    }

    /// Adds one input row to the combination: a gram's postings join the gram's
    /// other batches as ordinals in the output run's table, and two rows of
    /// one `texts` or `content_revisions` key combine into one row.
    ///
    /// A run's `texts` rows list the values of its table in the same order,
    /// so the `n`th `texts` row of a run has ordinal `n`. The step finds the
    /// ordinal of a run's first `texts` row with a binary search of the run's
    /// table, and reads the table on from there, a block at a time, beside
    /// the run's later `texts` rows in `text_tables`.
    async fn combine_row(
        &self,
        combined: &mut CombinedRange,
        row: IndexRow,
        object_key: &str,
        run_no: RunNo,
        tables: &CombineTables<'_>,
        text_tables: &mut BTreeMap<RunNo, TableReader>,
    ) -> Result<()> {
        combined.rows_read += 1;
        let translation = tables
            .translations
            .get(&run_no)
            .expect("every input run should have a translation");
        match row {
            IndexRow::Gram(row) => {
                let ordinals = row.ordinals().map_err(|error| GrepError::IndexCorrupt {
                    message: format!(
                        "index segment `{object_key}` carries an unreadable posting batch: {error}"
                    ),
                })?;
                let postings = combined.rows.postings.entry(row.gram).or_default();
                for ordinal in ordinals {
                    let output =
                        translation
                            .output(ordinal)
                            .ok_or_else(|| GrepError::IndexCorrupt {
                                message: format!(
                                    "a posting in index segment `{object_key}` refers to \
                                     ordinal {ordinal}, which its run's value table doesn't list"
                                ),
                            })?;
                    postings.extend(output);
                }
            }
            IndexRow::Text(row) => {
                let value = row.value();
                let table = match text_tables.entry(run_no) {
                    Entry::Occupied(table) => table.into_mut(),
                    Entry::Vacant(entry) => {
                        let ordinal = table_ordinal(
                            self,
                            &translation.segments,
                            translation.ordinals.len(),
                            &value,
                        )
                        .await?
                        .ok_or_else(|| text_without_table(object_key, &row))?;
                        entry.insert(TableReader::new(run_no, &translation.segments, ordinal))
                    }
                };
                let Some((ordinal, listed)) = table.next(self).await? else {
                    return Err(text_without_table(object_key, &row));
                };
                if listed != value {
                    return Err(text_without_table(object_key, &row));
                }
                let kept = translation
                    .output(ordinal)
                    .ok_or_else(|| text_without_table(object_key, &row))?
                    .is_some();
                if kept && combined.rows.texts.insert(value, row.eligible) == Some(!row.eligible) {
                    return Err(GrepError::IndexCorrupt {
                        message: format!(
                            "index segment `{object_key}` records content `{}` of {} bytes as \
                             both eligible and ineligible",
                            row.content_id, row.size_bytes
                        ),
                    });
                }
            }
            IndexRow::ContentRevision(row) => {
                if tables
                    .revisions
                    .is_none_or(|revisions| revisions.keeps_revision(row.inode_id, row.revision_no))
                {
                    combined
                        .rows
                        .add_content_revision(IndexRow::ContentRevision(row));
                }
            }
            // An input's revision filter describes the reorganization that
            // wrote the input, and the output has a filter of its own if it
            // needs one.
            IndexRow::Filter(_) => {}
            // The combination stops at the first value table key, so a value row
            // here sits under another family's key.
            IndexRow::Value(_) => {
                return Err(GrepError::IndexCorrupt {
                    message: format!(
                        "index segment `{object_key}` has a value row under another family's key"
                    ),
                });
            }
        }
        Ok(())
    }
}

/// The error of a `texts` row whose value its run's table doesn't list in
/// the same place.
fn text_without_table(object_key: &str, row: &TextRow) -> GrepError {
    GrepError::IndexCorrupt {
        message: format!(
            "index segment `{object_key}` has a `texts` row for content `{}` of {} bytes that \
             its run's value table doesn't list in the same place",
            row.content_id, row.size_bytes
        ),
    }
}

/// Loads a combination's input blocks: index blocks through the step's cache, and
/// data blocks around it, so a combination of up to 64 MiB doesn't evict the value
/// table blocks that every step reads again.
struct CombineInputs<'s, 'a, S: ?Sized>(&'s GrepSegments<'a, S>);

impl<S: ObjectStore + ?Sized> SegmentBlockLoader<IndexRow, ExtensionSegmentRef>
    for CombineInputs<'_, '_, S>
{
    type Error = GrepError;

    async fn load_index(
        &self,
        segment: ExtensionSegmentRef,
    ) -> Result<(Arc<Vec<SegmentIndexEntry>>, ExtensionSegmentRef)> {
        self.0.load_index(segment).await
    }

    async fn load_data_blocks(
        &self,
        segment: ExtensionSegmentRef,
        entries: Vec<SegmentIndexEntry>,
        max_decoded_bytes: usize,
    ) -> Result<Vec<Arc<DecodedDataBlock<IndexRow>>>> {
        let uncached = GrepSegments {
            store: self.0.store,
            namespace_id: self.0.namespace_id,
            block_cache: None,
        };
        uncached
            .load_data_blocks(segment, entries, max_decoded_bytes)
            .await
    }
}

/// Returns the object key and the run number of the segment that an
/// iterator with a row reads.
fn current_segment<S: ObjectStore + ?Sized>(
    iterator: &SegmentRowIterator<IndexRow, ExtensionSegmentRef, RunNo>,
    segments: &GrepSegments<'_, S>,
) -> (String, RunNo) {
    let segment = iterator
        .current_segment()
        .expect("an iterator with a row should have a current segment");
    (segments.object_key(segment), *iterator.sort_key())
}

#[cfg(test)]
mod planning_tests {
    use super::*;
    use crate::entry::GrepIndexStatus;
    use loonfs_test_support::ids::nonzero_usize;
    use loonfs_types::format::manifest::EXTENSION_SEGMENT_FORMAT_VERSION;
    use loonfs_types::format::segment_blocks::BlockHandle;
    use loonfs_types::{Checksum, ChecksumAlgorithm, CommitSeq, NamespaceId};

    const BASE: u32 = INDEX_GRAMS_BASE_LEVEL;
    const DELTA: u32 = INDEX_GRAMS_DELTA_LEVEL;
    const MIB: u64 = 1024 * 1024;

    /// Returns run `run_no` at `level`, with one segment whose descriptor
    /// gives the run `size_mib` stored MiB. The planner reads only
    /// descriptors, so the segment has no object.
    fn run(run_no: u64, level: u32, size_mib: u64) -> ExtensionRunRef {
        let index_block_bytes = 48;
        ExtensionRunRef {
            run_no: RunNo(run_no),
            level,
            segments: vec![ExtensionSegmentRef {
                owner_namespace_id: NamespaceId::parse("docs").expect("namespace id"),
                segment_id: ExtensionSegmentId::parse(format!("xseg_{run_no:026}"))
                    .expect("segment id"),
                checksum: Checksum::compute(ChecksumAlgorithm::Crc64nvme, &[]),
                format_version: EXTENSION_SEGMENT_FORMAT_VERSION,
                row_count: 1,
                min_row_key: "gram-616263-00000000000000000000".to_owned(),
                max_row_key: "value-00000000000000000000".to_owned(),
                index_block: BlockHandle {
                    offset: size_mib * MIB - u64::from(index_block_bytes),
                    stored_bytes: index_block_bytes,
                    decoded_bytes: index_block_bytes,
                    crc32c: 0,
                },
                filter_block: BlockHandle {
                    offset: 0,
                    stored_bytes: 16,
                    decoded_bytes: 16,
                    crc32c: 0,
                },
                filter_inline: None,
            }],
        }
    }

    /// Returns an active entry with a base run of each size in `base_mib`
    /// and a delta run of each size in `delta_mib`, numbered in that order
    /// from 0.
    fn entry(base_mib: &[u64], delta_mib: &[u64]) -> GrepEntry {
        let levels = base_mib
            .iter()
            .map(|size| (BASE, *size))
            .chain(delta_mib.iter().map(|size| (DELTA, *size)));
        let runs = levels
            .enumerate()
            .map(|(run_no, (level, size))| run(run_no as u64, level, size))
            .collect();
        GrepEntry::new(
            GrepIndexStatus::Active {
                captured_seq: CommitSeq(1),
                built_through_seq: CommitSeq(1),
                next_event_index: 0,
            },
            None,
            runs,
        )
        .expect("a valid entry")
    }

    /// Returns the numbers of the runs that a new reorganization of `entry`
    /// rewrites, in reorganization order, and its output level.
    fn planned(entry: &GrepEntry, policy: GramIndexBuildPolicy) -> Option<(Vec<u64>, u32)> {
        let ReorganizePlan::Start(start) = plan_reorganize(entry, policy) else {
            return None;
        };
        let inputs = runs_in_reorganize_order(entry.runs())
            .into_iter()
            .filter(|(run, _)| {
                run.segments
                    .iter()
                    .all(|segment| start.input_segment_ids.contains(&segment.segment_id))
            })
            .map(|(run, _)| run.run_no.0)
            .collect::<Vec<_>>();
        // Each run has one segment.
        assert_eq!(
            inputs.len(),
            start.input_segment_ids.len(),
            "a window rewrites whole runs"
        );
        Some((inputs, start.output_level))
    }

    #[test]
    fn runs_order_by_stored_bytes_then_by_run_no_whatever_their_level() {
        let runs = vec![
            run(0, DELTA, 2),
            run(1, BASE, 1),
            run(2, DELTA, 5),
            run(3, DELTA, 2),
            run(4, BASE, 9),
        ];
        let ordered = runs_in_reorganize_order(&runs)
            .into_iter()
            .map(|(run, _)| run.run_no.0)
            .collect::<Vec<_>>();
        assert_eq!(ordered, [4, 2, 0, 3, 1]);
    }

    #[test]
    fn a_tier_writes_a_delta_run_until_the_largest_run_is_within_the_ratio() {
        let policy = GramIndexBuildPolicy::default();
        for (base, deltas, expected) in [
            // Four similar runs beside a much larger run leave it out.
            (
                vec![1024],
                vec![1, 1, 1, 1],
                Some((vec![1, 2, 3, 4], DELTA)),
            ),
            // One run fewer is no tier.
            (vec![1024], vec![1, 1, 1], None),
            // The largest run joins at four times the tier's smallest run.
            (vec![4], vec![1, 1, 1, 1], Some((vec![0, 1, 2, 3, 4], BASE))),
            (vec![5], vec![1, 1, 1, 1], Some((vec![1, 2, 3, 4], DELTA))),
            // Format spec, "Compaction windows": the tier starting at 110 MiB
            // takes 100, 90 and 300 MiB, and the 2 MiB run waits.
            (
                vec![300],
                vec![90, 100, 110, 2],
                Some((vec![0, 3, 2, 1], BASE)),
            ),
            // A tier of more than eight runs reorganizes its first eight,
            // and runs of equal size order by run number.
            (vec![1024], vec![1; 10], Some(((1..=8).collect(), DELTA))),
            // A base-level run that isn't the largest run is an input like
            // any other run.
            (
                vec![1],
                vec![1024, 1, 1, 1],
                Some((vec![0, 2, 3, 4], DELTA)),
            ),
        ] {
            let entry = entry(&base, &deltas);
            assert_eq!(planned(&entry, policy), expected, "{base:?} {deltas:?}");
        }
    }

    #[test]
    fn at_the_run_limit_the_window_takes_the_smallest_runs_within_the_ratio() {
        let policy = GramIndexBuildPolicy::default();
        let limit = policy.max_runs.get();
        // Each run is five times the next, so no two runs form a tier.
        let sizes = (0..u32::try_from(limit).expect("the limit fits a u32"))
            .rev()
            .map(|power| 5_u64.pow(power))
            .collect::<Vec<_>>();
        assert_eq!(planned(&entry(&[], &sizes[1..]), policy), None);
        let last = limit as u64 - 1;
        assert_eq!(
            planned(&entry(&[], &sizes), policy),
            Some((vec![last - 1, last], DELTA)),
            "the two smallest runs, 5 and 1 MiB, and not 25 MiB"
        );
        // Format spec, "Compaction windows": the window takes 1, 1 and 2 MiB
        // and stops before 40 MiB, and with 400, 40, 30 and 1 MiB instead,
        // it takes 1, 30 and 40 MiB.
        for sizes in [
            vec![50_000, 10_000, 2_000, 400, 40, 2, 1, 1],
            vec![250_000, 50_000, 10_000, 2_000, 400, 40, 30, 1],
        ] {
            assert_eq!(
                planned(&entry(&[], &sizes), policy),
                Some((vec![5, 6, 7], DELTA)),
                "{sizes:?}"
            );
        }
    }

    #[test]
    fn at_the_run_limit_the_largest_run_joins_within_the_ratio_of_the_window() {
        let policy = GramIndexBuildPolicy {
            max_runs: nonzero_usize(4),
            ..GramIndexBuildPolicy::default()
        };
        // 280 MiB is at most four times the other runs' 71 MiB, and 300 MiB
        // isn't.
        assert_eq!(
            planned(&entry(&[], &[280, 40, 30, 1]), policy),
            Some((vec![0, 1, 2, 3], BASE))
        );
        assert_eq!(
            planned(&entry(&[], &[300, 40, 30, 1]), policy),
            Some((vec![1, 2, 3], DELTA))
        );
    }

    #[test]
    fn a_lone_delta_run_is_rewritten_into_the_base_level_and_a_lone_base_run_is_not() {
        let at_the_limit = GramIndexBuildPolicy {
            max_runs: NonZeroUsize::MIN,
            ..GramIndexBuildPolicy::default()
        };
        assert_eq!(
            planned(&entry(&[], &[64]), at_the_limit),
            Some((vec![0], BASE))
        );
        assert_eq!(
            planned(&entry(&[], &[64]), GramIndexBuildPolicy::default()),
            None
        );
        assert_eq!(planned(&entry(&[64], &[]), at_the_limit), None);
    }

    #[test]
    fn several_base_level_runs_end_in_one_base_level_run() {
        let policy = GramIndexBuildPolicy {
            max_runs: nonzero_usize(3),
            ..GramIndexBuildPolicy::default()
        };
        assert_eq!(planned(&entry(&[1000, 90], &[]), policy), None);
        // The window leaves out the largest run, so its output is at the
        // delta level, and the next window takes both runs into the base
        // level.
        assert_eq!(
            planned(&entry(&[1000, 90], &[1]), policy),
            Some((vec![1, 2], DELTA))
        );
        let policy = GramIndexBuildPolicy {
            max_runs: nonzero_usize(2),
            ..policy
        };
        assert_eq!(
            planned(&entry(&[1000], &[91]), policy),
            Some((vec![0, 1], BASE))
        );
    }
}
