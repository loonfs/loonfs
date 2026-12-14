//! Grep index builds: planning one backfill or incremental step from the
//! files at a sequence or the change feed, reading and indexing its content, and
//! publishing the result.

use super::index_rows::IndexRows;
use super::{
    below_retention_floor, GramIndexBuildPolicy, GrepBuildOutcome, GrepSteps,
    GREP_WORKER_REQUESTS_IN_FLIGHT,
};
use crate::codec::{
    extract_grams, is_indexable_text_content, ContentValue, Gram, IndexRow,
    MAX_INDEX_GRAMS_FILE_BYTES,
};
use crate::entry::INDEX_GRAMS_DELTA_LEVEL;
use crate::entry::{ChangeFeedResume, GrepEntry, GrepIndexStatus};
use crate::reads::{page_limit, published_revision, NamespaceReads};
use crate::segments::GrepSegments;
use crate::value_table::ValueTable;
use crate::Result;
use futures::{stream, StreamExt, TryFutureExt, TryStreamExt};
use loonfs::{CoreError, SnapshotFilesPageCursor};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::{ExtensionRunRef, ExtensionSegmentRef};
use loonfs_types::{CommitSeq, ContentRef, InodeId, RevisionNo, MAX_PAGE_LIMIT};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

impl<S: ObjectStore + Clone> GrepSteps<'_, S> {
    /// Runs one bounded backfill or incremental build unit, from the entry
    /// that the run's earlier steps left pending.
    ///
    /// The step first reads the listing of files or the change feed to
    /// learn what content it needs. Only then does it wait for a step permit,
    /// which it keeps while it reads that content and writes its run. A
    /// step that finds the index up to date, or that restarts the backfill,
    /// takes no permit. The step ends by publishing the run's pending change
    /// when it's due. A step that finds a segment of the pending entry
    /// missing from the store returns `manifest_replaced`, `index_corrupt`,
    /// or, for the run's own unpublished output,
    /// [`GrepError::UnpublishedSegmentMissing`](crate::GrepError::UnpublishedSegmentMissing),
    /// as [`GrepSteps`] describes.
    pub async fn build_step(&mut self, policy: GramIndexBuildPolicy) -> Result<GrepBuildOutcome> {
        // The step's future is boxed as a `Send` future. Without the box,
        // the step's nested reads go deeper than the compiler's recursion
        // limit when the compiler lays out a future that awaits the step
        // (such as a builder's run) or checks that a host's index call is
        // `Send`.
        let step: Pin<Box<dyn Future<Output = Result<GrepBuildOutcome>> + Send + '_>> =
            Box::pin(self.run_build_step(policy));
        let result = step.await;
        self.classify_index_result(result).await
    }

    async fn run_build_step(&mut self, policy: GramIndexBuildPolicy) -> Result<GrepBuildOutcome> {
        if policy.max_files_per_step.get() > MAX_PAGE_LIMIT as usize {
            return Err(loonfs::Error::InvalidRequest {
                message: format!("max_files_per_step must be at most {MAX_PAGE_LIMIT}"),
                param: "max_files_per_step",
            }
            .into());
        }
        let Some(entry) = self.pending().await?.enabled_entry().cloned() else {
            return Ok(GrepBuildOutcome::NotEnabled);
        };
        let reads = self.worker.reads(&self.namespace_id);
        let planned = match find_build_work(&reads, &entry, policy).await {
            Ok(Some(BuildWork::Backfill {
                captured_seq,
                cursor_inode_id,
            })) => plan_backfill_unit(&reads, captured_seq, cursor_inode_id, policy).await,
            Ok(Some(BuildWork::Incremental(planned))) => Ok(planned),
            Ok(None) => {
                let Some(resume) = entry.status().active_watermark() else {
                    return Ok(GrepBuildOutcome::NotEnabled);
                };
                return self
                    .finish_step(
                        GrepBuildOutcome::UpToDate {
                            built_through_seq: resume.built_through_seq(),
                        },
                        GrepBuildOutcome::Refused,
                    )
                    .await;
            }
            Err(error) => Err(error),
        };
        let planned = match planned {
            Ok(planned) => planned,
            Err(error) if below_retention_floor(&error) => {
                let captured_seq = self.start_backfill().await?;
                return self
                    .finish_step(
                        GrepBuildOutcome::BackfillRestarted { captured_seq },
                        GrepBuildOutcome::Refused,
                    )
                    .await;
            }
            Err(error) => return Err(error),
        };
        let _permit = self.worker.step_budget.permit().await;
        let index = GrepSegments {
            store: &self.worker.store,
            namespace_id: &self.namespace_id,
            block_cache: Some(&self.worker.blocks),
        };
        let examined: Vec<ExtensionSegmentRef> = entry.segments().cloned().collect();
        let unit = index_planned_unit(&reads, &index, &examined, planned).await?;
        let outcome = self.write_build_unit(&entry, unit, policy).await?;
        self.finish_step(outcome, GrepBuildOutcome::Refused).await
    }

    /// Writes a build unit's run, if the unit has rows, and records the run
    /// and the unit's progress in the pending entry.
    async fn write_build_unit(
        &mut self,
        entry: &GrepEntry,
        unit: CollectedIndexUnit,
        policy: GramIndexBuildPolicy,
    ) -> Result<GrepBuildOutcome> {
        let CollectedIndexUnit {
            rows,
            stats,
            progress,
        } = unit;
        let mut runs = entry.runs().to_vec();
        let mut segments_written = 0;
        if !rows.is_empty() {
            let run_no = entry.next_run_no()?;
            let segments = GrepSegments {
                store: &self.worker.store,
                namespace_id: &self.namespace_id,
                block_cache: None,
            };
            let new_segments = segments
                .write_run(rows, policy.max_rows_per_segment)
                .await?;
            segments_written = new_segments.len() as u64;
            runs.push(ExtensionRunRef {
                run_no,
                level: INDEX_GRAMS_DELTA_LEVEL,
                segments: new_segments,
            });
        }
        // A completed backfill is current through the sequence that it
        // read the files at. The change feed resumes after that sequence.
        let (status, built_through_seq) = match progress {
            CollectedProgress::Backfill {
                captured_seq,
                next_cursor,
            } => match next_cursor {
                Some(after_inode_id) => (
                    GrepIndexStatus::Backfilling {
                        captured_seq,
                        cursor_inode_id: Some(after_inode_id),
                    },
                    captured_seq,
                ),
                None => (
                    GrepIndexStatus::Active {
                        captured_seq,
                        built_through_seq: captured_seq,
                        next_event_index: 0,
                    },
                    captured_seq,
                ),
            },
            CollectedProgress::Incremental {
                built_through_seq,
                next_event_index,
            } => (
                GrepIndexStatus::Active {
                    captured_seq: entry
                        .status()
                        .active_captured_seq()
                        .expect("an incremental unit should continue an active grep status"),
                    built_through_seq,
                    next_event_index,
                },
                built_through_seq,
            ),
        };
        self.pending().await?.set_entry(
            GrepEntry::new(status, entry.reorganization().cloned(), runs)
                .expect("a build step's entry should keep a valid entry valid"),
        );
        Ok(GrepBuildOutcome::Indexed {
            built_through_seq,
            indexed_revisions: stats.indexed_revisions,
            skipped_revisions: stats.skipped_revisions,
            segments_written,
        })
    }
}

struct CollectedIndexUnit {
    rows: Vec<IndexRow>,
    stats: IndexingStats,
    progress: CollectedProgress,
}

/// The file revisions one build step examines, and the progress it publishes
/// once their content is indexed.
pub(super) struct PlannedIndexUnit {
    pending: Vec<PendingRevisionContent>,
    progress: CollectedProgress,
}

/// Returns the cursor of a step that stops inside the commit at
/// `change_seq`, before the event at `next_index`. A `next_index` at the end
/// of the commit is the commit boundary.
fn stop_at(
    change_seq: CommitSeq,
    next_index: usize,
    event_count: usize,
) -> Result<ChangeFeedResume> {
    let next_event_index = if next_index < event_count {
        u32::try_from(next_index).map_err(|_| {
            CoreError::NamespaceCorrupt(format!(
                "commit {change_seq} records {event_count} events, more than a grep \
                 cursor can address"
            ))
        })?
    } else {
        0
    };
    Ok(ChangeFeedResume::new(change_seq, next_event_index))
}

#[derive(Default)]
struct IndexingStats {
    /// Revisions whose content value the step read and tokenized.
    indexed_revisions: u64,
    /// Revisions whose content value the step didn't tokenize, because the
    /// value is ineligible or the index has already examined it.
    skipped_revisions: u64,
}

/// The resume state collected by one worker step. Naming the two modes here
/// prevents a backfill cursor from being paired with change-feed progress.
enum CollectedProgress {
    Backfill {
        captured_seq: CommitSeq,
        next_cursor: Option<InodeId>,
    },
    Incremental {
        built_through_seq: CommitSeq,
        next_event_index: u32,
    },
}

/// Plans one backfill step from the files at `captured_seq`. Reads no file
/// content.
///
/// The listing returns the state at that sequence directly (one revision per
/// retained file, deleted or not, in ascending inode order), so
/// a step reads pages until one of its budgets is met and records the last
/// inode it consumed. A file over the eligibility cap counts no content
/// bytes, because the step never reads it.
async fn plan_backfill_unit(
    reads: &NamespaceReads,
    captured_seq: CommitSeq,
    cursor: Option<InodeId>,
    policy: GramIndexBuildPolicy,
) -> Result<PlannedIndexUnit> {
    let mut next_cursor = cursor;
    let mut pending = Vec::new();
    let mut planned_content_bytes = 0u64;
    let max_files = policy.max_files_per_step.get();
    let mut files = reads
        .list_files_at(captured_seq)
        .await?
        .cursor(cursor.map(|after_inode_id| SnapshotFilesPageCursor { after_inode_id }))
        .page_limit(page_limit(max_files))
        .max_items(max_files);
    while let Some(page) = files.next().await {
        let page = page?;
        let page_exhausted_family = page.next_cursor.is_none();
        let mut budget_reached = false;
        for file in page.files {
            if file.size_bytes <= MAX_INDEX_GRAMS_FILE_BYTES {
                planned_content_bytes += file.size_bytes;
            }
            next_cursor = Some(file.inode_id);
            pending.push(PendingRevisionContent {
                inode_id: file.inode_id,
                revision_no: file.revision_no,
                committed_seq: file.committed_seq,
                content_ref: file.content_ref,
            });
            if planned_content_bytes >= policy.max_content_bytes_per_step.get() {
                budget_reached = true;
                break;
            }
        }
        if budget_reached {
            break;
        }
        if page_exhausted_family {
            // Every file at the sequence is indexed, so the entry leaves
            // backfill for the change feed.
            next_cursor = None;
            break;
        }
    }
    Ok(PlannedIndexUnit {
        pending,
        progress: CollectedProgress::Backfill {
            captured_seq,
            next_cursor,
        },
    })
}

/// The work that a build step does from an enabled entry.
pub(super) enum BuildWork {
    /// The next files of the backfill, listed from the files at
    /// `captured_seq` after `cursor_inode_id`. A backfilling entry always has
    /// this work, because the backfill ends only when a step that lists the
    /// last files moves the entry out of that status.
    Backfill {
        captured_seq: CommitSeq,
        cursor_inode_id: Option<InodeId>,
    },
    /// The next changes of the change feed, planned from the entry's
    /// watermark (see [`plan_incremental_unit`]).
    Incremental(PlannedIndexUnit),
}

/// Returns the work that a build step from `entry` does, or `None` when the
/// index is up to date or grep is disabled. A backfilling entry returns its
/// work without a request, and an active entry reads the change feed. A
/// cursor below the retention floor returns that error, and the step
/// restarts the backfill.
pub(super) async fn find_build_work(
    reads: &NamespaceReads,
    entry: &GrepEntry,
    policy: GramIndexBuildPolicy,
) -> Result<Option<BuildWork>> {
    match entry.status() {
        GrepIndexStatus::Backfilling {
            captured_seq,
            cursor_inode_id,
        } => Ok(Some(BuildWork::Backfill {
            captured_seq: *captured_seq,
            cursor_inode_id: *cursor_inode_id,
        })),
        status @ GrepIndexStatus::Active { .. } => {
            let resume = status
                .active_watermark()
                .expect("an active grep status should have a watermark");
            Ok(plan_incremental_unit(reads, resume, policy)
                .await?
                .map(BuildWork::Incremental))
        }
        GrepIndexStatus::Disabled {} => Ok(None),
    }
}

/// Plans one incremental step from the semantic change feed. Reads no file
/// content.
///
/// `None` means the index is already at the namespace head.
async fn plan_incremental_unit(
    reads: &NamespaceReads,
    resume: ChangeFeedResume,
    policy: GramIndexBuildPolicy,
) -> Result<Option<PlannedIndexUnit>> {
    let feed = reads
        .list_changes_after(resume.after_seq(), policy.max_files_per_step.get())
        .await?;
    if feed.changes.is_empty() {
        return Ok(None);
    }
    let mut cursor = resume;
    let mut pending = Vec::new();
    let mut planned_content_bytes = 0u64;
    let mut examined_files = 0usize;
    'changes: for change in &feed.changes {
        let event_count = change.events.len();
        for (event_index, event) in resume.events_after(change)? {
            let Some(revision) = published_revision(event)? else {
                continue;
            };
            let content_bytes = Some(revision.content_ref.size_bytes)
                .filter(|size_bytes| *size_bytes <= MAX_INDEX_GRAMS_FILE_BYTES)
                .unwrap_or(0);
            let would_exceed_content_budget = planned_content_bytes > 0
                && planned_content_bytes.saturating_add(content_bytes)
                    > policy.max_content_bytes_per_step.get();
            if examined_files >= policy.max_files_per_step.get() || would_exceed_content_budget {
                if event_index > 0 {
                    cursor = stop_at(change.committed_seq, event_index, event_count)?;
                }
                break 'changes;
            }
            examined_files += 1;
            planned_content_bytes += content_bytes;
            pending.push(PendingRevisionContent {
                inode_id: revision.inode_id,
                revision_no: revision.revision_no,
                committed_seq: change.committed_seq,
                content_ref: revision.content_ref.clone(),
            });
            if examined_files >= policy.max_files_per_step.get()
                || planned_content_bytes >= policy.max_content_bytes_per_step.get()
            {
                cursor = stop_at(change.committed_seq, event_index + 1, event_count)?;
                break 'changes;
            }
        }
        cursor = ChangeFeedResume::new(change.committed_seq, 0);
    }
    if cursor == resume {
        return Ok(None);
    }
    Ok(Some(PlannedIndexUnit {
        pending,
        progress: CollectedProgress::Incremental {
            built_through_seq: cursor.built_through_seq(),
            next_event_index: cursor.next_event_index(),
        },
    }))
}

struct PendingRevisionContent {
    inode_id: InodeId,
    revision_no: RevisionNo,
    committed_seq: CommitSeq,
    content_ref: ContentRef,
}

/// Indexes the revisions a step planned: writes a `content_revisions` row for
/// each revision, and reads and tokenizes each content value that the
/// index's `texts` rows don't record, once however many revisions refer to
/// it.
async fn index_planned_unit<S: ObjectStore + ?Sized>(
    reads: &NamespaceReads,
    index: &GrepSegments<'_, S>,
    segments: &[ExtensionSegmentRef],
    planned: PlannedIndexUnit,
) -> Result<CollectedIndexUnit> {
    let PlannedIndexUnit { pending, progress } = planned;
    let mut rows = IndexRows::default();
    let mut postings: BTreeMap<Gram, Vec<ContentValue>> = BTreeMap::new();
    let mut values: BTreeMap<ContentValue, (&ContentRef, u64)> = BTreeMap::new();
    for revision in &pending {
        let value = ContentValue::of(&revision.content_ref);
        rows.add_content_revision(IndexRow::content_revision(
            &value,
            revision.inode_id,
            revision.revision_no,
            revision.committed_seq,
        ));
        values.entry(value).or_insert((&revision.content_ref, 0)).1 += 1;
    }
    let examined = index
        .text_rows(
            segments,
            &values.keys().cloned().collect::<BTreeSet<_>>(),
            GREP_WORKER_REQUESTS_IN_FLIGHT,
        )
        .await?;
    let mut stats = IndexingStats::default();
    let mut unread = Vec::new();
    for (value, (content_ref, revisions)) in values {
        if examined.contains_key(&value) {
            stats.skipped_revisions += revisions;
        } else if value.size_bytes > MAX_INDEX_GRAMS_FILE_BYTES {
            stats.skipped_revisions += revisions;
            rows.texts.insert(value, false);
        } else {
            unread.push((value, content_ref, revisions));
        }
    }
    let mut contents = stream::iter(0..unread.len())
        .map(|index| {
            // The eligibility cap is the worker's own read budget, and a value
            // past the cap is recorded as ineligible without a read.
            reads
                .read_content(unread[index].1, MAX_INDEX_GRAMS_FILE_BYTES)
                .map_ok(move |content| (index, content))
        })
        .buffered(GREP_WORKER_REQUESTS_IN_FLIGHT);
    while let Some((index, content)) = contents.try_next().await? {
        let (value, _, revisions) = &unread[index];
        let eligible = is_indexable_text_content(&content);
        if eligible {
            for gram in extract_grams(&content) {
                postings.entry(gram).or_default().push(*value);
            }
            stats.indexed_revisions += revisions;
        } else {
            stats.skipped_revisions += revisions;
        }
        rows.texts.insert(*value, eligible);
    }
    // The step's run lists each value it has a `texts` row for in its own
    // value table, whose rows end the run, and its postings refer to a value
    // by its ordinal in that table.
    let table = ValueTable::new(rows.texts.keys().copied().collect());
    rows.postings = postings
        .into_iter()
        .map(|(gram, values)| {
            let ordinals = values
                .iter()
                .map(|value| {
                    table
                        .ordinal(value)
                        .expect("a step's value table should list every value it read")
                })
                .collect();
            (gram, ordinals)
        })
        .collect();
    let mut rows = rows.into_rows();
    rows.extend(table.rows());
    Ok(CollectedIndexUnit {
        rows,
        stats,
        progress,
    })
}
