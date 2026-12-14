//! The files of one candidate value that a page examines: the index's
//! `content_revisions` rows for the value, combined with the value's tail and
//! scan files.

use super::candidates::CandidateValue;
use super::page_walk::GrepResume;
use super::{QueryPlan, GREP_READS_IN_FLIGHT, MAX_GREP_EXAMINED_CANDIDATES_PER_PAGE};
use crate::codec::{lookup, ContentValue, IndexRow};
use crate::{GrepError, Result};
use futures::stream::{self, StreamExt, TryStreamExt};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::lookup_keys::after_row_key;
use loonfs_types::format::segment_blocks::string_prefix_upper_bound;
use loonfs_types::{InodeId, RevisionNo};
use std::collections::{BTreeMap, VecDeque};

/// Data blocks of each segment that one read of a value's `content_revisions`
/// rows reads. A data block stores several hundred of these rows. The reads
/// stop once they have found [`MAX_VALUE_FILES_PER_PAGE`] files, so a value
/// that many retained revisions refer to costs a page the rows of that many
/// files, plus at most one read's blocks past them.
const CONTENT_REVISION_READ_BLOCKS: usize = 4;

/// Files of one value from the index after which a load of the value's rows
/// starts no more reads. A page examines at most
/// [`MAX_GREP_EXAMINED_CANDIDATES_PER_PAGE`] files, and the file after them
/// tells the page that more candidates remain.
const MAX_VALUE_FILES_PER_PAGE: usize = MAX_GREP_EXAMINED_CANDIDATES_PER_PAGE + 1;

/// The files of one candidate value in inode order: the newest revision at
/// or below the query's cut that the index's `content_revisions` rows record
/// for each inode, combined with the value's tail and scan files.
pub(super) struct ValueFiles {
    pub(super) value: ContentValue,
    from_index: VecDeque<(InodeId, RevisionNo)>,
    /// The value's tail and scan files. A file here takes the place of the
    /// index's row for the same inode, because its revision is the inode's
    /// revision at the read sequence.
    files: BTreeMap<InodeId, RevisionNo>,
}

impl ValueFiles {
    /// Returns the files of `value` that a page can examine, with every row
    /// that those files need already read. A page walk loads the values
    /// ahead of the one it examines, and examining a value reads no more
    /// rows, so the examining side never waits for a block that the load of a
    /// value ahead is reading.
    ///
    /// The rows are read until they end or at least
    /// [`MAX_VALUE_FILES_PER_PAGE`] files are found. The rows after that point
    /// belong to inodes after every file found, which the page never reaches.
    pub(super) async fn load<S: ObjectStore>(
        plan: &QueryPlan<'_, S>,
        candidate: CandidateValue,
    ) -> Result<Self> {
        let (mut files, mut lower) = Self::new(plan, candidate);
        let mut current_inode = None;
        while let Some(from) = lower {
            if files.from_index.len() >= MAX_VALUE_FILES_PER_PAGE {
                break;
            }
            lower = files.read_rows(plan, &from, &mut current_inode).await?;
        }
        Ok(files)
    }

    /// Returns the value's files from its tail and scan files, and where the
    /// read of its rows starts, or `None` when the value isn't indexed.
    fn new<S: ObjectStore>(
        plan: &QueryPlan<'_, S>,
        candidate: CandidateValue,
    ) -> (Self, Option<String>) {
        let CandidateValue { value, indexed } = candidate;
        let resume = plan
            .resume
            .as_ref()
            .filter(|resume| resume.position().value == value);
        let content_id = value.content_id();
        let inode_prefix = |inode_id| {
            lookup::content_revision_inode_prefix(&content_id, value.size_bytes, inode_id)
        };
        let lower = match resume {
            None => lookup::content_revision_prefix(&content_id, value.size_bytes),
            Some(GrepResume::InFile { position, .. }) => inode_prefix(position.inode_id),
            Some(GrepResume::AfterFile { position }) => {
                string_prefix_upper_bound(&inode_prefix(position.inode_id))
                    .expect("a row key prefix should have an upper bound")
            }
        };
        let mut files = plan
            .candidates
            .files
            .get(&value)
            .cloned()
            .unwrap_or_default();
        if indexed {
            files.extend(
                plan.candidates
                    .index_decided
                    .get(&value)
                    .into_iter()
                    .flatten(),
            );
        }
        files.retain(|inode_id, _| match resume {
            None => true,
            Some(GrepResume::InFile { position, .. }) => *inode_id >= position.inode_id,
            Some(GrepResume::AfterFile { position }) => *inode_id > position.inode_id,
        });
        let files = Self {
            value,
            from_index: VecDeque::new(),
            files,
        };
        (files, indexed.then_some(lower))
    }

    /// Returns the value's next file and its revision, or `None` once the
    /// value has no more files.
    pub(super) fn next(&mut self) -> Option<(InodeId, RevisionNo)> {
        let next_file = self.files.first_key_value().map(|(inode_id, _)| *inode_id);
        match (self.from_index.front(), next_file) {
            (Some((indexed_inode, _)), Some(file_inode)) if file_inode < *indexed_inode => {
                self.files.pop_first()
            }
            (Some(_), _) => self.from_index.pop_front(),
            (None, _) => self.files.pop_first(),
        }
    }

    /// Reads the value's next rows from `lower`, a bounded number of data
    /// blocks in each segment, and keeps each inode's newest revision at or
    /// below the cut.
    ///
    /// `current_inode` is the inode whose rows the reads are in, and whether
    /// its revision at or below the cut has been found. The rows are complete
    /// up to the last key that every segment read through, so the next read
    /// starts after that key. Returns that start, or `None` once the rows end.
    async fn read_rows<S: ObjectStore>(
        &mut self,
        plan: &QueryPlan<'_, S>,
        lower: &str,
        current_inode: &mut Option<(InodeId, bool)>,
    ) -> Result<Option<String>> {
        let content_id = self.value.content_id();
        let prefix = lookup::content_revision_prefix(&content_id, self.value.size_bytes);
        let probe = lookup::content_revision_probe(&content_id, self.value.size_bytes);
        let upper = string_prefix_upper_bound(&prefix);
        let segments = &plan.index_runs;
        let mut reads = stream::iter(0..segments.len())
            .map(|index| {
                plan.index.rows_in_range(
                    &segments[index],
                    Some(&probe),
                    lower,
                    upper.as_deref(),
                    CONTENT_REVISION_READ_BLOCKS,
                )
            })
            .buffered(GREP_READS_IN_FLIGHT);
        let mut rows = BTreeMap::new();
        let mut read_through: Option<String> = None;
        while let Some(range) = reads.try_next().await? {
            if let Some(through) = range.read_through {
                if read_through
                    .as_ref()
                    .is_none_or(|current| through < *current)
                {
                    read_through = Some(through);
                }
            }
            rows.extend(range.rows);
        }
        if let Some(through) = &read_through {
            rows.retain(|row_key, _| row_key <= through);
        }
        for (row_key, row) in rows {
            let IndexRow::ContentRevision(row) = row else {
                return Err(GrepError::IndexCorrupt {
                    message: format!(
                        "the grep index has a row of another family under the \
                         `content_revisions` key `{row_key}`"
                    ),
                });
            };
            if let Some((inode_id, found)) = *current_inode {
                if inode_id == row.inode_id && found {
                    continue;
                }
            }
            let found = row.committed_seq <= plan.cut_seq;
            *current_inode = Some((row.inode_id, found));
            if found && !self.files.contains_key(&row.inode_id) {
                self.from_index.push_back((row.inode_id, row.revision_no));
            }
        }
        Ok(read_through.map(|through| after_row_key(&through)))
    }
}
