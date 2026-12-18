//! Loading the data blocks of many keys of one row family into the block
//! cache at once, before the lookups of those keys run one after another.

use super::data_block_load::load_data_blocks_into_cache;
use super::index_block_load::load_segment_index;
use super::scan::{manifest_segment_for_family, segments_in_key_range, VerifiedMetadataSegments};
use super::scan_load::ScanDescriptor;
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::limits::MAX_KEY_LOAD_DECODED_BYTES;
use futures::{stream, StreamExt};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::{MetadataRowFamily, MetadataSegmentRef};
use loonfs_types::format::segment_blocks::{string_prefix_upper_bound, SegmentIndexEntry};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

/// The rows of one key that a lookup reads: the rows from `lower_bound` up to
/// `upper_bound` (to the family's last row for `None`), in the segments whose
/// filter admits `filter_probe`.
///
/// A lookup of one exact key reads the rows under that key, as
/// [`VerifiedMetadataSegments::find_row`] does, and a lookup of a prefix
/// reads the rows under the prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LookupKey {
    pub(crate) lower_bound: String,
    pub(crate) upper_bound: Option<String>,
    pub(crate) filter_probe: String,
}

impl LookupKey {
    /// Returns the key of a lookup of `key`, whose filter probe is the key
    /// itself.
    pub(crate) fn exact(key: String) -> Self {
        Self {
            upper_bound: string_prefix_upper_bound(&key),
            filter_probe: key.clone(),
            lower_bound: key,
        }
    }

    /// Returns the key of a lookup of the rows under `prefix`.
    pub(crate) fn prefix(prefix: String, filter_probe: String) -> Self {
        Self {
            upper_bound: string_prefix_upper_bound(&prefix),
            lower_bound: prefix,
            filter_probe,
        }
    }
}

/// The runs whose rows a lookup of one key reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunsRead {
    /// The newest run whose filter admits the key, as
    /// [`VerifiedMetadataSegments::scan_prefix_in_newest_run_for_lookup`]
    /// reads them.
    NewestAdmitted,
    /// Every run whose filter admits the key, as
    /// [`VerifiedMetadataSegments::scan_range`] reads them.
    EveryAdmitted,
}

impl<S: ObjectStore + ?Sized> VerifiedMetadataSegments<'_, S> {
    /// Loads the data blocks that lookups of `keys`, sorted, in `family` read
    /// into the block cache, and returns how many of the leading keys the
    /// load covered.
    ///
    /// The load finds each key's blocks without fetching a data block. It
    /// loads the filters of the segments whose key range meets a key, with
    /// up to [`STORE_READS_IN_FLIGHT`] loads in flight, and tests each key
    /// against them. In each segment that `runs` reads for a key and whose
    /// filter admits the key, the key's block is the one where the key's
    /// lower bound falls in the segment's index, and the block after it too
    /// when the key's rows can continue past that block's last row. The load
    /// then fetches the chosen blocks that the cache doesn't have, in ranged
    /// GETs that join blocks across small gaps (see
    /// [`load_data_blocks_into_cache`]), and fetches no other block. A lookup
    /// that needs a block that the load didn't choose (for example, the rows
    /// of a key that its filter admitted by a false positive) fetches it
    /// itself.
    ///
    /// The load chooses blocks in key order, and stops after the key that
    /// takes the decoded bytes of its chosen blocks to
    /// [`MAX_KEY_LOAD_DECODED_BYTES`] or past, so it always covers at least
    /// one key. The caller looks up the covered keys, and then loads the
    /// rest. Without a block cache, nothing can keep the blocks for the
    /// lookups, so the load fetches nothing and covers every key.
    pub(crate) async fn load_blocks_for_keys(
        &self,
        family: MetadataRowFamily,
        keys: &[LookupKey],
        runs: RunsRead,
    ) -> crate::error::Result<usize> {
        let Some(segment_cache) = self.segment_cache else {
            return Ok(keys.len());
        };
        if keys.is_empty() {
            return Ok(0);
        }
        let (candidates, key_candidates) = self.key_candidates(family, keys).await?;
        let filters = self.segment_filters(&candidates).await?;
        let key_segments: Vec<Vec<usize>> = keys
            .iter()
            .zip(&key_candidates)
            .map(|(key, runs_candidates)| {
                let mut admitted = runs_candidates.iter().map(|run_candidates| {
                    run_candidates
                        .iter()
                        .copied()
                        .filter(|&candidate| filters[candidate].may_contain(&key.filter_probe))
                        .collect::<Vec<_>>()
                });
                match runs {
                    RunsRead::NewestAdmitted => admitted
                        .find(|run_admitted| !run_admitted.is_empty())
                        .unwrap_or_default(),
                    RunsRead::EveryAdmitted => admitted.flatten().collect(),
                }
            })
            .collect();

        // The indexes load in the order that the keys need them, so the load
        // reads at most `STORE_READS_IN_FLIGHT` indexes past the last key it
        // covers.
        let mut first_needed = Vec::new();
        let mut needed = vec![false; candidates.len()];
        for &candidate in key_segments.iter().flatten() {
            if !std::mem::replace(&mut needed[candidate], true) {
                first_needed.push(candidate);
            }
        }
        let mut index_loads = stream::iter(first_needed)
            .map(|candidate| {
                let descriptor = candidates[candidate].descriptor;
                async move {
                    let index = load_segment_index(
                        self.store,
                        Some(segment_cache),
                        &self.block_memo,
                        descriptor,
                    )
                    .await;
                    (candidate, index)
                }
            })
            .buffered(STORE_READS_IN_FLIGHT);
        let mut indexes: HashMap<usize, Arc<Vec<SegmentIndexEntry>>> = HashMap::new();
        let mut chosen: HashMap<usize, BTreeSet<usize>> = HashMap::new();
        let (mut decoded_bytes, mut covered) = (0, 0);
        for (key, segments) in keys.iter().zip(&key_segments) {
            for &candidate in segments {
                while !indexes.contains_key(&candidate) {
                    let (loaded, index) = index_loads
                        .next()
                        .await
                        .expect("every needed index is in the stream");
                    indexes.insert(loaded, self.kept(index).await?);
                }
                let index = &indexes[&candidate];
                let blocks = chosen.entry(candidate).or_default();
                for block in key_blocks(index, key) {
                    if blocks.insert(block) {
                        decoded_bytes += index[block].block.decoded_bytes as usize;
                    }
                }
            }
            covered += 1;
            if decoded_bytes >= MAX_KEY_LOAD_DECODED_BYTES {
                break;
            }
        }
        drop(index_loads);

        let segments: Vec<(&MetadataSegmentRef, Vec<SegmentIndexEntry>)> = chosen
            .into_iter()
            .map(|(candidate, blocks)| {
                let index = &indexes[&candidate];
                (
                    candidates[candidate].descriptor,
                    blocks
                        .into_iter()
                        .map(|block| index[block].clone())
                        .collect(),
                )
            })
            .collect();
        let loaded = load_data_blocks_into_cache(self.store, segment_cache, segments).await;
        self.kept(loaded).await?;
        Ok(covered)
    }

    /// Returns the segments of `family` whose key range meets a key of
    /// `keys`, and for each key, the positions of its segments in that list,
    /// for each run in the order of `scan_runs`, newest first.
    #[allow(
        clippy::type_complexity,
        reason = "the candidates and each key's candidates in each run are returned together"
    )]
    async fn key_candidates(
        &self,
        family: MetadataRowFamily,
        keys: &[LookupKey],
    ) -> crate::error::Result<(Vec<ScanDescriptor<'_>>, Vec<Vec<Vec<usize>>>)> {
        let mut candidates: Vec<ScanDescriptor<'_>> = Vec::new();
        let mut key_candidates = vec![Vec::with_capacity(self.scan_runs.len()); keys.len()];
        for run in self.scan_runs.iter() {
            let family_segments =
                manifest_segment_for_family(&self.manifest_object_key, &run.segments, family);
            let family_segments = self.kept(family_segments).await?;
            // The keys are sorted, so a segment that two keys meet is the
            // last one that the run added.
            let run_start = candidates.len();
            for (key, runs_candidates) in keys.iter().zip(&mut key_candidates) {
                let mut run_candidates = Vec::new();
                for descriptor in segments_in_key_range(
                    &family_segments.segments,
                    &key.lower_bound,
                    key.upper_bound.as_deref(),
                ) {
                    let position = candidates[run_start..]
                        .iter()
                        .rposition(|candidate| std::ptr::eq(candidate.descriptor, descriptor))
                        .map(|position| run_start + position)
                        .unwrap_or_else(|| {
                            candidates.push(ScanDescriptor {
                                descriptor,
                                max_seq: run.run_seq,
                            });
                            candidates.len() - 1
                        });
                    run_candidates.push(position);
                }
                runs_candidates.push(run_candidates);
            }
        }
        Ok((candidates, key_candidates))
    }
}

/// Returns the blocks of `index` that a lookup of `key` reads first: the
/// block where the key's lower bound falls, and the next block when the
/// key's rows can continue past the first block's last row.
fn key_blocks(index: &[SegmentIndexEntry], key: &LookupKey) -> impl Iterator<Item = usize> {
    let first = index.partition_point(|entry| entry.last_row_key < key.lower_bound);
    let spills = index.get(first).is_some_and(|entry| {
        key.upper_bound
            .as_deref()
            .is_none_or(|upper| entry.last_row_key.as_str() < upper)
    });
    (first..index.len()).take(1 + usize::from(spills))
}
