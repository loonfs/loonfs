//! Loading the data blocks of many keys into the block cache at once, before
//! the lookups of those keys run one after another.

use super::data_block_load::load_data_blocks_into_cache;
use super::index_block_load::{load_segment_filter, load_segment_index};
use super::scan::{manifest_segment_for_family, segments_in_key_range, VerifiedMetadataSegments};
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::limits::MAX_KEY_LOAD_DECODED_BYTES;
use crate::manifest::error::ManifestLoadError;
use futures::{stream, StreamExt, TryStreamExt};
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::{MetadataRowFamily, MetadataSegmentRef};
use loonfs_types::format::segment_blocks::{string_prefix_upper_bound, SegmentIndexEntry};
use std::collections::{BTreeSet, HashMap, HashSet};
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

/// The blocks that the lookups of one family's keys read in one segment,
/// which [`VerifiedMetadataSegments::choose_key_blocks`] returns.
pub(crate) struct ChosenSegmentBlocks<'a> {
    descriptor: &'a MetadataSegmentRef,
    /// The segment's index, the same `Arc` that the block cache and the
    /// read's memo keep, not a copy.
    index: Arc<Vec<SegmentIndexEntry>>,
    /// Positions in `index`, in offset order.
    blocks: BTreeSet<usize>,
}

/// The data blocks that a load of many keys has chosen so far, in every
/// family, which [`Self::finish`] loads into the block cache together.
///
/// A caller adds the blocks of its keys in steps (see
/// [`VerifiedMetadataSegments::choose_key_blocks`]), checks the decoded
/// bytes that [`Self::add`] counted after each step against
/// [`VerifiedMetadataSegments::key_load_limit`], and then finishes it. A
/// block that two keys or two families choose is loaded once.
///
/// The caller counts each block's decoded bytes as the segment's index gives
/// them, which is less than the block cache charges for the decoded block
/// (see [`HeapBytes`](crate::heap_bytes::HeapBytes)). It holds the index of
/// each segment that it chose blocks in until it finishes. Each index is the
/// `Arc` that the block cache keeps, not a copy, so the load adds memory
/// only for an index that the cache evicts before the load finishes.
#[derive(Default)]
pub(crate) struct KeyBlockLoad<'a> {
    /// The chosen blocks of each segment, by the segment's object key.
    chosen: HashMap<String, ChosenSegmentBlocks<'a>>,
}

impl<'a> KeyBlockLoad<'a> {
    /// Adds `chosen`, the blocks of one family's keys, to the load, and
    /// returns the decoded bytes of the blocks that `counted` didn't have,
    /// which it adds to `counted`.
    ///
    /// `counted` has the blocks of every load that the caller counts
    /// against one limit, by segment object key and block offset, so a
    /// block that the loads of two views over the same segments choose
    /// counts once. Each view's load still fetches the blocks that its own
    /// block cache doesn't have, so with one block cache, the second view's
    /// load finds them in the cache and sends no GET for them.
    pub(crate) fn add(
        &mut self,
        chosen: Vec<ChosenSegmentBlocks<'a>>,
        counted: &mut HashSet<(String, u64)>,
    ) -> usize {
        let mut added = 0;
        for segment in chosen {
            let object_key = metadata_segment_object_key(segment.descriptor);
            let entry =
                self.chosen
                    .entry(object_key.clone())
                    .or_insert_with(|| ChosenSegmentBlocks {
                        descriptor: segment.descriptor,
                        index: Arc::clone(&segment.index),
                        blocks: BTreeSet::new(),
                    });
            for block in segment.blocks {
                let handle = entry.index[block].block;
                if entry.blocks.insert(block) && counted.insert((object_key.clone(), handle.offset))
                {
                    added += handle.decoded_bytes as usize;
                }
            }
        }
        added
    }

    /// Fetches every chosen block that the block cache doesn't have, in
    /// ranged GETs that join blocks across small gaps, with up to
    /// [`STORE_READS_IN_FLIGHT`] GETs in flight for the whole load (see
    /// [`load_data_blocks_into_cache`]). A segment small enough to be fetched
    /// whole has all its data blocks in the block cache once
    /// [`VerifiedMetadataSegments::choose_key_blocks`] has loaded its filter
    /// or index, so the load sends no GET for it.
    pub(crate) async fn finish<S: ObjectStore + ?Sized>(
        self,
        segments: &VerifiedMetadataSegments<'_, S>,
    ) -> Result<(), ManifestLoadError> {
        let Some(segment_cache) = segments.segment_cache else {
            return Ok(());
        };
        let chosen = self
            .chosen
            .into_values()
            .map(|segment| {
                let blocks = segment
                    .blocks
                    .into_iter()
                    .map(|block| segment.index[block].clone())
                    .collect();
                (segment.descriptor, blocks)
            })
            .collect();
        load_data_blocks_into_cache(segments.store, segment_cache, chosen).await
    }
}

impl<S: ObjectStore + ?Sized> VerifiedMetadataSegments<'_, S> {
    /// Returns the most decoded bytes of blocks that one load of many keys
    /// chooses before it stops: the smaller of [`MAX_KEY_LOAD_DECODED_BYTES`]
    /// and an eighth of what the block cache keeps in memory. Without a block
    /// cache, or with one that keeps nothing, nothing could keep the blocks
    /// for the lookups, so the limit is zero and a load chooses nothing.
    pub(crate) fn key_load_limit(&self) -> usize {
        self.segment_cache.map_or(0, |cache| {
            MAX_KEY_LOAD_DECODED_BYTES.min(cache.max_memory_block_bytes() / 8)
        })
    }

    /// Returns the data blocks that lookups of `keys`, sorted, in `family`
    /// read first, without fetching a data block, for a [`KeyBlockLoad`].
    ///
    /// A lookup reads a key's rows forward from the key's lower bound, so in
    /// each run, the function considers only the segment where the key's
    /// rows start (the first segment whose key range meets the key's). It
    /// loads the filters of those segments and tests every key against them
    /// before it chooses any block. It then loads the indexes of the
    /// segments whose filters admit a key. Each of the two stages has up to
    /// [`STORE_READS_IN_FLIGHT`] loads in flight, and that limit is this
    /// call's own, so it doesn't count the GETs of another family's call or
    /// of [`KeyBlockLoad::finish`].
    ///
    /// In each segment that `runs` reads for a key and whose filter admits
    /// the key, the key's block is the one where the key's lower bound falls
    /// in the segment's index. The next block of that segment is chosen too
    /// when the key's rows can continue past the first block's last row. So
    /// a key chooses at most two blocks in each run that `runs` reads. A
    /// lookup that needs a block that isn't chosen fetches that block itself.
    /// For example, a key's rows can continue into the run's next segment,
    /// or a lookup of the newest admitted run can go on to an older run when
    /// the newer run's filter admitted the key by a false positive. Without
    /// a block cache, nothing could keep the blocks for the lookups, so the
    /// function chooses none.
    ///
    /// The function returns its errors without the checks of the read's
    /// segment keeper that a lookup's errors go through, because the caller
    /// drops them (see
    /// [`MetadataView::load_inode_rows`](crate::metadata::MetadataView::load_inode_rows)).
    pub(crate) async fn choose_key_blocks(
        &self,
        family: MetadataRowFamily,
        keys: &[LookupKey],
        runs: RunsRead,
    ) -> Result<Vec<ChosenSegmentBlocks<'_>>, ManifestLoadError> {
        let Some(segment_cache) = self.segment_cache else {
            return Ok(Vec::new());
        };
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let (candidates, key_candidates) = self.key_candidates(family, keys)?;
        // The closures take an index, not a descriptor, because the compiler
        // can't prove that a caller's boxed future is `Send` when the
        // closure's argument has a lifetime.
        let filters: Vec<_> = stream::iter(0..candidates.len())
            .map(|candidate| {
                load_segment_filter(
                    self.store,
                    Some(segment_cache),
                    &self.block_memo,
                    candidates[candidate],
                )
            })
            .buffered(STORE_READS_IN_FLIGHT)
            .try_collect()
            .await?;
        let mut chosen: Vec<Option<BTreeSet<usize>>> = vec![None; candidates.len()];
        let mut key_segments = Vec::with_capacity(keys.len());
        for (key, runs_candidates) in keys.iter().zip(&key_candidates) {
            let mut admitted = runs_candidates
                .iter()
                .copied()
                .filter(|&candidate| filters[candidate].may_contain(&key.filter_probe));
            let segments: Vec<usize> = match runs {
                RunsRead::NewestAdmitted => admitted.next().into_iter().collect(),
                RunsRead::EveryAdmitted => admitted.collect(),
            };
            for &candidate in &segments {
                chosen[candidate].get_or_insert_with(BTreeSet::new);
            }
            key_segments.push(segments);
        }
        let needed: Vec<usize> = (0..candidates.len())
            .filter(|&candidate| chosen[candidate].is_some())
            .collect();
        let indexes: HashMap<usize, Arc<Vec<SegmentIndexEntry>>> = stream::iter(needed)
            .map(|candidate| {
                let descriptor = candidates[candidate];
                async move {
                    let index = load_segment_index(
                        self.store,
                        Some(segment_cache),
                        &self.block_memo,
                        descriptor,
                    )
                    .await?;
                    Ok::<_, ManifestLoadError>((candidate, index))
                }
            })
            .buffer_unordered(STORE_READS_IN_FLIGHT)
            .try_collect()
            .await?;
        for (key, segments) in keys.iter().zip(&key_segments) {
            for &candidate in segments {
                let blocks = chosen[candidate]
                    .as_mut()
                    .expect("a key's segment has a set of chosen blocks");
                blocks.extend(key_blocks(&indexes[&candidate], key));
            }
        }
        Ok(chosen
            .into_iter()
            .enumerate()
            .filter_map(|(candidate, blocks)| {
                let blocks = blocks?;
                Some(ChosenSegmentBlocks {
                    descriptor: candidates[candidate],
                    index: Arc::clone(&indexes[&candidate]),
                    blocks,
                })
            })
            .collect())
    }

    /// Returns the segments of `family` where the rows of a key of `keys`
    /// start in some run, and for each key, the positions in that list of
    /// its segment in each run that has one, newest run first.
    #[allow(
        clippy::type_complexity,
        reason = "the candidates and each key's candidates are returned together"
    )]
    fn key_candidates(
        &self,
        family: MetadataRowFamily,
        keys: &[LookupKey],
    ) -> Result<(Vec<&MetadataSegmentRef>, Vec<Vec<usize>>), ManifestLoadError> {
        let mut candidates: Vec<&MetadataSegmentRef> = Vec::new();
        let mut key_candidates = vec![Vec::with_capacity(self.scan_runs.len()); keys.len()];
        for run in self.scan_runs.iter() {
            let family_segments =
                manifest_segment_for_family(&self.manifest_object_key, &run.segments, family)?;
            let run_start = candidates.len();
            for (key, runs_candidates) in keys.iter().zip(&mut key_candidates) {
                let Some(descriptor) = segments_in_key_range(
                    &family_segments.segments,
                    &key.lower_bound,
                    key.upper_bound.as_deref(),
                )
                .first() else {
                    continue;
                };
                // The keys are sorted, so a segment that two keys start in is
                // the last one that the run added.
                let added = candidates.len() > run_start
                    && std::ptr::eq(candidates[candidates.len() - 1], descriptor);
                if !added {
                    candidates.push(descriptor);
                }
                runs_candidates.push(candidates.len() - 1);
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
