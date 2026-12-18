//! Shared cache for decoded immutable objects.

use crate::error::CoreError;
use crate::heap_bytes::{arc_bytes, HeapBytes};
use crate::recency::Recency;
use crate::shared_check::SharedCheck;
use std::collections::HashMap;
use std::hash::Hash;
use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

pub trait DecodedBlock: Clone {
    /// The decoded bytes this value contains, charged against the cache budget.
    fn weight(&self) -> usize;
}

/// A key of a [`DecodedBlockCache`].
///
/// The cache charges each entry the heap of its key as well as the weight of
/// its value, so that a cache of small values stays within its budget.
pub trait DecodedBlockKey: Clone + Eq + Hash {
    /// Returns the heap the key owns outside its inline size, which the cache
    /// charges with the entry.
    fn heap_bytes(&self) -> usize;
}

#[derive(Debug, Clone)]
pub struct DecodedBlockCacheConfig {
    pub max_decoded_bytes: usize,
}

impl DecodedBlockCacheConfig {
    /// Returns the config of a cache with a budget of `max_decoded_bytes`.
    pub fn new(max_decoded_bytes: usize) -> Self {
        Self { max_decoded_bytes }
    }
}

/// Counters and occupancy of a [`DecodedBlockCache`].
///
/// The byte fields report what the cache charges its entries. An entry's
/// charge includes its value's weight, its key's heap, and the cache's own
/// allocation for the entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DecodedBlockCacheStats {
    pub hits: usize,
    pub misses: usize,
    pub inserts: usize,
    pub evictions: usize,
    pub evicted_decoded_bytes: usize,
    /// Entries the cache didn't keep, because each one's charge was more
    /// than the whole budget.
    pub rejections: usize,
    pub rejected_decoded_bytes: usize,
    /// The bytes that every entry in the cache is charged, in total.
    pub cached_decoded_bytes: usize,
}

/// Returns the bytes the cache allocates for one entry, apart from the
/// key's heap and the value's weight.
///
/// Each entry takes one table bucket for its key's `Arc` and its slot, with
/// the bucket's control byte, at eight buckets for every seven entries. It
/// also takes the `Arc` allocation of its key, and two recency positions of
/// a `Weak` to that `Arc` and a stamp, one live and one ghost, because
/// compaction keeps no more ghost positions than live entries in a queue
/// long enough to compact. The ghost is charged a second `Arc` allocation,
/// because a ghost whose entry has left keeps that entry's `Arc` allocation
/// (the reference counts and the key's inline bytes, but not the key's
/// heap) until compaction drops the ghost. Spare table and queue capacity
/// stay outside the budget, as allocator rounding does, so a table that
/// doubles doesn't change any entry's charge or evict an entry.
const fn entry_bytes<K, V>() -> usize {
    let bucket_bytes = size_of::<(Arc<K>, CacheSlot<V>)>() + 1;
    (bucket_bytes * 8).div_ceil(7) + 2 * arc_bytes::<K>() + 2 * size_of::<(Weak<K>, u64)>()
}

/// Returns the bytes the cache charges an entry of `block` under `key`.
pub(crate) fn charged_bytes<K: DecodedBlockKey, V: DecodedBlock>(key: &K, block: &V) -> usize {
    block
        .weight()
        .saturating_add(key.heap_bytes())
        .saturating_add(entry_bytes::<K, V>())
}

pub struct DecodedBlockCache<K, V> {
    config: DecodedBlockCacheConfig,
    inner: Mutex<Inner<K, V>>,
    stats: StatsInner,
}

/// What one insert did: whether the cache kept the entry, and the entries
/// that the insert evicted to stay within the budget.
#[derive(Debug)]
pub struct Insertion<K, V> {
    pub kept: bool,
    pub evicted: Vec<(K, V)>,
}

/// The work in flight on one key: the key's drop count and its join.
///
/// A load or a check keeps the join, and a started insert keeps the entry
/// without the join. The join goes, with its last outcome, when its last
/// load or check leaves, so a started insert can keep one drop count across
/// several joins. The entry goes when its last load, check or started insert
/// leaves.
#[derive(Debug)]
struct InFlight<V> {
    /// The join that the key's concurrent loads and checks share. A check
    /// shares its error with the callers that wait for it, and a load shares
    /// only a value.
    join: Arc<SharedCheck<Result<V, CoreError>>>,
    /// How many times an invalidation or an eviction dropped the key since
    /// the entry was created.
    drops: u64,
    /// How many started inserts keep the entry.
    starts: usize,
}

impl<V> Default for InFlight<V> {
    fn default() -> Self {
        Self {
            join: Arc::default(),
            drops: 0,
            starts: 0,
        }
    }
}

/// The drops of a key when a load or a check of that key started.
///
/// [`DecodedBlockCache::insert_if`] inserts nothing for a start that an
/// invalidation or an eviction of the key has passed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CheckStart {
    drops: u64,
}

/// The start of an insert whose value the caller produces outside
/// [`DecodedBlockCache::check_or_join`].
///
/// [`DecodedBlockCache::start_insert`] returns it, and it keeps the key's
/// in-flight entry, but not the entry's join, until it's dropped.
pub(crate) struct StartedInsert<'a, K: DecodedBlockKey, V: DecodedBlock> {
    cache: &'a DecodedBlockCache<K, V>,
    key: K,
    start: CheckStart,
}

impl<K: DecodedBlockKey, V: DecodedBlock> StartedInsert<'_, K, V> {
    /// Returns the key that the insert started for.
    pub(crate) fn key(&self) -> &K {
        &self.key
    }

    /// Returns the start, which [`DecodedBlockCache::insert_if`] takes.
    pub(crate) fn start(&self) -> CheckStart {
        self.start
    }
}

impl<K: DecodedBlockKey, V: DecodedBlock> Drop for StartedInsert<'_, K, V> {
    fn drop(&mut self) {
        let mut inner = self.cache.lock();
        inner
            .in_flight
            .get_mut(&self.key)
            .expect("a started insert keeps the in-flight entry of its key")
            .starts -= 1;
        inner.leave_in_flight(&self.key);
    }
}

/// A load's or a check's reference to the in-flight entry of a key and to
/// the entry's join.
///
/// The entry goes when its last load, check or started insert leaves, so
/// the cache keeps an entry only for a key with work in flight.
struct InFlightGuard<'a, K: DecodedBlockKey, V: DecodedBlock> {
    cache: &'a DecodedBlockCache<K, V>,
    key: &'a K,
    join: Option<Arc<SharedCheck<Result<V, CoreError>>>>,
}

impl<K: DecodedBlockKey, V: DecodedBlock> InFlightGuard<'_, K, V> {
    fn join(&self) -> &SharedCheck<Result<V, CoreError>> {
        self.join
            .as_deref()
            .expect("an in-flight guard keeps its join until it drops")
    }
}

impl<K: DecodedBlockKey, V: DecodedBlock> Drop for InFlightGuard<'_, K, V> {
    fn drop(&mut self) {
        let mut inner = self.cache.lock();
        // Release the reference under the lock so concurrent drops cannot both leave an entry.
        drop(self.join.take());
        inner.leave_in_flight(self.key);
    }
}

impl<K: std::fmt::Debug, V: std::fmt::Debug> std::fmt::Debug for DecodedBlockCache<K, V> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DecodedBlockCache")
            .field("config", &self.config)
            .field("inner", &self.inner)
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct Inner<K, V> {
    /// The entries, under keys that the recency queue refers to with a
    /// `Weak`, so a ghost position neither copies its key nor keeps the key
    /// alive after its entry leaves.
    entries: HashMap<Arc<K>, CacheSlot<V>>,
    order: Recency<Weak<K>>,
    /// The charges of the entries, in total.
    charged_bytes: usize,
    /// The keys with a load, a check or a started insert in flight (see
    /// [`InFlight`]). The engine's lock covers
    /// these with the entries, so an insert can compare a key's drops and
    /// insert in one step.
    in_flight: HashMap<K, InFlight<V>>,
}

#[derive(Debug)]
struct CacheSlot<V> {
    block: V,
    /// The bytes that the entry was charged when it was inserted.
    charged_bytes: usize,
    last_touch: u64,
}

#[derive(Debug, Default)]
struct StatsInner {
    hits: AtomicUsize,
    misses: AtomicUsize,
    inserts: AtomicUsize,
    evictions: AtomicUsize,
    evicted_decoded_bytes: AtomicUsize,
    rejections: AtomicUsize,
    rejected_decoded_bytes: AtomicUsize,
}

impl<K: DecodedBlockKey, V: DecodedBlock> DecodedBlockCache<K, V> {
    pub fn new(config: DecodedBlockCacheConfig) -> Self {
        Self {
            config,
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                order: Recency::default(),
                charged_bytes: 0,
                in_flight: HashMap::new(),
            }),
            stats: StatsInner::default(),
        }
    }

    /// Returns the budget that the cache charges its entries against.
    pub(crate) fn max_decoded_bytes(&self) -> usize {
        self.config.max_decoded_bytes
    }

    fn lock(&self) -> MutexGuard<'_, Inner<K, V>> {
        self.inner
            .lock()
            .expect("decoded block cache lock should not be poisoned")
    }

    /// Returns the value under `cache_key`, or loads it with `load` and
    /// caches it.
    ///
    /// A caller that finds the value in the cache returns it without waiting
    /// for a load of the key in flight, because the value under the key of
    /// an immutable object can't change. Concurrent callers of a missing key
    /// share one load, so a caller that arrives while a load is in flight
    /// takes the value of that load and records no lookup. A load that fails
    /// shares nothing, and the next caller loads again. A load during which
    /// an invalidation or an eviction dropped the key caches nothing, and
    /// returns its value to its callers uncached.
    pub async fn get_or_load<E, F, Fut>(&self, cache_key: &K, load: F) -> Result<V, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<V, E>>,
    {
        self.get_or_load_with_hit(cache_key, |_| {}, load).await
    }

    /// Returns the value under `cache_key` like [`Self::get_or_load`], and
    /// calls `hit` with the value when the caller finds it in the cache.
    ///
    /// A cache with a second tier uses `hit` to mark the value recently used
    /// in that tier too. `hit` runs after the cache's lock is released.
    pub(crate) async fn get_or_load_with_hit<E, H, F, Fut>(
        &self,
        cache_key: &K,
        hit: H,
        load: F,
    ) -> Result<V, E>
    where
        H: FnOnce(&V),
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<V, E>>,
    {
        if let Some(value) = self.find_hit(cache_key) {
            hit(&value);
            return Ok(value);
        }
        let guard = self.join(cache_key);
        guard
            .join()
            .load(
                || {
                    let value = self.get(cache_key)?;
                    hit(&value);
                    Some(value)
                },
                || {
                    let start = self.start(cache_key);
                    async move {
                        let block = load().await?;
                        self.insert_entry(cache_key.clone(), block.clone(), Some(start), None);
                        Ok(block)
                    }
                },
            )
            .await
    }

    /// Returns `current()`, or the outcome of a check of `key` that the
    /// concurrent callers of `key` share, as [`SharedCheck::run`] describes.
    ///
    /// A caller waits for the check in flight, and then returns `current()`
    /// when it's `Some`, or else the outcome of a check that started after
    /// the caller arrived, or else the outcome of `check`, which it runs.
    /// So a wave of concurrent callers costs at most two checks. `check`
    /// receives the start of the check, which it passes to
    /// [`Self::insert_if`] with the value that it inserts.
    pub(crate) async fn check_or_join<F, Fut>(
        &self,
        key: &K,
        current: impl FnOnce() -> Option<V>,
        check: F,
    ) -> Result<V, CoreError>
    where
        F: FnOnce(CheckStart) -> Fut,
        Fut: std::future::Future<Output = Result<V, CoreError>>,
    {
        let guard = self.join(key);
        guard
            .join()
            .run(|| current().map(Ok), || check(self.start(key)))
            .await
    }

    /// Returns the start of an insert of `key` whose value the caller
    /// produces outside [`Self::check_or_join`].
    ///
    /// The value can be one that the caller publishes itself. The returned
    /// start keeps the key's in-flight entry until it's dropped, so an
    /// invalidation or an eviction of the key after this call is counted
    /// against it, and [`Self::insert_if`] with its start inserts nothing.
    /// The start shares no check, so a concurrent [`Self::check_or_join`] of
    /// the key neither waits for it nor takes anything from it.
    pub(crate) fn start_insert(&self, key: K) -> StartedInsert<'_, K, V> {
        let mut inner = self.lock();
        let entry = inner.in_flight.entry(key.clone()).or_default();
        entry.starts += 1;
        let start = CheckStart { drops: entry.drops };
        drop(inner);
        StartedInsert {
            cache: self,
            key,
            start,
        }
    }

    /// Returns a reference to the in-flight entry of `key`, creating the
    /// entry when the key has none.
    fn join<'a>(&'a self, key: &'a K) -> InFlightGuard<'a, K, V> {
        let mut inner = self.lock();
        let entry = inner.in_flight.entry(key.clone()).or_default();
        InFlightGuard {
            cache: self,
            key,
            join: Some(Arc::clone(&entry.join)),
        }
    }

    /// Returns the start of a load or a check of `key`, whose caller keeps
    /// the key's in-flight entry.
    fn start(&self, key: &K) -> CheckStart {
        let drops = self
            .lock()
            .in_flight
            .get(key)
            .expect("a load or a check keeps the in-flight entry of its key")
            .drops;
        CheckStart { drops }
    }

    /// Counts the entries that the cache keeps.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().entries.len()
    }

    /// Counts the keys with a load, a check or a started insert in flight.
    #[cfg(test)]
    pub(crate) fn in_flight_len(&self) -> usize {
        self.lock().in_flight.len()
    }

    pub fn stats(&self) -> DecodedBlockCacheStats {
        let inner = self.lock();
        DecodedBlockCacheStats {
            hits: self.stats.hits.load(Ordering::Relaxed),
            misses: self.stats.misses.load(Ordering::Relaxed),
            inserts: self.stats.inserts.load(Ordering::Relaxed),
            evictions: self.stats.evictions.load(Ordering::Relaxed),
            evicted_decoded_bytes: self.stats.evicted_decoded_bytes.load(Ordering::Relaxed),
            rejections: self.stats.rejections.load(Ordering::Relaxed),
            rejected_decoded_bytes: self.stats.rejected_decoded_bytes.load(Ordering::Relaxed),
            cached_decoded_bytes: inner.charged_bytes,
        }
    }

    /// Returns the value under `key`, marks it recently used, and records a
    /// hit or a miss.
    ///
    /// A disabled cache returns `None` and records neither a hit nor a miss.
    pub fn get(&self, key: &K) -> Option<V> {
        let value = self.find_hit(key);
        if value.is_none() {
            self.record_miss();
        }
        value
    }

    /// Returns the value under `key`, marks it recently used, and records a
    /// hit, or returns `None` and records nothing.
    ///
    /// [`Self::get_or_load_with_hit`] looks here before it joins the key's
    /// load, and a lookup that misses records its miss when it looks again
    /// with [`Self::get`] under the key's in-flight entry, so it records one
    /// miss.
    fn find_hit(&self, key: &K) -> Option<V> {
        if self.disabled() {
            return None;
        }
        let mut inner = self.lock();
        let (key, block) = inner
            .entries
            .get_key_value(key)
            .map(|(key, slot)| (Arc::clone(key), slot.block.clone()))?;
        inner.touch(&key);
        self.stats.hits.fetch_add(1, Ordering::Relaxed);
        Some(block)
    }

    /// Returns a cached value without touching its recency or counting a
    /// hit or a miss.
    pub fn peek(&self, key: &K) -> Option<V> {
        self.lock().entries.get(key).map(|slot| slot.block.clone())
    }

    /// Marks the value under `key` recently used without recording a hit or
    /// a miss, and returns whether the cache keeps the key.
    pub fn touch(&self, key: &K) -> bool {
        let mut inner = self.lock();
        let Some(key) = inner
            .entries
            .get_key_value(key)
            .map(|(key, _)| Arc::clone(key))
        else {
            return false;
        };
        inner.touch(&key);
        true
    }

    /// Records a hit for a lookup whose caller found an entry with
    /// [`Self::peek`] and could use it.
    ///
    /// A disabled cache records nothing.
    pub fn record_hit(&self) {
        if !self.disabled() {
            self.stats.hits.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records a miss for a lookup whose caller found an entry with
    /// [`Self::peek`] but can't use it, such as a prefix of an object that's
    /// shorter than a read needs.
    ///
    /// A disabled cache records nothing.
    pub fn record_miss(&self) {
        if !self.disabled() {
            self.stats.misses.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Inserts `block` under `key`, then evicts the least recently used
    /// entries until the cache is within its budget again.
    ///
    /// Returns whether the cache kept the entry. A disabled cache keeps
    /// nothing. The cache also doesn't keep an entry whose charge is more
    /// than the whole budget, because inserting it would evict every other
    /// entry first and then the entry itself. When the cache doesn't keep
    /// the entry, the entry that the key already had stays.
    pub fn insert(&self, key: K, block: V) -> bool {
        self.insert_entry(key, block, None, None)
    }

    /// Inserts like [`Self::insert`], and returns the entries that the
    /// insert evicted, so the caller can release what each one refers to
    /// (such as a file) after the cache's lock is released.
    pub fn insert_evicting(&self, key: K, block: V) -> Insertion<K, V> {
        let mut evicted = Vec::new();
        let kept = self.insert_entry(key, block, None, Some(&mut evicted));
        Insertion { kept, evicted }
    }

    /// Inserts like [`Self::insert`], unless `start` is the start of a load
    /// that an invalidation or an eviction of `key` has passed, and adds the
    /// entries that the insert evicted to `evicted`, if it's given.
    fn insert_entry(
        &self,
        key: K,
        block: V,
        start: Option<CheckStart>,
        evicted: Option<&mut Vec<(K, V)>>,
    ) -> bool {
        if self.disabled() {
            return false;
        }
        let entry_charge = match self.entry_charge(&key, &block) {
            Ok(entry_charge) => entry_charge,
            Err(charged_bytes) => {
                self.record_rejection(charged_bytes);
                return false;
            }
        };
        let mut dropped = Vec::new();
        let kept = {
            let mut inner = self.lock();
            if start.is_some_and(|start| inner.dropped_since(&key, start)) {
                return false;
            }
            self.put(&mut inner, key, block, entry_charge, evicted, &mut dropped)
        };
        drop(dropped);
        kept
    }

    /// Inserts `value` under `key` if the key has no entry or `newer`
    /// returns true for the key's entry, and returns the key's entry when
    /// `newer` returns false.
    ///
    /// The cache's lock covers the comparison and the insert, so values that
    /// replace each other in an order (such as a namespace's heads) never
    /// replace a newer value. (`newer` runs under that lock, so it compares
    /// the two values and does nothing else.)
    ///
    /// `start` is the start of the load or the check that produced `value`,
    /// if one did. If an invalidation or an eviction dropped the key since
    /// then, `value` might be older than the value that was dropped, so
    /// nothing is inserted.
    ///
    /// A disabled cache keeps nothing. If `newer` accepts `value` but
    /// `value` is heavier than the whole budget, the key's older entry goes
    /// too, and the key is dropped for the loads and checks in flight, as
    /// [`Self::invalidate`] drops it. So no read takes the older value, and
    /// no load that started before this insert installs an older value
    /// afterwards.
    pub(crate) fn insert_if(
        &self,
        key: K,
        value: V,
        start: Option<CheckStart>,
        newer: impl FnOnce(&V) -> bool,
    ) -> Option<V> {
        if self.disabled() {
            return None;
        }
        let entry_charge = self.entry_charge(&key, &value);
        let mut dropped = Vec::new();
        let existing = {
            let mut inner = self.lock();
            if start.is_some_and(|start| inner.dropped_since(&key, start)) {
                return None;
            }
            if let Some(cached) = inner.entries.get(&key).map(|slot| &slot.block) {
                if !newer(cached) {
                    return Some(cached.clone());
                }
            }
            match entry_charge {
                Ok(entry_charge) => {
                    self.put(&mut inner, key, value, entry_charge, None, &mut dropped);
                }
                Err(charged_bytes) => {
                    if let Some(slot) = inner.drop_key(&key) {
                        dropped.push(slot.block);
                    }
                    self.record_rejection(charged_bytes);
                }
            }
            None
        };
        drop(dropped);
        existing
    }

    /// Replaces the entry under `key` with the value that `change` returns
    /// for it when `keep` accepts the entry, and otherwise drops the key as
    /// [`Self::invalidate`] does.
    ///
    /// The cache's lock covers reading the entry and replacing or dropping
    /// it, so a value derived from an entry that an invalidation or an
    /// eviction dropped is never inserted, and an entry that another caller
    /// installed meanwhile is judged by `keep` too. (`keep` and `change` run
    /// under that lock, so they compare and combine values and do nothing
    /// else.) `change` returns `None` to keep the entry. A value heavier than
    /// the whole budget drops the key, as [`Self::insert_if`] does.
    pub(crate) fn replace_or_invalidate(
        &self,
        key: &K,
        keep: impl FnOnce(&V) -> bool,
        change: impl FnOnce(&V) -> Option<V>,
    ) where
        K: Clone,
    {
        let mut dropped = Vec::new();
        {
            let mut inner = self.lock();
            match inner.entries.get(key).map(|slot| slot.block.clone()) {
                Some(cached) if keep(&cached) => {
                    if let Some(value) = change(&cached) {
                        match self.entry_charge(key, &value) {
                            Ok(entry_charge) => {
                                self.put(
                                    &mut inner,
                                    key.clone(),
                                    value,
                                    entry_charge,
                                    None,
                                    &mut dropped,
                                );
                            }
                            Err(charged_bytes) => {
                                dropped.extend(inner.drop_key(key).map(|slot| slot.block));
                                self.record_rejection(charged_bytes);
                            }
                        }
                    }
                }
                _ => dropped.extend(inner.drop_key(key).map(|slot| slot.block)),
            }
        }
        drop(dropped);
    }

    /// Returns the charge of an entry of `block` under `key`, or the bytes
    /// that the entry would have been charged if that's more than the whole
    /// budget.
    fn entry_charge(&self, key: &K, block: &V) -> Result<usize, usize> {
        let entry_charge = charged_bytes(key, block);
        if entry_charge > self.config.max_decoded_bytes {
            return Err(entry_charge);
        }
        Ok(entry_charge)
    }

    /// Puts `block` under `key` in place of the key's entry, evicts the
    /// least recently used entries until the cache is within its budget
    /// again, and returns whether the cache kept the new entry.
    ///
    /// Evicted entries go into `evicted` if it's given, and any replaced or
    /// unreturned evicted values are pushed into `dropped` so the caller can
    /// free them after releasing the cache lock.
    fn put(
        &self,
        inner: &mut Inner<K, V>,
        key: K,
        block: V,
        entry_charge: usize,
        evicted: Option<&mut Vec<(K, V)>>,
        dropped: &mut Vec<V>,
    ) -> bool {
        // A replaced entry's ghost positions point to its key, so the new
        // entry keeps that key instead of allocating another.
        let key = match inner.entries.remove_entry(&key) {
            Some((stored_key, previous)) => {
                inner.charged_bytes = inner.charged_bytes.saturating_sub(previous.charged_bytes);
                dropped.push(previous.block);
                stored_key
            }
            None => Arc::new(key),
        };
        inner.entries.insert(
            Arc::clone(&key),
            CacheSlot {
                block,
                charged_bytes: entry_charge,
                last_touch: 0,
            },
        );
        inner.charged_bytes = inner.charged_bytes.saturating_add(entry_charge);
        inner.touch(&key);
        self.stats.inserts.fetch_add(1, Ordering::Relaxed);
        self.evict_over_budget(inner, evicted, dropped);
        inner.entries.contains_key(&key)
    }

    /// Drops one entry without counting an eviction.
    ///
    /// A load or a check of the key in flight inserts nothing afterwards,
    /// even when the cache had no entry for the key, because it might have
    /// started before the change that the invalidation is for.
    pub fn invalidate(&self, key: &K) {
        let removed = self.lock().drop_key(key);
        drop(removed);
    }

    fn disabled(&self) -> bool {
        self.config.max_decoded_bytes == 0
    }

    fn evict_over_budget(
        &self,
        inner: &mut Inner<K, V>,
        mut evicted: Option<&mut Vec<(K, V)>>,
        dropped: &mut Vec<V>,
    ) {
        while inner.charged_bytes > self.config.max_decoded_bytes {
            let Inner { entries, order, .. } = &mut *inner;
            let Some(candidate) = order.pop_oldest(|key, stamp| slot_is_live(entries, key, stamp))
            else {
                break;
            };
            let candidate = candidate
                .upgrade()
                .expect("the table keeps the key of a live position");
            let slot = inner
                .drop_key(&candidate)
                .expect("a live position's key is in the table");
            self.record_eviction(slot.charged_bytes);
            if let Some(evicted) = evicted.as_deref_mut() {
                evicted.push((K::clone(&candidate), slot.block));
            } else {
                dropped.push(slot.block);
            }
        }
    }

    /// Records an entry that the cache didn't keep, charged
    /// `charged_bytes`.
    pub fn record_rejection(&self, charged_bytes: usize) {
        self.stats.rejections.fetch_add(1, Ordering::Relaxed);
        self.stats
            .rejected_decoded_bytes
            .fetch_add(charged_bytes, Ordering::Relaxed);
    }

    fn record_eviction(&self, decoded_bytes: usize) {
        self.stats.evictions.fetch_add(1, Ordering::Relaxed);
        self.stats
            .evicted_decoded_bytes
            .fetch_add(decoded_bytes, Ordering::Relaxed);
    }
}

impl<K: DecodedBlockKey, V> Inner<K, V> {
    /// Returns whether an invalidation or an eviction dropped `key` since
    /// `start`, or whether the key's in-flight entry is gone.
    fn dropped_since(&self, key: &K, start: CheckStart) -> bool {
        self.in_flight
            .get(key)
            .is_none_or(|entry| entry.drops != start.drops)
    }

    /// Releases what no caller of `key` keeps any more: the key's in-flight
    /// entry when no load, check or started insert keeps it, or else the
    /// join, with its last outcome, when no load or check keeps it.
    fn leave_in_flight(&mut self, key: &K) {
        let entry = self
            .in_flight
            .get_mut(key)
            .expect("a caller keeps the in-flight entry of its key until it leaves");
        // A load or a check that still shares the join keeps both.
        let Some(join) = Arc::get_mut(&mut entry.join) else {
            return;
        };
        if entry.starts > 0 {
            *join = SharedCheck::default();
            return;
        }
        self.in_flight.remove(key);
    }

    /// Records that `key` was dropped, for the loads and checks of the key
    /// in flight.
    fn count_drop(&mut self, key: &K) {
        if let Some(entry) = self.in_flight.get_mut(key) {
            entry.drops += 1;
        }
    }

    /// Removes and returns the key's entry, if it has one, and records the
    /// drop for the loads and checks of the key in flight.
    ///
    /// The table keeps its buckets and the queue keeps its ghost positions
    /// when entries leave, so removing the last entry replaces both with
    /// empty ones, and an emptied cache allocates nothing.
    fn drop_key(&mut self, key: &K) -> Option<CacheSlot<V>> {
        self.count_drop(key);
        let slot = self.entries.remove(key)?;
        self.charged_bytes = self.charged_bytes.saturating_sub(slot.charged_bytes);
        if self.entries.is_empty() {
            self.entries = HashMap::new();
            self.order = Recency::default();
        }
        Some(slot)
    }

    fn touch(&mut self, key: &Arc<K>) {
        let stamp = self.order.touch(Arc::downgrade(key));
        if let Some(slot) = self.entries.get_mut(key) {
            slot.last_touch = stamp;
        }
        let entries = &self.entries;
        self.order.compact(entries.len(), |key, stamp| {
            slot_is_live(entries, key, stamp)
        });
    }
}

/// Returns whether the position of `key` stamped `stamp` is its entry's
/// live position.
///
/// A key that no longer upgrades belongs to an entry that left the table,
/// so its position is a ghost.
fn slot_is_live<K: Eq + Hash, V>(
    entries: &HashMap<Arc<K>, CacheSlot<V>>,
    key: &Weak<K>,
    stamp: u64,
) -> bool {
    key.upgrade().is_some_and(|key| {
        entries
            .get(&key)
            .is_some_and(|slot| slot.last_touch == stamp)
    })
}

impl DecodedBlockKey for String {
    fn heap_bytes(&self) -> usize {
        HeapBytes::heap_bytes(self)
    }
}

impl<A: DecodedBlockKey, B: DecodedBlockKey> DecodedBlockKey for (A, B) {
    fn heap_bytes(&self) -> usize {
        DecodedBlockKey::heap_bytes(&self.0) + DecodedBlockKey::heap_bytes(&self.1)
    }
}

impl<A: DecodedBlockKey, B: DecodedBlockKey, C: DecodedBlockKey> DecodedBlockKey for (A, B, C) {
    fn heap_bytes(&self) -> usize {
        DecodedBlockKey::heap_bytes(&self.0)
            + DecodedBlockKey::heap_bytes(&self.1)
            + DecodedBlockKey::heap_bytes(&self.2)
    }
}

/// The scope under which a shared cache keeps one runtime's namespace heads,
/// WAL-tail projections, and completed upload sessions.
///
/// The cache mints one scope per runtime, so no runtime reads those entries
/// of another runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheScope(u64);

impl CacheScope {
    pub fn new(value: u64) -> Self {
        Self(value)
    }
}

impl DecodedBlockKey for CacheScope {
    fn heap_bytes(&self) -> usize {
        0
    }
}

/// The scope under which a shared cache keeps the segment blocks, manifests,
/// and content objects read from one object store.
///
/// The cache mints one scope per object store, and every runtime over that
/// object store reads under that scope. Runtimes over one object store can
/// share these entries because all of these objects are immutable, and
/// each object key identifies one object within one object store. Two object
/// stores can contain different objects under the same key (for example, the
/// first manifest of a namespace with the same ID), so the cache keys every
/// entry by the object store's scope as well.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ObjectStoreScope(u64);

impl ObjectStoreScope {
    pub fn new(value: u64) -> Self {
        Self(value)
    }
}

impl DecodedBlockKey for ObjectStoreScope {
    fn heap_bytes(&self) -> usize {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::{
        charged_bytes, DecodedBlock, DecodedBlockCache, DecodedBlockCacheConfig, DecodedBlockKey,
    };
    use crate::heap_bytes::HeapBytes;
    use bytes::Bytes;
    use futures::{poll, FutureExt};
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_objectstore::ObjectStore;
    use loonfs_objectstore::ObjectStoreExtension;
    use loonfs_test_support::stores::{
        BlockingStore, KeyPredicate, OperationSelector, RecordingStore,
    };
    use loonfs_types::MetadataSegmentId;
    use std::pin::pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Clone)]
    struct Block(usize);

    impl DecodedBlock for Block {
        fn weight(&self) -> usize {
            self.0
        }
    }

    impl DecodedBlockKey for MetadataSegmentId {
        fn heap_bytes(&self) -> usize {
            HeapBytes::heap_bytes(self)
        }
    }

    #[tokio::test]
    async fn cancelled_loads_release_entries_after_the_last_waiter_leaves() {
        for max_decoded_bytes in [0, 1_024] {
            let cache = DecodedBlockCache::new(DecodedBlockCacheConfig::new(max_decoded_bytes));
            let directory = tempfile::tempdir().expect("temporary directory");
            let store = RecordingStore::new(
                BlockingStore::new(
                    LocalFsStore::new(directory.path()).expect("local store"),
                    KeyPredicate::any(),
                    OperationSelector::Get,
                ),
                KeyPredicate::any(),
            );
            let keys: Vec<_> = (0..64)
                .map(|index| {
                    MetadataSegmentId::parse(format!("seg_{index:026}")).expect("segment id")
                })
                .collect();
            let mut loads = Vec::new();
            for key in &keys {
                store.inner().arm();
                // These polls and the store calls between the two passes spend
                // the test task's tokio budget (the operations it completes
                // between yields), and past it a poll returns pending at the
                // cache's free lock before the GET. Outside the budget, one
                // poll takes each load to the parked GET.
                let mut load = Box::pin(tokio::task::unconstrained(
                    cache.get_or_load(key, || async {
                        store.get(key.as_str(), None).await.map(|_| Block(1))
                    }),
                ));
                assert!(poll!(load.as_mut()).is_pending());
                assert!(poll!(pin!(store.inner().wait_until_blocked())).is_ready());
                loads.push(load);
            }
            assert_eq!(cache.in_flight_len(), keys.len());
            drop(loads);
            assert_eq!(cache.in_flight_len(), 0);

            let key = &keys[0];
            store
                .put_if_absent(key.as_str(), Bytes::from_static(b"block"))
                .await
                .expect("write block");
            let load = || {
                cache.get_or_load(key, || async {
                    store
                        .get(key.as_str(), None)
                        .await
                        .map(|body| Block(body.expect("block should exist").len()))
                })
            };
            let mut driver = Box::pin(load());
            let mut waiter = Box::pin(load());
            assert!(poll!(driver.as_mut()).is_pending());
            assert!(poll!(waiter.as_mut()).is_pending());
            drop(waiter);
            assert_eq!(cache.in_flight_len(), 1);

            let misses = cache.stats().misses;
            let mut waiter = Box::pin(load());
            assert!(poll!(waiter.as_mut()).is_pending());
            drop(driver);
            assert_eq!(cache.in_flight_len(), 1);
            assert!(poll!(waiter.as_mut()).is_pending());
            let mut newcomer = Box::pin(load());
            assert!(poll!(newcomer.as_mut()).is_pending());

            store.inner().release();
            let (waiter, newcomer) = futures::join!(waiter, newcomer);
            assert_eq!(waiter.expect("remaining waiter should finish").0, 5);
            assert_eq!(newcomer.expect("new waiter should finish").0, 5);
            assert_eq!(store.counts().gets, 1);
            let waiter_misses = usize::from(max_decoded_bytes > 0);
            assert_eq!(cache.stats().misses - misses, waiter_misses);
            assert_eq!(cache.in_flight_len(), 0);
        }
    }

    /// Checks that a lookup of a cached key returns the value on its first
    /// poll and records one hit, however many lookups the task has run
    /// without yielding, and that the load of a missing key records one
    /// miss.
    ///
    /// A lookup that waited for the lock of the key's in-flight entry would
    /// spend the task's cooperative budget (128 operations between yields),
    /// and past that budget it would return pending even though no other
    /// caller had the lock.
    #[tokio::test]
    async fn a_cached_value_is_returned_without_waiting() {
        const LOOKUPS: usize = 4_096;
        let cache = DecodedBlockCache::new(DecodedBlockCacheConfig::new(1_024));
        let key = "a".to_owned();
        let loaded = cache
            .get_or_load(&key, || async { Ok::<_, String>(Block(7)) })
            .await;
        assert_eq!(loaded.expect("the load").0, 7);
        for lookup in 0..LOOKUPS {
            let found = cache
                .get_or_load(&key, || async {
                    Err::<Block, _>("a cached key loads nothing".to_owned())
                })
                .now_or_never()
                .unwrap_or_else(|| panic!("lookup {lookup} returned pending"));
            assert_eq!(found.expect("the cached value").0, 7);
        }
        let stats = cache.stats();
        assert_eq!((stats.hits, stats.misses), (LOOKUPS, 1));
    }

    /// Checks that a load during which an invalidation or an eviction drops
    /// its key returns its value to its callers uncached, and that the next
    /// call loads the key afresh and caches it.
    #[tokio::test]
    async fn a_load_whose_key_is_dropped_while_it_runs_caches_nothing() {
        let (key, other) = ("a".to_owned(), "b".to_owned());
        let invalidate = |cache: &DecodedBlockCache<String, Block>| cache.invalidate(&key);
        let evict = |cache: &DecodedBlockCache<String, Block>| {
            assert!(cache.insert(key.clone(), Block(10)));
            assert!(cache.insert(other.clone(), Block(10)));
            assert!(
                cache.peek(&key).is_none(),
                "the second insert evicts the key"
            );
        };
        for drop_key in [
            &invalidate as &dyn Fn(&DecodedBlockCache<String, Block>),
            &evict,
        ] {
            let budget = charged_bytes(&key, &Block(10));
            let cache = DecodedBlockCache::new(DecodedBlockCacheConfig::new(budget));
            let loads = AtomicUsize::new(0);
            let (release, released) = tokio::sync::watch::channel(false);
            let load = || {
                cache.get_or_load(&key, || async {
                    loads.fetch_add(1, Ordering::SeqCst);
                    released
                        .clone()
                        .wait_for(|released| *released)
                        .await
                        .expect("the test keeps the sender");
                    Ok::<_, String>(Block(7))
                })
            };
            let mut first = pin!(load());
            assert!(poll!(first.as_mut()).is_pending());
            let mut waiter = pin!(load());
            assert!(poll!(waiter.as_mut()).is_pending());
            drop_key(&cache);
            release.send(true).expect("the load waits for the release");
            let (first, waiter) = futures::join!(first, waiter);
            assert_eq!((first.expect("first").0, waiter.expect("waiter").0), (7, 7));
            assert_eq!(
                loads.load(Ordering::SeqCst),
                1,
                "the waiter takes the value"
            );
            assert!(cache.peek(&key).is_none(), "the load caches nothing");
            load().await.expect("the next load");
            assert_eq!(loads.load(Ordering::SeqCst), 2);
            assert_eq!(cache.peek(&key).map(|block| block.0), Some(7));
        }
    }

    /// Checks that entries whose values weigh nothing are charged their keys
    /// and the cache's own allocation, so a budget that fits a few of them
    /// keeps that many and evicts the rest.
    #[test]
    fn entries_with_weightless_values_are_charged_and_evicted() {
        let keys: Vec<String> = (0..32).map(|index| format!("key {index:02}")).collect();
        let charge = charged_bytes(&keys[0], &Block(0));
        let budget = 1_024;
        let cache = DecodedBlockCache::new(DecodedBlockCacheConfig::new(budget));
        let key_count = keys.len();
        for key in keys {
            assert!(cache.insert(key, Block(0)));
        }
        let live_entries = cache.len();
        let stats = cache.stats();
        assert_eq!(live_entries, budget / charge);
        assert_eq!(stats.evictions, key_count - live_entries);
        assert_eq!(stats.cached_decoded_bytes, live_entries * charge);
    }

    /// Checks that an entry whose charge is more than the whole budget isn't
    /// kept, that the entries already in the cache stay, and that the stats
    /// record the rejection and its charge.
    #[test]
    fn an_entry_heavier_than_the_budget_is_rejected_without_evictions() {
        let cache = DecodedBlockCache::new(DecodedBlockCacheConfig::new(1_000));
        let (kept, heavy) = ("kept".to_owned(), "heavy".to_owned());
        assert!(cache.insert(kept.clone(), Block(100)));
        // The value alone fits the budget, but its key and the cache's own
        // allocation for the entry don't.
        assert!(!cache.insert(heavy.clone(), Block(1_000)));
        assert!(cache.peek(&kept).is_some());
        assert!(cache.peek(&heavy).is_none());

        let stats = cache.stats();
        let rejected_bytes = charged_bytes(&heavy, &Block(1_000));
        assert_eq!(
            (stats.inserts, stats.evictions, stats.rejections),
            (1, 0, 1)
        );
        assert_eq!(stats.rejected_decoded_bytes, rejected_bytes);
        assert_eq!(
            stats.cached_decoded_bytes,
            charged_bytes(&kept, &Block(100))
        );
    }

    /// Checks that a cache of small entries, whose table grows through
    /// several resizes, evicts nothing until its entries' charges reach the
    /// budget, and then evicts one entry for each insert.
    #[test]
    fn small_entries_are_evicted_one_per_insert_from_the_budget_on() {
        const ENTRIES: usize = 1_000;
        let keys: Vec<_> = (0..4 * ENTRIES)
            .map(|index| MetadataSegmentId::parse(format!("seg_{index:026}")).expect("segment id"))
            .collect();
        // Every key is 30 characters long, so every entry is charged the same.
        let budget = ENTRIES * charged_bytes(&keys[0], &Block(32));
        let cache = DecodedBlockCache::new(DecodedBlockCacheConfig::new(budget));
        let (mut capacity, mut resizes) = (0, 0);
        for (inserted, key) in (1..).zip(keys) {
            let evictions = cache.stats().evictions;
            assert!(cache.insert(key, Block(32)));
            let evicted = cache.stats().evictions - evictions;
            assert!(
                evicted <= usize::from(inserted > ENTRIES),
                "insert {inserted} evicted {evicted} entries"
            );
            let grown = cache.inner.lock().expect("cache lock").entries.capacity();
            if grown > capacity {
                capacity = grown;
                resizes += 1;
            }
        }
        assert!(resizes >= 8, "the table grew {resizes} times");
        assert_eq!(cache.stats().evictions, 3 * ENTRIES);
        assert_eq!(cache.len(), ENTRIES);
    }

    /// Checks that invalidating every entry replaces the cache's table and
    /// recency queue with empty ones, so an emptied cache allocates nothing.
    #[test]
    fn invalidating_every_entry_releases_the_table_and_the_queue() {
        let keys: Vec<String> = (0..1_000).map(|index| format!("key {index:03}")).collect();
        let cache = DecodedBlockCache::new(DecodedBlockCacheConfig::new(1024 * 1024));
        for key in &keys {
            assert!(cache.insert(key.clone(), Block(1)));
            assert!(cache.get(key).is_some(), "the hit leaves a ghost position");
        }
        for key in &keys {
            cache.invalidate(key);
        }
        let inner = cache.inner.lock().expect("cache lock");
        assert_eq!((inner.entries.capacity(), inner.order.positions()), (0, 0));
    }

    /// Checks that the ghost positions of an invalidated key don't keep the
    /// key alive, and that compaction on the next touch drops them.
    #[test]
    fn ghost_positions_of_an_invalidated_key_keep_nothing_alive() {
        let others: Vec<String> = (0..16).map(|index| format!("key {index:02}")).collect();
        let key = "invalidated".to_owned();
        let cache = DecodedBlockCache::new(DecodedBlockCacheConfig::new(1024 * 1024));
        for other in &others {
            assert!(cache.insert(other.clone(), Block(1)));
        }
        assert!(cache.insert(key.clone(), Block(1)));
        // The 15 ghost positions that the hits leave don't outnumber the 17
        // live entries, so the queue doesn't compact.
        for _ in 0..15 {
            assert!(cache.get(&key).is_some());
        }
        let stored = Arc::downgrade(
            cache
                .inner
                .lock()
                .expect("cache lock")
                .entries
                .get_key_value(&key)
                .expect("the key's entry")
                .0,
        );

        cache.invalidate(&key);
        assert!(stored.upgrade().is_none(), "a ghost position keeps the key");
        assert_eq!(
            cache.inner.lock().expect("cache lock").order.positions(),
            others.len() + 16,
            "the key's 16 positions stay in the queue as ghosts"
        );

        // The touch leaves a 17th ghost, which outnumbers the 16 live
        // entries.
        assert!(cache.get(&others[0]).is_some());
        assert_eq!(
            cache.inner.lock().expect("cache lock").order.positions(),
            others.len(),
            "compaction drops every ghost"
        );
    }
}
