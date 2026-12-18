//! One source of truth for publication, provider, and garbage-collection
//! timing bounds.
//!
//! The GC grace window's safety proof (format spec, Appendix C) is a set of
//! inequalities over these constants: every publication measures itself
//! against a budget here and refuses to publish its manifest once the
//! budget is spent, provider operations consume one deadline across retries,
//! and the publication completion bound is derived from those bounds plus a
//! margin for clock error and scheduling delay. Compile-time assertions keep
//! the grace window longer than that bound, and longer than a pool's read cap
//! plus the allowances that a pool's collection relies on.

use loonfs_types::duration_ms;

use loonfs_objectstore::{
    PROVIDER_ATTEMPT_TIMEOUT, PROVIDER_MAX_MULTIPART_PARTS, PROVIDER_MAX_MULTIPART_PART_BYTES,
    PROVIDER_MIN_MULTIPART_PART_BYTES, PROVIDER_OPERATION_DEADLINE,
    PROVIDER_PUBLICATION_REQUEST_BOUND,
};
use std::num::NonZeroU64;

/// Caps each Bloom filter used by compaction and content collection.
pub const MAX_BLOOM_FILTER_BYTES: usize = 64 * 1024 * 1024;

/// Most levels of the walk that builds a base compaction's kept inode filter.
///
/// The walk's stack contains at most this many directories, counting the one
/// the walk starts at. Each level of the stack keeps a directory's
/// inode ID and the row key where the walk resumes that directory, which is
/// at most about 1.6 KiB for a name key of `MAX_NAME_KEY_BYTES`, so the stack
/// takes at most about 7 MiB. A move can nest a tree deeper than any request
/// path, and a compaction whose walk would need more levels keeps every row it
/// would have tested and reports that it skipped removing hidden rows.
pub const MAX_KEPT_INODE_WALK_DEPTH: usize = 4_096;

/// Most encoded segment bytes that one fold or compaction keeps in memory
/// while the segments' puts run.
///
/// The `STORE_WRITES_IN_FLIGHT` count alone allows 256 MiB of 8 MiB segments,
/// and 32 MiB is about four such segments and still admits a fold's usual
/// seven small segments at once.
pub const MAX_PENDING_SEGMENT_BYTES: usize = 32 * 1024 * 1024;

/// Most stored bytes of metadata segment blocks that the SSD tier of the
/// block cache (in the `loonfs` crate) keeps in memory while they wait for
/// its writer.
///
/// An insert copies a block's stored bytes into the queue and returns, so a
/// read doesn't wait for a disk write, and an insert that finds the queue
/// full writes nothing to disk and records a rejection. One ranged GET of a
/// metadata read fetches at most 4 MiB of blocks, so 64 MiB keeps the blocks
/// of 16 such GETs while the writer catches up, and a local SSD writes
/// 64 MiB in well under a second.
pub const SSD_WRITE_QUEUE_BYTES: usize = 64 * 1024 * 1024;

/// Stored bytes of metadata segment blocks that one refill of a scan asks
/// for.
///
/// A scan asks for the next blocks of its key range, up to this many stored
/// bytes, in one refill, and every block that the refill fetches goes into
/// the block cache. The tail latency of a GET from an object store is nearly
/// flat from tens of kilobytes to about 1 MiB, so a refill of 1 MiB costs
/// about as much as a GET of one block.
pub const MAX_SCAN_REFILL_BYTES: u64 = 1024 * 1024;

/// Most decoded bytes of data blocks that one refill of a scan returns,
/// shared equally by the segments that the scan has open.
///
/// A scan with two segments open takes up to 1 MiB (16 blocks of the 64 KiB
/// data-block target) from each one in a refill. Every block that a refill
/// returns counts, whether the block cache had it or the refill fetched it,
/// so a warm scan keeps no more than a cold one. A refill that starts with a
/// cached block returns cached blocks only, and ends at the first block that
/// the cache doesn't have, so a fetch always starts a refill of its own with
/// the full budget. A refill still takes its first block when the segment's
/// share is smaller than that block, so a scan with more than 32 segments
/// open takes one block from each. Blocks of directory rows compress to about
/// 5 KB stored for each 64 KiB decoded, so this budget, not
/// [`MAX_SCAN_REFILL_BYTES`], limits how far a read-ahead refill of those
/// blocks reaches. A cold recursive page of 1,000 entries over a tree of
/// 4,368 directories sends one data GET to each segment with a 2 MiB budget.
/// On a tree of 100,000 files, an 8 MiB budget cut a recursive walk's
/// requests further, but made a cold first page of a small directory about
/// 75 ms slower, because the refill decoded blocks that the page never used.
/// Every operation that reads a namespace keeps at most this many bytes of
/// blocks for each range scan that it runs, on top of its block memo
/// ([`MAX_BLOCK_MEMO_BYTES`]).
pub const MAX_SCAN_DECODED_BYTES: usize = 2 * 1024 * 1024;

/// Most stored bytes between two data blocks that a load of the blocks of
/// many keys fetches in one ranged GET.
///
/// The load sorts the blocks it fetches from a segment by offset, and joins
/// two blocks into one GET when the blocks between them take at most this
/// many stored bytes, up to [`MAX_SCAN_REFILL_BYTES`] for the GET. The bytes
/// between the two blocks are fetched and dropped. On S3, a ranged GET of a
/// segment's data blocks took 26 to 30 ms for any size up to that 1 MiB, so
/// fetching up to 256 KiB more costs less than a second request.
pub const MAX_JOINED_READ_GAP_BYTES: u64 = 256 * 1024;

/// Most decoded bytes of data blocks that one load of the blocks of many
/// inodes' rows chooses, across its views and families, with a block cache
/// that keeps at least eight times as much in memory.
///
/// A merge loads the blocks of its next inodes' rows in every view that it
/// reads before it looks the rows up, and it reads the rows of the inodes
/// that the load covered before it loads the next ones. The load's limit is
/// the smaller of this and an eighth of what the block cache keeps in
/// memory, so 32 MiB of the default 256 MiB cache, and zero for a cache that
/// keeps nothing. The blocks have to stay a small part of the cache, or the
/// cache evicts the first blocks of a load before the lookups read them, and
/// the lookups fetch them again.
///
/// A merge's loads can put more than this limit into the cache, for four
/// reasons. After the load of a step of inodes, the merge loads their
/// ancestors' rows one level at a time, each level in loads with a limit of
/// their own, and it reads the step's states only after the last level, so
/// a step and its ancestors can take several limits. A load checks the limit after each step of
/// inodes, so it can pass the limit by one step's blocks (see
/// `INODES_PER_LOAD_STEP` in the metadata view). It counts each block's
/// decoded bytes as the segment's index gives them, which is less than the
/// cache charges for the decoded block. And it
/// doesn't count the other data blocks of a segment small enough to be
/// fetched whole, which the filter or index load inserts. The merge
/// allowance doesn't count the loaded blocks either, because they're in the
/// block cache, under the cache's own budget.
pub const MAX_KEY_LOAD_DECODED_BYTES: usize = 32 * 1024 * 1024;

/// Most inodes that one load of the blocks of many inodes' rows covers.
///
/// A merge walk reads the states of the inodes that a load covered, and
/// checks its memory as it reads them, before it loads the next ones. A
/// load of inodes that choose few or no blocks, such as inodes whose rows
/// are all in the WAL tail, never reaches
/// [`MAX_KEY_LOAD_DECODED_BYTES`], so without this count one load, and the
/// ancestor lookups that follow it, would run over every inode of the walk
/// before its first memory check. The count bounds how far the loads run
/// ahead of those checks, and 16,384 keeps a dense merge of 100,000 inodes
/// to a handful of loads.
///
/// It also bounds the ancestors whose parents one step's ancestor pass looks
/// up, across its levels and views. The pass then stops, and the walk's own
/// lookups fetch the rows of the ancestors that it didn't reach.
pub const MAX_INODES_PER_LOAD: usize = 16_384;

/// Most decoded bytes that one operation's block memo keeps: the index,
/// filter, and lookup blocks that the operation has read.
///
/// The index and filter blocks of a full metadata segment take at most about
/// 160 KiB in memory. An 8 MiB segment has about 128 data blocks of the
/// 64 KiB target, whose index entries take about 72 KiB when the rows have
/// 200-byte names, and a segment of 65,536 rows has an 80 KiB filter at 10
/// bits for each key. So the memo keeps those blocks for about 12 segments,
/// which covers a lookup in each of 7 delta runs of a family and a few base
/// runs. The memo evicts its oldest blocks past this budget, but keeps its
/// newest block even when that block alone is larger. A read inserts every
/// block that it fetches into the block cache too, so a block that the memo
/// evicted costs a cache lookup, not a GET, while the block cache still has
/// the block.
pub const MAX_BLOCK_MEMO_BYTES: usize = 2 * 1024 * 1024;

/// Most bytes that one garbage collection keeps in its live set.
///
/// The live set is the object keys that the roots protect and the
/// collection's pending decisions, and for a pool's collection also the
/// content IDs, upload records, layout segments, and extent filters.
/// A collection whose live set would exceed this budget fails with
/// `server_error`. The budget has room for about 400,000 object keys of a
/// namespace, or the extent filters of about 26 million content objects of
/// a pool at 20 bits for each object name.
pub const MAX_COLLECTION_BYTES: usize = 64 * 1024 * 1024;

/// Maximum weight of the rows that one commit request keeps from its load.
///
/// The request's caller loads the rows before the request is queued (see
/// [`crate::metadata::LoadedRows`]). An answer past the limit isn't kept,
/// and the request's plan reads that answer from the segments. The rows that
/// the load kept are charged to the request's admission, so the namespace's
/// byte limit and the budget's byte total include them, and a request whose
/// namespace or budget has no room for its rows is queued without them.
pub const MAX_LOADED_ROWS_BYTES: usize = 64 * 1024;

/// Maximum semantic operations in one explicit commit, bounding how long one
/// request can occupy the serialized publisher during planning and
/// content writes.
pub const MAX_COMMIT_OPERATIONS: usize = 4096;

/// Four MiB of event heap keeps ordinary change pages small while allowing several large commits per page.
pub const CHANGE_FEED_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// Bounds the inodes that one diff page examines.
///
/// The count includes an inode once for each commit that touched it. The diff
/// keeps what a page reads about each of those inodes until the page ends, so
/// without this bound, a page of 1,000 commits of up to
/// [`MAX_COMMIT_OPERATIONS`] operations each could keep millions. A page ends
/// after the commit that reaches the bound, so the page returns that commit
/// whole. A request that sets `split_commits` reads a commit that alone
/// touches more inodes than the bound on pages of its own, each ending at the
/// event that reaches the bound.
pub const DIFF_PAGE_TOUCHES: usize = 16_384;

/// Bounds the admission work for one commit.
pub const MAX_COMMIT_PRECONDITIONS: usize = 1024;

/// Maximum content-token or prepared-proof entries included in one explicit
/// commit, bounding preparation work for a new primary.
///
/// An oversized candidate may occupy a publisher queue slot until candidate
/// preparation rejects it.
pub const MAX_COMMIT_CONTENT_TOKENS: usize = 4096;

/// Maximum byte length of a commit's optional `message` annotation, which is
/// stored in every durable WAL record, hashed into the mutation fingerprint,
/// and replayed by the change feed.
///
/// This is the only bound on the message: no transport-level body limit is
/// relied on.
pub const MAX_COMMIT_MESSAGE_BYTES: usize = 4096;

/// Maximum attempts for a bounded compare-and-swap or allocation contention loop.
pub const MAX_CONTENTION_ATTEMPTS: usize = 8;

/// Manifest numbers that one round of a probe for newer manifests checks at
/// once.
///
/// A publication whose manifest put lost sends one HEAD request for the
/// number after the manifest that it built on. When that manifest exists, it
/// sends one HEAD request for each of the next this many numbers, all at
/// once. A basis that lags by at most this many manifests costs one window
/// more than the one HEAD request, which takes about one round trip. When
/// every number in that window exists, the probe sends rounds of this many
/// HEAD requests at doubling distances until one number is missing, and then
/// rounds of this many evenly spaced HEAD requests between the highest number
/// found and the lowest number missing, until the two are next to each other
/// (see `NamespaceStore::probe_highest_manifest_from`).
pub const MANIFEST_PROBE_WINDOW: usize = 8;

/// Unfolded WAL bytes that make a WAL fold due.
///
/// Unfolded WAL bytes are the stored sizes of the WAL objects above the
/// folded boundary, which a reader downloads to replay the tail and a writer
/// session keeps in memory. Inline content pieces travel in WAL objects, so
/// this trigger also bounds the unfolded inline bytes.
pub const FOLD_AT_WAL_BYTES: usize = 8 * 1024 * 1024;

/// Unfolded WAL objects that make a WAL fold due.
///
/// Each unfolded WAL object costs a reader one GET to replay the tail.
pub const FOLD_AT_WAL_OBJECTS: NonZeroU64 = NonZeroU64::new(256).unwrap();

/// Returns the inline content bytes that make a WAL fold due for a namespace
/// whose inline tail limit is `inline_content_tail_limit_bytes`: a quarter of the
/// limit, so 8 MiB at the default limit.
///
/// Each fold trigger sits well below its write stop, so a fold starts early
/// and commits reach the stop only when folds fall behind.
pub const fn fold_at_inline_bytes(inline_content_tail_limit_bytes: usize) -> usize {
    inline_content_tail_limit_bytes / 4
}

/// Unfolded WAL bytes at which the commit engine refuses new commits.
///
/// This write stop bounds the bytes that a reader downloads to replay the
/// tail and that a writer session keeps in memory while folds fall behind.
/// One commit can still pass it, because the stop applies to the commits
/// after the tail reaches it. A writer session keeps those commits queued
/// until its fold frees room, and returns `maintenance_required` to a commit
/// that's still waiting when the write-stop wait passes.
pub const MAX_UNFOLDED_WAL_BYTES: usize = 64 * 1024 * 1024;

/// Unfolded WAL objects at which the commit engine refuses new commits.
///
/// This write stop bounds the GETs that a replay of the tail sends, because a
/// published WAL object never leaves more than this many objects behind. A
/// writer session keeps the refused commits queued until its fold frees
/// room, and returns `maintenance_required` to a commit that's still waiting
/// when the write-stop wait passes.
pub const MAX_UNFOLDED_WAL_OBJECTS: u64 = 1_024;

/// Default of the runtime setting `inline_content_tail_limit_bytes` (32 MiB).
/// Once an unfolded tail has this many inline content bytes, the commit
/// engine refuses new commits.
///
/// This write stop counts the decoded bytes of the tail's inline pieces,
/// which a writer session keeps in memory, so it bounds that memory when the
/// pieces compress well and the stored WAL bytes stay far below
/// `MAX_UNFOLDED_WAL_BYTES`. One commit can still pass the limit, because the
/// stop applies to the commits after the tail reaches it. The setting can't
/// be smaller than the inline bytes of one WAL object
/// (`MAX_WAL_OBJECT_INLINE_CONTENT_BYTES`, 4 MiB).
pub const DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES: usize = 32 * 1024 * 1024;

/// Default of the runtime setting `inline_content_threshold_bytes` (64 KiB).
///
/// A commit includes a file of at most this many bytes inline, and a fold
/// keeps at most this many of a chain's bytes in the chain's layout row
/// before it writes them to an object.
pub const DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES: usize = 64 * 1024;

const _: () = assert!(
    DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES
        <= loonfs_types::format::wal::MAX_WAL_INLINE_CONTENT_BYTES
);

const _: () = assert!(FOLD_AT_WAL_BYTES < MAX_UNFOLDED_WAL_BYTES);
const _: () = assert!(FOLD_AT_WAL_OBJECTS.get() < MAX_UNFOLDED_WAL_OBJECTS);

/// Provider retry-admission deadline, in milliseconds. This alone does not
/// bound a final retry's backoff and request phase.
pub const PROVIDER_OPERATION_DEADLINE_MS: u64 = duration_ms(PROVIDER_OPERATION_DEADLINE);

/// One control-plane provider HTTP attempt's request timeout, in
/// milliseconds. Payload-sized conditional writes use a longer timeout.
pub const PROVIDER_ATTEMPT_TIMEOUT_MS: u64 = duration_ms(PROVIDER_ATTEMPT_TIMEOUT);

/// Allowance for publication request phases, including retry admission, final
/// backoff and a payload-sized final attempt.
///
/// Each send of a conditional publication is a single request, even when its
/// body is large.
pub const PROVIDER_PUBLICATION_REQUEST_BOUND_MS: u64 =
    duration_ms(PROVIDER_PUBLICATION_REQUEST_BOUND);

/// Self-enforced budget for one metadata publication: a fold, a compaction
/// step, a claim, a deletion, a fork installation, or a grep step.
///
/// It runs from the start of the publication, before the publisher loads the
/// manifest it builds on, until the manifest put-if-absent is initiated. A
/// publication that exceeds it aborts without publishing; its immutable outputs
/// remain unreachable garbage-collection candidates. A commit batch has the
/// same budget, from its commit time (the `committed_at_ms` that every
/// commit of the batch records, read when the batch starts) until its WAL
/// put is initiated, and a batch that exceeds it sends no WAL put (see
/// [`PUBLICATION_COMPLETION_BOUND_MS`]).
pub const METADATA_PUBLICATION_BUDGET_MS: u64 = 15 * 60 * 1000;

/// Combined allowance for age overstatement from host-to-provider or
/// host-to-host clock error, timestamp precision, and scheduling delay around
/// publication checks.
///
/// Direct expiry comparisons do not add this margin to stored deadlines.
pub const GC_SAFETY_MARGIN_MS: u64 = 5 * 60 * 1000;

const _: () = assert!(GC_SAFETY_MARGIN_MS >= 1000);

/// Longest time, with the clock allowance, from the observation that a
/// publication was planned against until the provider applies the
/// publication's put.
///
/// Every manifest put starts within the publication budget of the start of
/// its publication. Every commit batch's WAL put starts within the budget of
/// the batch's commit time, which precedes every plan of the batch, so it
/// also starts within the budget of the write of every content object that
/// the batch's plans write. The provider applies a put within
/// its request bound, so an object older than the budget plus the request
/// bound plus the clock allowance was written before any manifest or WAL put
/// still in flight was planned, and no collection deletes an object that
/// such a put is about to reference. The
/// grace window is at least this long. Collection roots only the
/// current manifest and the manifests that snapshots keep. A read whose
/// manifest a newer one replaced can find a segment collected, and then the
/// read runs again on the current manifest. A read that must outlive the current
/// manifest takes a snapshot.
pub const PUBLICATION_COMPLETION_BOUND_MS: u64 =
    METADATA_PUBLICATION_BUDGET_MS + PROVIDER_PUBLICATION_REQUEST_BOUND_MS + GC_SAFETY_MARGIN_MS;

// 15 min publication budget + 5 min request bound + 5 min margin = 25 min.
const _: () = assert!(PUBLICATION_COMPLETION_BOUND_MS == 1_500_000);
const _: () = assert!(
    PUBLICATION_COMPLETION_BOUND_MS
        > METADATA_PUBLICATION_BUDGET_MS + PROVIDER_OPERATION_DEADLINE_MS,
    "the bound keeps a margin above the budget plus the provider deadline"
);

pub use loonfs_types::limits::READ_REVALIDATION_BOUND_MS;

const _: () = assert!(
    3 * PROVIDER_PUBLICATION_REQUEST_BOUND_MS + GC_SAFETY_MARGIN_MS <= GC_GRACE_WINDOW_MS,
    "3 * PROVIDER_PUBLICATION_REQUEST_BOUND_MS + GC_SAFETY_MARGIN_MS <= GC_GRACE_WINDOW_MS: \
     the final part, precondition, and completion requests a streamed write sends after its \
     last caller byte must complete before an aborted upload's record can be removed"
);

/// Longest time, with the clock allowance, from the write of a compaction
/// unit's first output segment to the start of the put of the manifest that
/// lists the output.
///
/// A build writes its output under `segments/` as it goes, and an install
/// publishes the output at the end, so the earliest output segment is
/// unreferenced for the whole build, and a collection deletes an
/// unreferenced segment once it is older than the grace window. An install
/// enforces this budget with the provider timestamps of its outputs (see
/// [`MAX_BUILD_OUTPUT_AGE_MS`]).
pub const METADATA_COMPACTION_BUDGET_MS: u64 = 12 * 60 * 60 * 1000;

/// Greatest age of a compaction unit's oldest output segment, from its
/// provider timestamp to the writer's clock, at which the manifest
/// publication that lists the output still puts.
///
/// The publication checks this age immediately before its put. When the
/// provider applies the put, within `PROVIDER_PUBLICATION_REQUEST_BOUND_MS`,
/// a collector whose clock differs from the writer's by at most
/// `GC_SAFETY_MARGIN_MS` finds the output at most 12 hours and 5 minutes old,
/// below the grace window, so no collection deletes an output that a
/// manifest lists. With the current values the age is 11 hours and 55
/// minutes.
pub const MAX_BUILD_OUTPUT_AGE_MS: u64 = METADATA_COMPACTION_BUDGET_MS - GC_SAFETY_MARGIN_MS;

const _: () = assert!(MAX_BUILD_OUTPUT_AGE_MS == 42_900_000);
const _: () = assert!(
    MAX_BUILD_OUTPUT_AGE_MS + PROVIDER_PUBLICATION_REQUEST_BOUND_MS + GC_SAFETY_MARGIN_MS
        < GC_GRACE_WINDOW_MS
);

/// Lifetime of a direct download or direct put presigned URL.
///
/// A download URL reads the content of a revision that a view at most the
/// revalidation bound old refers to. The content of the view's current
/// revision stays referenced until the URL ends, because a retention advance
/// passes the commit that replaces the revision only once that commit is the
/// grace window old, and an assertion further down this file keeps the grace
/// window longer than the bound and this lifetime together. A URL for a
/// revision that the view already lists as replaced can stop working before
/// it expires, once a compaction removes the revision and a collection
/// deletes its content. A part presigned URL writes no object.
pub const DIRECT_TRANSFER_URL_TTL_MS: u64 = 15 * 60 * 1000;

/// Lifetime of a snapshot that LoonFS takes for one of its own operations,
/// such as the snapshot of the fork that a merge or a rebase plans from,
/// and of the content proofs of the operation's plan.
///
/// The snapshot expires after this lifetime, and the namespace's collector
/// deletes it after the grace window.
pub const OPERATION_SNAPSHOT_TTL_MS: u64 = 5 * 60 * 1000;

/// Elapsed monotonic time, from the start of a pool's collection, within
/// which the collection reads the roots of every member of the pool, or skips
/// the pool's content sweep.
///
/// An assertion below keeps this cap, the clock allowance, an operation
/// snapshot's lifetime, and the provider's request bound together shorter
/// than the grace window (format spec, "Content roots").
pub const POOL_ROOTS_READ_BUDGET_MS: u64 = 12 * 60 * 60 * 1000;

pub use loonfs_types::limits::GC_GRACE_WINDOW_MS;

const _: () = assert!(GC_GRACE_WINDOW_MS >= PUBLICATION_COMPLETION_BOUND_MS);

/// Time from the start of an embedded content write during which a commit
/// admits the object that the write stored.
///
/// No record refers to the object, so pool collection deletes it once its
/// provider age reaches the grace window, unless a commit references it. The
/// write's start is read on the writing host before the put is sent, so the
/// provider stamps the object no earlier than the moment the write started.
/// A commit checks this window immediately before its WAL put, and the
/// provider applies that put within its request bound. The writing host's
/// clock error can change by up to two clock allowances between the write's
/// start and the commit's check, and the collector's clock adds one more. The
/// assertion below keeps those terms inside the grace window, so the provider
/// applies the put before any collection that finds the object old enough to
/// delete reads the namespace's commits. With the current values the window
/// is 23 hours and 35 minutes.
pub const OWNED_STAGING_ADMISSION_WINDOW_MS: u64 =
    GC_GRACE_WINDOW_MS - PUBLICATION_COMPLETION_BOUND_MS;

const _: () = assert!(OWNED_STAGING_ADMISSION_WINDOW_MS == 84_900_000);
const _: () = assert!(
    OWNED_STAGING_ADMISSION_WINDOW_MS
        + PROVIDER_PUBLICATION_REQUEST_BOUND_MS
        + 3 * GC_SAFETY_MARGIN_MS
        <= GC_GRACE_WINDOW_MS
);

/// A merge's or a rebase's commit is applied within an operation snapshot's
/// lifetime plus the provider's request bound after the merge was prepared,
/// and a collection deletes the record of the snapshot that the plan took of
/// the fork no earlier than the grace window after that time. A pool's
/// collection that read the target before the commit was applied reads the
/// fork within this cap, while the snapshot's record still keeps the fork's
/// manifest, with the clock allowance between the hosts to spare. The same
/// margin keeps a member that's deleted after the collection starts, which is
/// retired the grace window after its deletion, and a revision that a member
/// replaces after the collection starts, which a retention advance passes the
/// grace window after the replacing commit, in the collection's reads (format
/// section 11.9).
const _: () = assert!(
    POOL_ROOTS_READ_BUDGET_MS
        + GC_SAFETY_MARGIN_MS
        + OPERATION_SNAPSHOT_TTL_MS
        + PROVIDER_PUBLICATION_REQUEST_BOUND_MS
        < GC_GRACE_WINDOW_MS
);

/// The greatest age of a commit in a namespace's WAL tail at which another
/// namespace's operation still plans from that tail.
///
/// A merge or a rebase's replay commit reads its fork's tail, and folds the
/// fork instead of planning from the tail when a commit in the tail is older
/// than this (format spec, "Cross-namespace copies and moves").
///
/// The merge's snapshot keeps the fork's manifest, not its WAL tail. A
/// revision that the plan reads from the tail, and that a later commit in
/// the tail replaced, stays in the fork until a retention advance passes the
/// replacing commit, which is at least the grace window after that commit.
/// While no commit in the tail is older than this when the merge is
/// prepared, a pool's collection that read the namespace that the merge
/// commits into before the merge's commit reads the fork before that
/// advance, by the inequality above, so the collection finds the revision's
/// layout in the fork. With the current values the limit is 11 hours and 45
/// minutes.
pub const MAX_TAIL_COMMIT_AGE_MS: u64 = GC_GRACE_WINDOW_MS
    - (POOL_ROOTS_READ_BUDGET_MS
        + GC_SAFETY_MARGIN_MS
        + OPERATION_SNAPSHOT_TTL_MS
        + PROVIDER_PUBLICATION_REQUEST_BOUND_MS);

const _: () = assert!(MAX_TAIL_COMMIT_AGE_MS == 42_300_000);

/// A retention advance moves the floor only past commits whose commit time
/// is at least the grace window old. A commit's WAL put starts within the
/// publication budget of its commit time, and the provider applies it within
/// the request bound, so with the clock allowance the commit is visible
/// within the publication completion bound of its commit time. A revision
/// that the commit replaces therefore stays referenced for at least the grace
/// window minus that bound after the replacement is visible. A view at most
/// the revalidation bound old, and a direct transfer URL that the view
/// issued, read content that was referenced when the view was checked, so
/// the revalidation bound and the URL's lifetime must fit in the grace
/// window minus the completion bound.
///
/// 25 min completion bound + 20 min revalidation + 15 min URL = 60 min, at
/// most the 24 h grace window.
const _: () = assert!(
    PUBLICATION_COMPLETION_BOUND_MS + READ_REVALIDATION_BOUND_MS + DIRECT_TRANSFER_URL_TTL_MS
        <= GC_GRACE_WINDOW_MS
);

/// Most parts one direct multipart upload may cut into. This is the
/// S3-compatible ceiling, so with the session's part size it fixes the
/// largest object that session can upload: `part_size_bytes × 10_000`.
pub const MAX_MULTIPART_PARTS: u32 = PROVIDER_MAX_MULTIPART_PARTS;

/// Smallest part size a `direct_multipart` session may be opened with.
/// Every supported provider refuses a non-final part below 5 MiB.
pub const MIN_MULTIPART_PART_BYTES: u64 = PROVIDER_MIN_MULTIPART_PART_BYTES;

/// Largest part size a `direct_multipart` session may be opened with.
/// Every supported provider refuses a part above 5 GiB.
pub const MAX_MULTIPART_PART_BYTES: u64 = PROVIDER_MAX_MULTIPART_PART_BYTES;

/// Most part-upload presigned URLs one request may ask for. A client asks in
/// waves as it works through a file, so this bounds one response rather than
/// one upload.
pub const MAX_SIGNED_PARTS_PER_REQUEST: usize = 1_000;

/// Lifetime resolved on the creating host; expiry checks add no clock-error margin.
pub const UPLOAD_SESSION_LEASE_MS: u64 = 24 * 60 * 60 * 1000;

/// Time during which a content receipt may be used in a commit.
pub const CONTENT_RECEIPT_TTL_MS: u64 = 60 * 60 * 1000;

/// Time during which a completed upload may issue new content receipts.
pub const COMPLETED_UPLOAD_RECEIPT_WINDOW_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Latest admission horizon for proof derived from one completed upload.
/// This covers its receipt window and the lifetime of the final token.
pub const COMPLETED_UPLOAD_ADMISSION_WINDOW_MS: u64 =
    COMPLETED_UPLOAD_RECEIPT_WINDOW_MS + CONTENT_RECEIPT_TTL_MS;

/// Minimum age of unreferenced content from a completed upload before
/// collection.
///
/// The assertion below keeps this window at least the admission window plus
/// the publication completion bound, so a commit that uses the last proof of
/// the admission window finishes its publication before the upload's records
/// are deleted. Every mint checks the upload's receipt issuance window.
/// Immediately before the WAL put-if-absent, content proofs are checked
/// against the request clock plus the whole attempt's elapsed monotonic time.
pub const COMPLETED_CONTENT_GRACE_MS: u64 = 8 * 24 * 60 * 60 * 1000;

const _: () = assert!(
    COMPLETED_CONTENT_GRACE_MS
        >= COMPLETED_UPLOAD_ADMISSION_WINDOW_MS + PUBLICATION_COMPLETION_BOUND_MS
);

/// Bounds the extents that a fold can combine after the last extent that it
/// can't combine (format spec, "Extent assembly and the doubling rule").
pub(crate) const MAX_LAYOUT_EXTENTS: usize = 32;

/// The fewest binding rows that one directory scan reads per manifest round
/// trip.
///
/// A directory page, a tree listing, and the kept inode walk of a base
/// compaction each keep at most this many manifest rows of a scan at once, or
/// the page's limit when that is larger.
pub(crate) const DIRECTORY_PAGE_RAW_SCAN_LIMIT: usize = 64;

/// Most inode IDs that one batch resolution of current files accepts.
///
/// One item costs about what one row of a listing page costs, so the batch
/// has the bound of a page.
pub const MAX_CURRENT_FILES_PER_STAT: usize = 1_000;

const _: () = assert!(MAX_CURRENT_FILES_PER_STAT as u64 == loonfs_types::MAX_PAGE_LIMIT as u64);

/// Bytes fetched by each ranged content read.
///
/// A content stream keeps at most one chunk of a file's bytes at a time.
pub const CONTENT_READ_CHUNK_BYTES: NonZeroU64 = NonZeroU64::new(8 * 1024 * 1024).unwrap();
