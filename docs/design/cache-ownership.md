# Cache ownership

This note describes which in-memory state LoonFS keeps in its caches, and which state it keeps with the process or the session that uses it. A process caches namespace [heads](../specs/glossary.md#head) under a budget of their own, so that a WAL tail can't evict a head, a [writer session](../specs/glossary.md#writer-session) keeps its own projected WAL tail, and LoonFS builds every cache from one cache type, with one family of counters and a separate budget for each kind of entry.

## The problem

A runtime reads through caches of decoded state: metadata segment blocks and manifests, namespace heads, projections of WAL tails, small content objects, and the completed upload sessions that garbage collection reuses between collections. An entry in any of them can be evicted and loaded again, but three cases need more than eviction and reloading.

- **Heads and tails differ in size.** A cached head is charged about 0.6 to 0.9 KB. (The largest access control list that LoonFS accepts, 1,000 grants with 64 KiB of principal IDs, makes a head about 116 KB.) A tail can be tens of MiB. If heads and tails shared one budget, one large tail could evict tens of thousands of heads.
- **A writer session reads its own tail.** A writer session plans each commit against its [writer position](../specs/glossary.md#writer-position), and it reads the projection of the [WAL tail](../specs/glossary.md#wal-tail) above the position's manifest on every publish, fold, and receipt check. If that tail were a cache entry, the cache could evict it while the session still needs it, and each of those paths would need a way to read the tail back from the store. For a publish, that's discovery: it reads the manifest boundary twice, lists the manifests above the boundary, loads the newest manifest, reads every WAL object in the tail (up to 1,024) plus the missing numbers at the end of its last read window, and sends a HEAD for a successor manifest.
- **A head can change while a load of it is in flight.** LoonFS can refresh a cached head, evict it, or drop it (after a change whose effect on the head LoonFS can't identify) while a load of that head runs. Without a rule for this, a slow load that started before a newer head was installed, and finished after the cache evicted that newer head, would install the older head, and a later read would return state older than an earlier read did. A load that started before a drop would install state from before the change.

A cache with a structure of its own also needs its own eviction rule, its own counters, and its own check for a zero budget.

## A budget for heads

LoonFS keeps heads and tails in two instances of one cache type, the block cache engine (`DecodedBlockCache`), each with its own budget, so a tail can't evict a head. The head budget (`max_head_bytes`) is 16 MiB by default, which fits about 18,000 namespaces at 0.9 KB each, and the tail budget (`max_wal_tail_bytes`) is 64 MiB by default.

The engine keeps a map of the loads and checks in flight, with one entry per key while a caller loads, checks or otherwise produces the value of that key. Each entry is the key's drop count and the key's join (a `SharedCheck`). A load or a check keeps the join, and a started insert (`start_insert`), which produces its value outside the engine, keeps the entry without the join. The join goes, with its last outcome, when its last load or check leaves, so a started insert can keep one drop count across several joins. The entry goes when its last load, check or started insert leaves, so the map contains nothing for an idle namespace. The entry covers the races above:

- **Sharing a refresh.** A load uses the entry so that concurrent callers load a missing key once (`get_or_load`), and a refresh of a cached head uses the entry for its check, so the reads that need a refresh of one head share that refresh, as [Read freshness](read-freshness.md) describes.
- **A drop during a load.** The entry records how many times an invalidation or an eviction has dropped its key. A load or a check reads that count when it begins (its start), and installs nothing if the count has changed when it finishes. So a load that started before a drop doesn't install state from before the change, and a slow load doesn't install a head older than one that was installed and evicted while it ran. Every install of a head has a start. Besides a load's or a check's, there are two more: a create or a fork takes one just before it puts the active manifest, and the end of a writer position takes one before it reads the position (`start_head`). Each keeps the entry without running a check, so a read's check neither waits for it nor shares its outcome.
- **Order.** Every install of a head (from a load, a refresh, a create's or a fork's active manifest, or the end of a writer position) replaces the cached head only with a head that's newer in the durable order (head sequence, then manifest number, then WAL number), or merges a head at the same place in that order into it (`HeadStart::install`). The engine's lock covers both the comparison and the insert, so a head doesn't replace a newer one, whatever order the installs run in.
- **Initializing namespaces.** A head of a namespace that's still initializing is never inserted. The read that loaded it starts from the cached head when there is one, so it can find the namespace active, and otherwise returns `namespace_not_found`. A create or a fork that finds the namespace already active, because another call published the active manifest first, installs no head, because that call's runtime may already have committed above the manifest. A create or a fork whose install a drop prevented leaves the cache as it is: it may have no head of the namespace, or a head that another create or fork, a read, or the end of a writer position installed. A read runs discovery when it finds no usable writer position or cached head.

A change whose effect the process can't identify drops the cached view, and the next read loads it. A manifest that the process publishes, or that a fold in the process finds current, drops the cached view too, unless the view is already on that manifest or a later one. So the cached view changes in three ways: an install in the durable order, a drop, and a publication's check of the manifest, which a view already on that manifest or a later one takes under the same lock. [Read freshness](read-freshness.md) describes the same rules. In the writer's process, the position's head stays out of the cache while the session is open.

Why do heads get a budget of their own? A reader process opens no session for the namespaces it reads, so it has no point at which it's done with a head, and its heads are a cache. A head is about 0.9 KB and a tail can be tens of MiB, so with one budget, one large tail could evict tens of thousands of heads.

Why doesn't a head need a record outside the cache? A record for each namespace, kept outside the cache's budget while a read or a session references it, could keep a refresh join, a generation that moves on each drop, and a floor (the order of the newest head that the record installed or saw, kept after the cache evicts that head). Each of those matters only while work that produces that head is in flight: a load, a check, a create's or a fork's publication of the active manifest, or the end of a writer position. With nothing in flight, there's no refresh for a read to share, and no load that a drop could make out of date. A head that was installed before a load or a check started is already durable, so the load or the check finds that head or a newer one. A floor therefore matters only for a head that's installed and then evicted while a load or a check is in flight, and the eviction then makes that load or check install nothing. The engine keeps an in-flight entry for each key, with its drop count, for exactly the time that a generation and a floor matter, and its join for exactly the time that a load or a check shares it.

## The writer session's tail

The session's tail belongs to its position. The position (`WriterPosition`) keeps the projected tail as an `Arc`, and reads that start from the position take the tail from the position. The shared cache keeps the tails of cached views, and not the tail of an open position. Whenever the position ends, LoonFS hands the read cache the position's tail, under the key of the position's head (its manifest number, head sequence and WAL number). When the session closes, LoonFS also hands over the head. The head is installed under the same rule as every other install of a head, as described in [A budget for heads](#a-budget-for-heads), and the next read starts from the head and the tail without a replay, unless a drop since the close's start, which comes before the close reads the position, kept the head from being installed. When LoonFS drops the position, as it does after another writer's claim or a fence, it hands over no head and drops the cached head, because the next read has to load the namespace from the store. The tail stays in the cache under its key, unused unless the next load finds the same head. A read runs discovery when it finds no usable writer position or cached head. (A tail under its key can't be wrong, because the namespace ID, manifest number, head sequence, and WAL number identify one immutable tail.)

Because the position keeps its tail, the session doesn't look its tail up in the shared cache, so a publish, a fold, a receipt check, or a read in the writer's process has no evicted tail to handle.

The session bounds its tail itself. The write stop makes new commits wait for a fold at 64 MiB of unfolded WAL bytes, 1,024 unfolded WAL objects, or 32 MiB of unfolded inline content bytes. The fold that follows the fold trigger (8 MiB of WAL bytes, 256 WAL objects, or 8 MiB of inline bytes) moves the tail into segments. The cost is memory. A session keeps its tail in memory until a fold moves the tail into segments, and during a large install the tail can be larger than 64 MiB, so a host pays that memory for each open session.

Why does the tail belong to the position and not to the cache? The session reads the tail on every publish, fold, and receipt check, so if the cache evicted the tail, the next publish would read the tail back through discovery, and each path that reads the tail would have to handle the miss. With the tail in the position, none of those paths needs a miss case, and the write stop and the fold trigger bound the memory.

## One cache type

LoonFS builds every cache from `DecodedBlockCache`:

| Cache | Default budget | Entries shared by | Contents |
| --- | ---: | --- | --- |
| Segment blocks | 256 MiB | Runtimes over one object store | Decoded metadata segment blocks |
| Manifests | 32 MiB | Runtimes over one object store | Decoded manifests |
| Heads | 16 MiB | One runtime | Namespace heads |
| WAL tails | 64 MiB | One runtime | Projections of the WAL tails of cached views |
| Content objects | 96 MiB | Runtimes over one object store | Content objects of up to 1 MiB |
| Completed upload sessions | 32 MiB | One runtime | The content ID and completion time of each completed upload session |
| Segment blocks on local SSD | None, because a server has no SSD tier unless its config sets one | Runtimes whose object stores have an identity | The disk key and stored length of each segment block on local SSD, charged at the block's stored length or 4 KiB, whichever is larger, so the budget bounds both the bytes on disk and the number of entries |
| Grep worker blocks | 16 MiB, which no setting changes | One grep worker and its clones | Decoded blocks of grep index segments that the worker's build and reorganize steps read |

Each budget applies across every runtime that shares the metadata cache, and every cache evicts the least recently used entry first. The completed-session budget is 32 MiB, which keeps about 110,000 sessions. (The engine charges each session its recency position and table slot as well as its record, so 16 MiB would keep about half as many.) Segment block loads and tail replays go through `get_or_load`, so concurrent callers of one key load it once, and every load or refresh of a cached head goes through the head's in-flight entry. Every cache keeps the same family of counters (hits, misses, evictions, and rejections), and the engine applies the zero-budget rule (a cache with a zero budget keeps nothing), so no caller checks for a zero budget itself. A read's block memo doesn't use the engine, because the memo keeps blocks for one read under a constant budget of that read's own, and the memo isn't shared with other reads. ([Memory outside the block cache](block-cache.md#memory-outside-the-block-cache) describes the budgets for what a read keeps outside these caches.)

Why one cache type? All eight caches keep immutable or rebuildable values under a byte budget, and nothing that they store needs a structure, an eviction rule, or a counter family of its own.

Why a budget for each kind instead of one budget? With one budget, a scan that loads segment blocks could evict a reader's tail, and the reader would then pay a replay.

## Costs

| | Cost |
| --- | --- |
| Memory for heads | About 0.6 to 0.9 KB per head (about 116 KB with the largest access control list), in a 16 MiB budget of their own that fits about 18,000 heads at 0.9 KB. The lab's 100k sandbox workload uses 17 namespaces (about 15 KB). 10,000 namespaces need about 9 MB, or about 1.2 GB if each has the largest access control list, more than the budget fits |
| Memory for a writer session's tail | Kept by the session up to the write stop (64 MiB of WAL bytes, 1,024 WAL objects, or 32 MiB of inline content bytes), for each open session, and larger than 64 MiB during a large install |
| Requests after an eviction | None for a writer's tail, because the cache doesn't keep it. A reader whose tail is evicted replays the tail from the store |
| Code for heads | No record outside the cache. Each in-flight entry is its key's drop count and its join, and an invalidation or an eviction of the key after a load's, a check's or a started insert's start makes that work install nothing |
| Code for the writer's tail | No path for an evicted tail |
| Code for the caches | One structure, one counter family, and the zero-budget rule in the engine |

## What the format and API specs say

The format's requirements don't cover caches, because the caches belong to the runtime. [Publication and group commit](../specs/format.md#63-publication-and-group-commit) describes the reference runtime: after a put, the writer keeps its position along with the position's tail.

The API specification leaves caches to the implementation. The documentation that describes them says:

- The Rust API's documentation of `max_head_bytes` and `max_wal_tail_bytes` describes the head budget (16 MiB by default) and the tail budget (64 MiB by default in the Rust API) as two settings.
- The server reports evictions of heads in `loonfs_head_cache_evictions_total` and evictions of tails in `loonfs_wal_tail_cache_evictions_total`, each in its cache's family of counters.
- The `loonfs.publisher.tail_replays` counter records a publish that reads the WAL tail from the store, and an eviction isn't one of its causes.
- The documentation of `max_completed_upload_session_bytes` describes LRU eviction.

## Alternatives considered

Keep a record of each namespace's head outside the cache, with a floor, a generation, and a refresh join, in a map of weak references that drops unreferenced records as the map grows. The record, its lock, and the map's compaction would then exist to keep state that matters only while a load, a check or a started insert is in flight, which is how long the engine keeps an in-flight entry.

Keep every head until its namespace closes, with no budget. A reader process opens no session for the namespaces it reads, so there's no close, and its heads would grow with every namespace it reads.

Pin the writer's current tail in the shared cache. This uses the same memory as keeping the tail in the position, but the session would still look the tail up by key, so every path that reads the tail would still need a case for a missing tail.

Use one budget across all kinds of entry. Segment blocks could then evict a reader's tail, which costs a replay.

Evict nothing, and keep every tail, including the tails of readers. A process without the session can read any number of namespaces, so its tails would grow with each namespace it reads.
