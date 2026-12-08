# Loading a commit's rows before the in-order plan

This note proposes that a commit's caller loads the metadata rows that its request will look up before the request enters the namespace's queue, and that the namespace's worker plans the request from those rows instead of reading them from the store while the commit engine is locked. The rule behind the change is that the worker's in-order plan sends no store read that could have been sent before it. Planning order, validation order, errors and every result stay as they are today.

## The problem

A namespace's [writer session](../specs/glossary.md#writer-session) publishes commits through one worker task, which takes the queued requests in batches. For each batch, the worker locks the session's commit engine, plans every request in the batch in order against the session's view of the namespace, and sends one WAL put for the requests it accepted (see [Publication and group commit](../specs/format.md#63-publication-and-group-commit)). The engine stays locked from the start of the plan to the end of the put.

Planning a request looks up rows in the [manifest](../specs/glossary.md#manifest)'s [metadata segments](../specs/glossary.md#metadata-segment). A replace of `/a/b/c.txt`, for example, walks the path from the root, which looks up the [directory binding](../specs/glossary.md#directory-binding-direntry) of each name and the tombstone of each directory on the way, and then looks up the newest [revision](../specs/glossary.md#revision) of `c.txt` to check the request's [precondition](../specs/glossary.md#precondition). A replace also looks up the file's inode row and its bindings by child. Each lookup whose block isn't in the [block cache](block-cache.md) is a store GET. Those GETs run one request after another while the engine is locked, so no other commit of the namespace makes progress in the meantime.

The lab measured both ends of this on a host in the bucket's region:

- A namespace of 900,000 files of 400 bytes, with the default 256 MiB block cache and 64 clients, where 5% of the operations replace a file. The namespace commits 15 replaces a second, at a p50 latency of 3.8 s. One WAL put covers about 32 commits and is sent every 2.1 s. One store GET takes 23.6 ms at p50, and planning a replace waits for about 2.3 of them in turn. The same clients' stats, which run in their own tasks, complete 1,580 a second at 1.58 GETs each.
- A namespace of 100,000 files, where each transaction stats five files out of 10,000 and then replaces all five if none of them changed. 64 clients commit 228 transactions a second at a p50 of 206 ms. 1,024 clients commit about 10 a second, because a batch of 524 commits takes about 53 s to plan, at 94 GETs a second and 0.16 cores.

In both runs, neither the store nor the CPU is the limit. The worker waits for one GET at a time, so the store's latency and the number of rows that planning misses set the namespace's commit rate.

## The rule

The worker's in-order plan sends no store read that could have been sent before it.

Most of what a plan reads could be read earlier, because the rows that the manifest's segments return for a key don't change while the manifest stays the same. A manifest changes only when the session publishes a new one (a fold, a compaction result, or another publication of the [publication lane](one-writer-per-namespace.md#the-publication-lane)), and a plain WAL publish leaves it as it is. So rows that the caller loaded from the manifest before its request was queued are the rows that the plan would read from the same manifest later. Loading them early changes no result.

What can change between the load and the plan is the [WAL tail](../specs/glossary.md#wal-tail) and the batch's own earlier commits. The plan keeps composing both on top of the manifest's rows exactly as it does today.

## How a commit is submitted and planned

### The caller loads

Today, `NamespacePublisher::submit_candidate` checks that the session accepts commits, takes the request's admission permit (which charges the namespace's admission limits and returns `commit_queue_full` when the queue is full), validates the request's size against one WAL object, and adds the request to the queue. All of that happens on the first poll of the caller's future, so once that poll returns, the worker publishes the request even if the caller goes away. (A merge is submitted through a path of its own, which this note doesn't change.)

With this design, the caller's task runs a "load" after it has the admission permit and before it adds the request to the queue. To run the load, the caller:

1. Takes a read permit from the runtime's execution budget, as a stat does.
2. Takes the writer session's current position (`NamespacePublisher::current_position`), the head that the session will plan its next batch against. This takes the position slot's short lock and doesn't wait for the commit engine.
3. Builds a metadata view at that position, the way reads build one (`load_metadata_view`).
4. Resolves what the request refers to, as described in the next section.

If the session has no position to offer (before its first publication, for example), the caller doesn't load, and its request arrives with no rows.

### What a load resolves

A load first looks up the request's [commit receipt](../specs/glossary.md#commit-receipt), as the plan does when it prepares each request (`prepare_candidate_request`). If the receipt exists, the request is a retry of a commit that's already published, and the load stops there, so a retried request costs no more lookups than it does today.

Otherwise, the load looks up every target that the request's preconditions and operations refer to:

- For a path, the load walks the path from the root, which reads the binding of each name, the binding by child and the tombstone of each directory on the way, and the newest revision of the last component. These are the rows that a stat of the path loads (`MetadataViewSession::resolve_visible_path` with `LeafRevisionPreload::Preload`).
- For an inode ID, the load resolves the inode up to the root and reads its newest revision.

These lookups are the request's "resolution". A load stops at the resolution, so it doesn't look up content layouts for an append, attributes, or access rows, and it doesn't look up rows keyed by an ID that the plan generates, such as a new inode's.

### What travels with the request

For each key that the load looked up, the request keeps the rows that the manifest's segments returned for that key, together with the identity of the manifest that the load read (its `ManifestRef`: the owner namespace, the manifest number, the manifest's head sequence, and its payload digest). The functions in `metadata/manifest_index.rs` already return exactly these rows, because they read the manifest's segments and nothing else. These rows are the request's "loaded rows".

The loaded rows include no rows from the WAL tail, because the tail grows between the load and the plan, so a tail row that the load saw can be out of date by the time of the plan. The loaded rows are a field of the request that's always present, and a request whose load found a receipt, failed, or referred to nothing has an empty set.

(Each manifest lookup returns the manifest's rows at or below the reading view's visible sequence. The load's view and the plan's view are both at or above the manifest's head, and every row of the manifest is at or below its head, so both views get the same rows for a key. The batch memo of durable rows, `DurableVisibilityCache`, already relies on the same fact.)

### The worker plans from memory

At the start of a batch, the worker collects the loaded rows of every request whose manifest identity equals the manifest of the batch's view. During the in-order plan, a lookup that would read the manifest's segments for a key reads that key's loaded rows instead. The lookup then composes the WAL tail's rows and the rows of the batch's earlier commits on top, exactly as it does today (in `MetadataView::shared_rows` and the lookups beside it), and the batch memo of durable rows stays.

Planning order, validation order, errors and every result are what they are today. [Validation](../specs/format.md#62-validation) and [Publication and group commit](../specs/format.md#63-publication-and-group-commit) in the format specification stay true as written.

### Rows that nobody loaded

Some lookups in a plan have no loaded rows. A request brings nothing to the batch when the session published a manifest after the request's load, when its caller had no position, or when its load failed. A lookup past the resolution, such as an append's content layout, was never loaded, and an earlier commit in the same batch can make a new key relevant (a directory that the earlier commit created, for example).

Before the in-order plan, the worker loads what its requests refer to and the loaded rows don't cover, with the same load function that callers use, concurrently, and with at most `STORE_READS_IN_FLIGHT` (16) loads in flight. A lookup that even this doesn't cover reads the store in order, as every lookup does today. So a missing row costs time, and it never changes a result.

### A load determines nothing

A load follows the contract that the read path's preloads already state (see `MetadataViewSession::preload_attributes`). A preloaded value is what the lookup it replaces would have read, so a result computed with or without the preload is identical.

If a load's store read fails, or the load panics, the request brings no rows. The plan then reads the same rows in order, meets the same error, and reports it as it does today. (A panic in the plan stays contained to its own commit, which fails with `server_error`, as it does today.) A load reads no content and writes nothing.

## What changes for a caller

- **When a request is admitted.** Today, the first poll of a commit admits the request, and from then on the worker publishes it even if the caller goes away. With this design, the request is admitted when its load ends. A caller that goes away during its load has published nothing, and a caller that goes away after admission is published, as today. A caller that retries with the same commit ID is safe in both cases, as today.
- **Order between concurrent requests.** The queue orders requests by admission. Two requests in flight at the same time are admitted in the order their loads end, which can differ from the order their calls began. Requests that one caller awaits one after another keep their order. LoonFS doesn't promise an order between concurrent requests today.
- **A commit's latency includes its own load.** It does today too, but today the load happens later, one request at a time, while the engine is locked.
- **Reads and commit loads share the read permits.** An execution budget has 64 read permits by default, and every runtime that shares the budget shares them. A runtime under heavy reads makes a commit wait for a permit before it's admitted, and a burst of commits takes permits that reads would have used.

## Why each part of the design?

Why only the manifest's rows, and not everything the load saw? The tail's rows can change with every WAL publish between the load and the plan. The manifest's rows change only when the manifest does, and the manifest's identity shows when that happened, so the worker can tell, for each request, whether the loaded rows still apply.

Why take a read permit? A load reads the same rows that a stat reads, and one budget then bounds the store requests that reads and commits start together.

Why does the load stop at the resolution? Past the resolution, what a plan looks up depends on what it found, and on the earlier commits of the batch. The resolution is the part of every plan that a caller can predict from the request alone, and it's the part that the lab's runs spend their GETs on.

## Costs

- A refused request (a stale revision or a missing parent, for example) has still loaded its rows. Today it pays for those rows too, but while the engine is locked.
- A queued request keeps its loaded rows in memory until its batch. A replace of a file at depth 3 brings about 2 to 3 KB of rows (three bindings by name, three bindings by child, an inode row and a revision row). This is an estimate from the sizes of the record types, not a measurement. The rows aren't charged to the admission byte limits. They're within a small multiple of the request's own size, which is charged.
- After the session publishes a manifest, the requests already in the queue have rows for the old manifest, and their batch loads the rows again while the engine is locked, though concurrently.
- Lookups past the resolution still read the store in order while the engine is locked, and an append's validation can still write a span object there (see [Validation](../specs/format.md#62-validation)). Both stay as they are.

## Measurements

The lab's closed-loop runs described in [The problem](#the-problem) are the check, repeated on a build with this design. The expected results are:

- The 5% replace mix on the 900,000-file namespace commits several times more replaces a second, at a p50 near the sum of one load and one WAL put.
- At 1,024 clients, the transactions scenario no longer stalls for tens of seconds per batch.
- A namespace whose metadata fits in the block cache isn't slower at any client count.
- The stats in the same runs aren't slower.

The design isn't worth its cost if the replace mix on the 900,000-file namespace doesn't commit at least three times as many replaces a second, or if the transactions scenario at 64 clients gets slower.

## Alternatives considered

Have the caller plan the whole commit, and have the worker check only what the caller read. In this design, the caller plans the commit against its own snapshot and records every key and range that it read, and the worker accepts the plan if no newer commit wrote any of them, or sends the request back to plan again. It would also move planning's CPU out of the worker. But a LoonFS request is an intent (replace this path if its revision is 7), not a set of writes. The rows that the request writes, such as the new revision number and the binding that the request replaces, depend on what the plan read, so any write to a key that the plan read forces a second plan. Many writers of one file would then commit one per batch, where today one batch publishes them all in order. Correctness would also depend on the recorded set being complete, including absent keys and ranges such as a directory's children and every ancestor's tombstone, so a lookup that forgot to record its key would lose an update without an error. And the retries would need a bound, and an answer for a request that reaches it. With loaded rows, a missing row is a store read, and no request is sent back.

Warm the block cache from the caller, and keep the plan as it is. This needs no new field on the request. But the block cache can evict a block between the load and the plan, and it does when the namespace's metadata is larger than the cache (the first run above evicted 455,000 blocks in three minutes). The plan would then read those blocks from the store again, in order.

Load inside the batch only. This keeps admission as it is today. But the loads then run while the engine is locked and no WAL put is in flight, and one batch's bound limits how many run at once. Callers' loads overlap the put in flight and each other.
