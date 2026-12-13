# Loading a commit's rows before the in-order plan

This note proposes that a commit's caller loads the metadata rows that its request will look up before the request enters the namespace's queue, and that the namespace's worker plans the request from those rows instead of reading them from the store while the commit engine is locked. The rule behind the change is that the reads that can be predicted from the request alone are sent by the request's caller, in the caller's own task, before the in-order plan. Planning order, validation order, errors and every result stay as they are today.

## The problem

A namespace's [writer session](../specs/glossary.md#writer-session) publishes commits through one worker task, which takes the queued requests in batches. For each batch, the worker locks the session's commit engine, plans every request in the batch in order against the session's view of the namespace, and sends one WAL put for the requests it accepted (see [Publication and group commit](../specs/format.md#63-publication-and-group-commit)). The engine stays locked from the start of the plan to the end of the put.

Planning a request looks up rows in the [manifest](../specs/glossary.md#manifest)'s [metadata segments](../specs/glossary.md#metadata-segment). A replace of `/a/b/c.txt`, for example, walks the path from the root, which looks up the [directory binding](../specs/glossary.md#directory-binding-direntry) of each name and the tombstone of each directory on the way, and then looks up the newest [revision](../specs/glossary.md#revision) of `c.txt` to check the request's [precondition](../specs/glossary.md#precondition). Each lookup whose block isn't in the [block cache](block-cache.md) is a store GET. Those GETs run one request after another while the engine is locked, so no other commit of the namespace makes progress in the meantime.

The lab measured the cost of those GETs at a large namespace and at a high client count, on a host in the bucket's region, at LoonFS commit `321907cf6` (the runs are recorded in the lab repository):

- Run `20261208T020708Z-bench-s3-closed-loop-reads-1m` uses a namespace of 900,000 files of 400 bytes, the default 256 MiB block cache and 64 clients, and 5% of its operations replace a file. The namespace commits 15 replaces a second, at a p50 latency of 3.8 s. One WAL put covers about 32 commits and is sent every 2.1 s. One store GET takes 23.6 ms at p50, and planning a replace waits for about 2.3 of them in turn. In a separate level of the same run where every operation is a stat, the 64 clients' stats, which run in their own tasks, complete 1,580 a second at 1.58 GETs each.
- Run `20261208T013016Z-bench-s3-closed-loop-transactions` uses a namespace of 100,000 files, where each transaction stats five files out of 10,000 and then replaces all five if none of them changed. 64 clients commit 228 transactions a second at a p50 of 206 ms. 1,024 clients commit 2.8 transactions a second, because a batch of 524 requests takes about 53 s to plan, at 94 GETs a second and 0.16 cores.

In both runs, neither the store nor the CPU is the limit. The worker waits for one GET at a time, so the store's latency and the number of planning's lookups that miss the block cache set the namespace's commit rate.

## Why loading early changes no result

The rows that the manifest's segments return for a key don't change while the manifest stays the same. A manifest changes only when the session publishes a new one (a fold, a compaction result, or another publication of the [publication lane](one-writer-per-namespace.md#the-publication-lane)), and a plain WAL publish leaves it as it is. So the rows that a caller read from a manifest before its request was queued are the rows that the plan would read from the same manifest later.

Each manifest lookup returns the manifest's rows at or below the reading view's visible sequence. Every row of a manifest is at or below the manifest's head, so any two views at or above that head get the same rows for a key.

What can change between the load and the plan is the [WAL tail](../specs/glossary.md#wal-tail) and the batch's own earlier commits. The plan composes both on top of the manifest's rows exactly as it does today.

## How a commit is submitted and planned

### The queue and admission

The namespace's queue is where a request gets its place in the publication order, and where the worker takes the request over. On the first poll of the caller's future, `NamespacePublisher::submit_candidate` checks that the session accepts commits, takes the request's admission permit (taking the permit charges the namespace's admission limits, and LoonFS returns `commit_queue_full` when they're reached), and checks that the request fits one WAL object. (A merge is submitted through a path of its own, which this note doesn't change.)

Once the caller's task has the admission permit, it runs a "load", which reads from the manifest the rows that the request's plan will look up. The request enters the queue after its load ends, when its task takes the queue's lock, and from then on the worker publishes the request even if the caller goes away. The session check runs again under the queue's lock when the request enters the queue, so a request whose session was fenced during its load is refused. Every request enters the queue on its own, even one identical to a request in flight, and a request whose commit ID is in the queue's last batch goes into a later batch, so each request gets its own answer. The [write-stop wait](write-stop-wait.md) is measured from a time that the request's task reads just before it takes the queue's lock.

### The caller loads

To run the load, the caller:

1. Takes a read permit from the runtime's execution budget if one is free at that moment. If none is free, the caller doesn't load, and its request enters the queue with no rows.
2. Takes the writer session's current position (`NamespacePublisher::current_position`), the head that the session will plan its next batch against. Reading the position takes the position slot's short lock and doesn't wait for the commit engine. If the session has no position (before its first publication, for example), the caller doesn't load.
3. Builds a metadata view at that position, the way reads build one (`load_metadata_view`).
4. Resolves the targets of the request, as the next section describes.
5. Releases the read permit, and then adds the request to the queue.

A request over the commit limits (more than 4,096 operations, for example) doesn't load, because the worker never plans that request. The worker returns the result that the receipt of the request's commit ID records, or refuses the request, so no plan reads the rows.

A retried request loads like any other request, and the worker finds its [commit receipt](../specs/glossary.md#commit-receipt) during the plan, as it does today.

### What a load resolves

A request's "resolution" is the set of lookups that a stat of each of its targets makes. For every target that the request's preconditions and operations refer to:

- For a path, the binding of each name, and the tombstone and the binding by child (the row that records a directory's own parent and name) of each directory on the way from the root, and the newest revision of the last component. These are the lookups of `MetadataViewSession::resolve_visible_path` with `LeafRevisionPreload::Preload`, which a stat uses.
- For an inode ID, the lookups that resolve the inode's path up to the root, and the inode's newest revision.

A [chain](../specs/glossary.md#chain)'s "head" is the chain's largest committed size and the namespace that created the chain (its [creator](../specs/glossary.md#chain-creator)). LoonFS finds the head by combining the WAL tail's rows for the chain with the manifest's part, which comes from the chain's layout row with the largest size (and, among rows of equal size, the latest commit).

For the target of an append, the load also looks up the manifest's part of the head of the chain that the file's newest revision refers to. The append's plan reads that head (in `MetadataView::content_head` and `MetadataView::content_published`), and the append extends the chain only if this namespace created the chain and the head's size equals the size of the newest revision. (Otherwise the append starts a new chain.) A layout row can contain up to the inline threshold (64 KiB by default) of the chain's bytes in its inline extent (see [Inline extents](inline-extents.md)), and a data block contains about 64 KiB of rows by default, so a data block of the layouts family can contain as few as one row. When it does, a lookup of a layout whose block isn't in the block cache sends a store GET that serves only that one chain.

A load stops there. It doesn't look up attributes or access rows, and it doesn't look up rows keyed by an ID that the plan generates, such as a new inode's.

### What a request keeps

For each key that the load looked up, the request keeps the manifest's "answer" for that key, which is the list of rows that the manifest's segments return for the key, or for a chain's head, three values taken from one layout row. An answer can be empty, when the manifest has no row for the key. (A load that found a name unbound keeps that empty answer, so the plan doesn't look the name up again.) The request also keeps the identity of the manifest that the load read, its `ManifestRef` (the owner namespace, the manifest number, the manifest's head sequence, and its payload digest). The functions in `metadata/manifest_index.rs` already return these answers, or for a chain's head the layout row that the three values come from, because they read the manifest's segments and nothing else. Together, the answers and the identity are the request's "loaded rows".

The answer for a chain's head is smaller than the layout row that it comes from. It's the row's size and the sequence number of the row's commit, which order a chain's layout rows, and the chain's creator, which the row records. It doesn't include the row's extents or bytes, so it's charged about 100 bytes (an estimate from the sizes of its fields) whatever the size of the row's inline extent.

The loaded rows include no rows from the WAL tail, because the tail grows between the load and the plan, so a tail row that the load saw can be out of date by the time of the plan.

The type of the loaded rows is defined in `loonfs-core`. The publisher in the `loonfs` crate keeps the loaded rows with the request and doesn't look inside them. The loaded rows are a field of the request that's always present, and a request that didn't load has an empty set.

A request keeps at most 64 KiB of loaded rows. An answer that doesn't fit isn't kept, and the plan reads that key in order, as it does today. The bound is needed because a name that was bound and unbound many times has a row for each binding edge, so one answer can be large.

The rows that the load kept are charged to the request's admission (the bytes that its admission permit charges to the namespace and to the execution budget), beside the request's own estimate. So the namespace's byte limit (`max_estimated_bytes_per_namespace`, 8 MiB by default) and the budget's byte total include them. The charge is returned when the request's admission is released. If the namespace or the budget has no room for the rows, LoonFS drops them, and the request enters the queue with no loaded rows, as a request whose caller found no free read permit does. A request is never refused because of its own loaded rows.

### The plan uses each request's own rows

During the plan of a request, a lookup that would read the manifest's segments for a key uses the request's answer for that key, if the loaded rows' `ManifestRef` equals the manifest of the planning view and the view is at or above that manifest's head. The plan compares the identity each time it plans the request, because a batch can plan more than once (when a request's content evidence expires before the put, for example). The lookup then composes the WAL tail's rows and the rows of the batch's earlier commits on top, exactly as it does today (in `MetadataView::shared_rows` and the lookups beside it).

Each request's plan uses that request's own loaded rows. The batch's memo of durable rows (`DurableVisibilityCache`) already shares what one request's plan read with the next request's plan, and it keeps working above the loaded rows. Loaded rows are never placed in that memo, because the memo's entries include tail rows.

A lookup with no loaded answer reads the manifest's segments in order, as every lookup does today. That covers a request whose rows are for another manifest, a request that didn't load, a lookup past the resolution, an answer over the bound, and a key that an earlier commit in the same batch made relevant (a directory that the earlier commit created, for example). So a missing answer costs time, and it never changes a result.

Planning order, validation order, errors and every result are what they are today. [Validation](../specs/format.md#62-validation) and [Publication and group commit](../specs/format.md#63-publication-and-group-commit) in the format specification stay true as written.

### A load doesn't change a result

The contract is that a loaded answer is the value that the lookup it replaces would have read. The read path's preloads follow the same contract (see `MetadataViewSession::preload_attributes`).

A resolution whose store read fails keeps the answers it already has and stops, and the load's other resolutions continue. The plan reads the remaining keys itself and returns whatever result those reads produce, which can be success where the load failed. A panic in a load is logged, and the request enters the queue with no loaded rows. A load reads no content and writes nothing.

## What changes for a caller

- **When a request is queued.** The first poll of a commit admits the request and starts its load, and the request enters the queue after its load ends. A caller that goes away during its load has published nothing, and its admission is released. If a caller goes away after its request enters the queue, the worker still publishes the request. A caller that retries with the same commit ID is safe in both cases.
- **Order between concurrent requests.** Two requests in flight at the same time enter the queue in the order that their tasks take the queue's lock after their loads, which can differ from the order their loads end and from the order their calls began. Requests that one caller awaits one after another keep their order. LoonFS doesn't promise an order between concurrent requests.
- **A commit's latency includes its own load.** The load runs in the caller's task before the request enters the queue. It doesn't need the engine, so it can run while the worker has the engine locked for another batch.
- **A commit's load can be skipped under heavy reads.** Under heavy reads, a commit's load can find no free read permit (an execution budget has 64 by default). The worker then reads that request's rows in order, as today. A commit never waits for a read permit.

## Reasons for each part of the design

Why does a request keep only the manifest's answers, and not everything the load saw? The tail's rows can change with every WAL publish between the load and the plan. The manifest's answers change only when the manifest does, and the manifest's identity shows when that happened, so the worker can check, for each request, whether the loaded rows still apply.

Why does a load take a read permit only if one is free? A load reads the same rows that a stat reads, so it counts against the same budget of store requests. But a caller can keep a read permit while it commits. For example, `read_through_view_at_snapshot` keeps one permit for the whole closure that reads through its view, and that closure can commit. If the load waited for a permit, callers that commit inside such closures could each wait for a permit while keeping one, and none of them would ever get one. Every other commit would also wait behind reads.

Why does the load stop at the resolution and an append's chain head? Past those, what a plan looks up depends on what it found, and on the earlier commits of the batch. The resolution is the part of every plan that a caller can predict from the request alone, and it's the part that the lab's runs spend their GETs on. An append's chain head depends only on the newest revision that the resolution finds, so a caller can predict it too. Without that lookup, the plan of an append whose chain's layout block isn't in the block cache would send a GET while the engine is locked.

## Costs

- A refused request (a stale revision or a missing parent, for example) has still loaded its rows. A request that its plan refuses at an early precondition, such as a stale namespace head, never reads the rows of its operations' paths, so for that request the load's path reads are extra work.
- A retry of a commit that's already published pays for a load that it doesn't need.
- A queued request keeps its loaded rows in memory until its batch, up to 64 KiB, and the rows are charged to its admission. So a namespace whose queue is close to its byte limit queues more of its requests without rows, and refuses a new request with `commit_queue_full` sooner than it would without the rows. A replace of a file at depth 3 keeps about 2 to 3 KB (three bindings by name, three bindings by child, and the newest revision, with no tombstones), and an append keeps about 100 bytes more for the chain's head. This is an estimate from the sizes of the record types, not a measurement.
- After the session publishes a manifest, the requests already in the queue have rows for the old manifest, and the worker reads their rows in order, as today. Their callers read the same blocks moments earlier, so most of those reads are block-cache hits unless the cache has evicted the blocks.
- A request's content evidence ages while the request loads. The plan checks the evidence as it does today.
- Lookups that a load doesn't make (past the resolution and an append's chain head) still read the store in order while the engine is locked, and an append's validation can still write a span object there (see [Validation](../specs/format.md#62-validation)). Both stay as they are.
- This design doesn't change the fold or the write stop (see [Write-stop wait](write-stop-wait.md)). A workload that commits small files faster than the fold writes them out fills the WAL tail to the write stop's inline term (32 MiB of decoded inline bytes) with or without this design. Requests then wait for the fold, and LoonFS refuses a request that waits longer than the write-stop wait (30 s by default) with `maintenance_required`. With this design, the tail fills sooner after each fold, so more requests wait past the write-stop wait (see [Measurements](#measurements)). The [inline extents](inline-extents.md) design would remove the per-file content objects that limit the fold.

## Measurements

The lab measured this design at LoonFS commit `80743feef`, on the same host as the runs in [The problem](#the-problem), against a baseline at `321907cf6`, the commit of those runs. Each figure is from a single run with 64 clients unless another client count is stated, and the runs are recorded in the lab repository's `analysis/closed-loop-20261208.md`. The measured build also includes two smaller changes. A block that's already in the block cache is returned without waiting for a store read of the same key that's in progress (the "block-cache change"), and planning doesn't read a resolved file's visibility and binding a second time (the "planning change"). A separate run of the two smaller changes without this design, at `81868d6f2`, shows how much of the result comes from them, and a run of the block-cache change alone, at `110a815ef`, separates the two.

The first run in [The problem](#the-problem) has three write levels. In the first level, 5% of the operations replace a file, and in the other two levels, 50% and 95% of the operations replace a file. Run `20261208T053228Z-bench-s3-closed-loop-writes-1m` runs those three levels on their own, on the same 900,000-file namespace with the default block cache, and run `20261208T045901Z-bench-s3-closed-loop-writes-1m` is its baseline at `321907cf6`. The baseline matches the first run in [The problem](#the-problem). At the 5% level, the baseline commits 15.2 replaces a second at a p50 of 3.84 s, against 15 a second at 3.8 s in that run, and at the 50% and 95% levels the baseline commits 17.3 and 17.4 replaces a second, as that run does. Run `20261208T064034Z-bench-s3-closed-loop-writes-1m` measures the two smaller changes without this design. Run `20261208T061828Z-bench-s3-closed-loop-writes-1m` measures the block-cache change alone, and with that change alone the namespace commits 15.0, 17.4 and 17.8 replaces a second at the three levels. So the block-cache change doesn't move these levels, and the gain in the table's third column comes from the planning change.

| Share of operations that replace a file | Replaces a second at `321907cf6` | With the two smaller changes alone | With this design | p50 latency of a replace at `321907cf6` | With this design |
|---|---|---|---|---|---|
| 5% | 15.2 | 45.3 | 149.6 | 3.84 s | 58 ms |
| 50% | 17.3 | 43.6 | 528.3 | 3.65 s | 92 ms |
| 95% | 17.4 | 42.3 | 632.5 | 3.71 s | 94 ms |

At each level, the namespace commits about 10 to 36 times as many replaces a second as the baseline, and about 3 to 15 times as many as with the two smaller changes alone. The other operations of each level read a file's bytes, and those reads aren't slower. At the 5% level, where reads of a file's bytes are the other 95% of the operations, the clients complete 2,844 of those reads a second with this design and 281 a second at `321907cf6`, because the same closed-loop clients send both the replaces and the reads, so a client that waits less for a replace sends its next read sooner. (These reads aren't the stats in [The problem](#the-problem), which come from a separate level of the first run where every operation is a stat. That level wasn't run on this build.) At the 95% level with this design, the namespace sends 22 WAL puts a second, and one put covers about 28 commits. At that level, the fold limits the commit rate, because the fold writes one object per small file.

Run `20261208T103303Z-bench-s3-closed-loop-transactions` uses the transactions scenario of the second run in [The problem](#the-problem) at four levels, and run `20261208T042103Z-bench-s3-closed-loop-transactions` is its baseline at `321907cf6`. Both runs measure each level over the same measurement window, which differs from the window of the run in [The problem](#the-problem), so the baseline's figures differ from the figures there. At 64 clients, the new baseline commits 225 transactions a second at a p50 of 212 ms, and the run in [The problem](#the-problem) commits 228 a second at a p50 of 206 ms. At 1,024 clients, the new baseline commits 1.4 transactions a second, and the run in [The problem](#the-problem) commits 2.8 a second.

- At the scenario's level where 64 clients send unconditional puts, the namespace commits 727 puts a second at a p50 of 79 ms with this design, and 104 a second at a p50 of 526 ms at `321907cf6`. One WAL put covers about 31 commits in both runs.
- With this design, 64 clients commit 220 transactions a second at a p50 of 132 ms, and at `321907cf6` they commit 225 a second at a p50 of 212 ms.
- With this design, 256 clients commit 185 transactions a second at a p50 of 254 ms, and LoonFS refuses 1,024 requests with `maintenance_required`. At `321907cf6`, they commit 220 a second at a p50 of 530 ms, and LoonFS refuses none.
- At 1,024 clients, the level of the second run in [The problem](#the-problem), the clients commit 218 transactions a second at a p50 of 519 ms and a p99 of 26 s with this design, and LoonFS refuses 3,072 requests with `maintenance_required`. At `321907cf6`, they commit 1.4 a second at a p50 of 222 s, because the worker plans one batch for minutes (the namespace sends 2 WAL puts in 300 s).

Each transaction replaces five small files, and the fold writes one content object for each small file, at most about 1,100 content objects a second at both commits. So the fold limits each level to about 220 transactions a second, and this design raises the transaction rate at 1,024 clients, where planning at `321907cf6` is far slower than the fold. The refused requests wait at the write stop for longer than the write-stop wait, and these refusals are the cost described in [Costs](#costs). In another run of this design, `20261208T055809Z-bench-s3-closed-loop-transactions`, the first three levels commit 698 puts, 210 transactions and 233 transactions a second, and the 1,024-client level doesn't start, because the open of that level's writer session waits at the write stop for longer than the write-stop wait.

Run `20261208T101249Z-bench-s3-closed-loop-commit-lookups` measures that cost, and run `20261208T031927Z-bench-s3-closed-loop-commit-lookups` is its baseline at `321907cf6`. In its first level, 1,024 clients send transactions to a namespace with no earlier replaces. With this design, they commit 182 transactions a second at a p50 of 482 ms and a p99 of 24 s, and LoonFS refuses 4,096 requests with `maintenance_required`. At `321907cf6`, they commit 215 a second at a p50 of 1.38 s and a p99 of 20 s, and LoonFS refuses none. In both runs, the fold writes about 1,100 content objects a second, and a maintenance call that folds a full tail takes up to 76 s. At `321907cf6`, the longest transaction of that level takes 27.5 s, which is under the 30 s write-stop wait. The lab's reading is that the slower planning at `321907cf6` keeps every wait at the write stop under the write-stop wait. In the run's second level, 64 clients replace files chosen with a skew (zipfian keys), and the namespace commits 761 puts a second at a p50 of 73 ms with this design, and 135 a second at a p50 of 398 ms at `321907cf6`.

The lab's runs count the store reads of each level as a whole, so they don't split the reads between a caller's load and the worker's plan. The implementation's tests count the reads of the load and of the plan separately, and they check that the worker's plan reads nothing for the resolution of a request whose loaded rows match the planning view's manifest (`crates/loonfs/src/publisher/tests/caller_loads.rs` in the implementation).

## Alternatives considered

Have the caller plan the whole commit, and have the worker check only what the caller read. In this design, the caller plans the commit against its own snapshot and records every key and range that it read, and the worker accepts the plan if no newer commit wrote any of them, or sends the request back to plan again. It would also move planning's CPU out of the worker. But a LoonFS request is an intent (replace this path if its revision is 7), not a set of writes. The rows that the request writes, such as the new revision number and the binding that the request replaces, depend on what the plan read, so any write to a key that the plan read forces a second plan. Many writers of one file would then commit one per batch, where today one batch publishes them all in order. Correctness would also depend on the recorded set being complete, including absent keys and ranges such as a directory's children and every ancestor's tombstone, so a lookup that didn't record its key would lose an update without an error. And the retries would need a bound, and a result to return to a request that reaches it. With loaded rows, a missing answer is a store read, and no request is sent back.

Warm the block cache from the caller, and keep the plan as it is. This needs no new field on the request. But the block cache can evict a block between the load and the plan, and it does when the namespace's metadata is larger than the cache (the first run above evicted 455,000 blocks in three minutes). The plan would then read those blocks from the store again, in order.

Load inside the batch only. This keeps admission as it is today. But the loads then run while the engine is locked and no WAL put is in flight.

Load in the caller, and load again inside the batch for the keys that the requests have no answer for. This adds a second place that loads, and it runs under the engine's lock, to help the one batch after each manifest publication, whose callers have usually just read the same blocks into the cache.
