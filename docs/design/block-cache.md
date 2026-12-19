# Block cache

This note describes how a LoonFS server caches the blocks of [metadata segments](../specs/glossary.md#metadata-segment). Every block that a read loads goes through one cache with one interface. By default the cache keeps blocks in memory, and a server can also keep every block in the cache on its local SSD, as a second tier of the same cache.

## The cost of a miss

This section describes what a read pays for a block that isn't cached, and why that cost grows on a server that serves many namespaces.

A LoonFS server keeps no durable state of its own. Every [metadata segment](../specs/glossary.md#metadata-segment) is an immutable object in the bucket, and the server reads a segment's data, index, and filter blocks with ranged GETs, as [Metadata block storage](metadata-block-storage.md) describes. The server keeps decoded blocks in memory under one byte budget. The budget is 256 MiB by default. A block that isn't in memory costs a GET, and a GET from a server next to its bucket takes tens of milliseconds.

Three cases make those misses most of what a read costs:

- A server that serves many [namespaces](../specs/glossary.md#namespace) has more working sets than its budget can keep, so reads of one namespace evict the blocks of others.
- A server that restarts starts with an empty cache, so the first reads of every namespace miss.
- When a namespace's metadata is larger than the budget, reading the namespace evicts its own blocks. A pass over its metadata misses on every page, because a least-recently-used cache evicts each block of a pass that's larger than the cache before the pass comes back to that block.

When one server serves many tenants' namespaces, these misses set the latency of its reads and its cost per tenant, because every miss is a request that the bucket's provider bills.

## The cache interface

This section describes the one interface that every block read goes through, and the two implementations of that interface.

If a server kept blocks in two caches, each with rules of its own, one cache could keep a block that the other evicted, and an operator would have two budgets, two families of counters, and two eviction policies to size and read. So LoonFS keeps every block that a metadata read loads (data blocks, index blocks, and filter blocks) in one "block cache", and no cache under the block cache keeps blocks by rules of its own.

The block cache has three operations:

- Get a block by its key and its handle.
- Insert a block with its decoded form and its stored bytes.
- Get or load a block. If the block is missing, the cache runs one load for all the concurrent callers of its key, and inserts the loaded block with its stored bytes.

A block's key is its object store, its segment's object key (which includes the owner namespace ID and the generated segment ID, as [Object keys](../specs/format.md#a8-object-keys) shows), the block's kind, and the block's offset in the segment. [Keeping blocks on local SSD](#keeping-blocks-on-local-ssd) describes how each tier identifies the object store. A block's handle records the block's offset, its stored and decoded lengths, and a CRC32C of its stored bytes (see [Block-segment encoding](../specs/format.md#a7-block-segment-encoding)). A caller always has the handle before it asks for a block, because the manifest's segment descriptor includes the handles of the filter and index blocks, and the index block includes the handles of the data blocks. The stored bytes of an insert are the block's bytes as the segment stores them, and the memory implementation ignores the stored bytes.

For example, a lookup of one name in a directory compares the name with each segment's key range in the manifest, checks the filter of each segment whose range covers the name, reads the index block of each segment that its filter doesn't exclude, and reads the data block that the index points to. A read keeps the blocks it has used in a memo of its own (see [What a read fetches](#what-a-read-fetches)) and looks there before the block cache, so a second use of a block within one read isn't a get. The lookup's first use of each filter, index, and data block is a get or load from the block cache, and a miss costs a GET from the store.

The interface has two implementations:

- The memory implementation keeps decoded blocks in memory under the segment budget. It's the cache engine (`DecodedBlockCache`, in [`block_cache.rs`](../../crates/loonfs-core/src/block_cache.rs)) that every LoonFS cache is built from, as [One cache type](cache-ownership.md#one-cache-type) describes, and the segment block cache (`SharedSegmentBlocks`, in [`segment/cache.rs`](../../crates/loonfs-core/src/segment/cache.rs)) is one instance of that engine. A server uses this implementation by default.
- The tiered implementation keeps blocks in memory and on the server's local SSD, as one cache with one rule for which blocks go to disk. [Keeping blocks on local SSD](#keeping-blocks-on-local-ssd) describes this implementation.

Why does a get include the handle? A block read back from disk has to be checked before a read uses the block, and the handle records what the bytes have to match. A block in memory doesn't need the check again, because LoonFS checked it when the block was loaded.

Why does the cache load a missing block itself? Concurrent callers of one key would otherwise each send a GET for the same block, so the cache runs one load for all of them. That load has to run inside the cache, because an eviction of the key while the load runs determines whether the loaded block is inserted at all. With that check in one place, the cache's counters record what happened to each block.

Why is there no cache under the block cache? A second cache under the block cache, with its own budget and rules, could keep blocks that the block cache evicted and skip blocks that reads use, so the two caches would keep different sets of blocks under different rules. With one cache, one admission rule and the least-recently-used eviction of each tier determine which blocks the server keeps, and each tier reports one family of counters.

## Keeping blocks on local SSD

This section describes the tiered implementation, which extends the block cache from memory onto the server's local SSD.

The host sets how much memory a server has, and memory is empty after a restart. A local SSD is larger, costs about an order of magnitude less per byte, and keeps its contents while the server is stopped. But a block on disk has to be read back, checked, and decoded before a read can use the block.

The tiered implementation has two parts. The "memory tier" keeps decoded blocks under the memory budget, as the memory implementation does, and the "SSD tier" keeps blocks in a directory on the local SSD under a byte budget of its own. The two tiers form one cache with one admission rule: every block that's inserted goes into both tiers. To get a block, the tiered implementation:

1. If the block is in memory, marks it as the most recently used block on disk and returns the block.
2. If the block is on disk, checks the length of the block's file against the stored length that the SSD tier recorded for the block, before it reads any of the file's bytes. Then it reads the block, checks its length and checksum against the caller's handle, decodes it, marks it as the most recently used block on disk, inserts the decoded block into memory, and returns the block.
3. If the block is in neither tier, returns a miss.

After a miss, a get or load reads the block from the store and inserts it. An insert puts the decoded block into memory and queues the stored bytes for the SSD tier's writer, which writes them to disk, so a read doesn't wait for a disk write. An insert of a block that the disk already keeps writes nothing, and it refreshes the block's place on disk. LoonFS inserts a block in three cases:

- After it loads the block from the store, with the stored bytes from the GET.
- After a [fold](../specs/glossary.md#fold) or a [compaction](../specs/glossary.md#compaction) writes a segment, with the bytes that it just wrote. A fold inserts every block of the segment, including a `content_layouts` segment's extent filter. A compaction inserts the segment's index and filter blocks and its extent filter, and it inserts the segment's data blocks only when the segment's stored size is at most 256 KiB.
- When a manifest's segment descriptor includes an inline copy of the filter (`filter_inline`), with the copy's decoded bytes. The filter is stored uncompressed, so those bytes match the stored filter, with the same length and checksum.

Each tier evicts its least recently used block when it's over its budget. A hit in either tier refreshes the block's place on disk, so the disk evicts blocks that neither tier has used recently. A block that leaves memory needs no write, because it went to disk when it was inserted.

The SSD tier keeps each block in its stored form, the compressed bytes of the block's section exactly as the segment stores them, so the disk keeps the same bytes as the store. A block read from disk is therefore checked and decoded by the same code as a block read from the store.

The SSD tier keeps blocks from every [namespace](../specs/glossary.md#namespace) that the server serves, and it evicts the least recently used block across all of them. For example, if a server serves 500 namespaces and 20 of them are busy, the disk fills with the blocks of those 20, and the blocks of an idle namespace leave the disk as the busy namespaces read.

The SSD tier keeps blocks and no other entries. Decoded manifests stay in memory alone, under a budget of their own (see [Budgets and counters](#budgets-and-counters)), because a manifest is small and a read loads its namespace's manifest once per revalidation.

In memory, the cache identifies a block's object store by the store's scope, a number that the process assigns to each object store that it opens. On disk, the SSD tier identifies the object store by the store's identity, which is its provider, its location, and its key prefix. The location is the bucket, with the endpoint when the provider has one, or a local store's absolute root directory. A disk key is a hash of that identity, the segment's object key, the block's kind, and the block's offset. A store without an identity, such as a store in memory, has no objects outside the process, so the cache keeps that store's blocks in memory alone.

The blocks on disk stay readable across a restart. When the server shuts down, it closes the SSD tier after reads have stopped, and closing waits for the writer to write every block that's still queued, so the blocks that reads loaded last are on disk for the next start. (If the process is killed before it closes the tier, the queued blocks aren't written, and the next read of each one goes to the store.) When the server starts, the SSD tier rebuilds its index from the names of the files in its directory. Each file's name records the block's disk key and stored length, so the scan doesn't read any block's bytes, and a block that was on disk when the server stopped is a disk hit after the restart. A file name doesn't record when its block was last used, so after a restart the SSD tier's recency order is the order in which the scan found the files, not the order before the server stopped.

The tiered implementation and the SSD tier are part of the `loonfs` runtime crate, not `loonfs-core`, because the SSD tier runs a writer task and has to be closed when the server shuts down, and `loonfs-core` doesn't spawn tasks or manage their lifecycle. The SSD tier's file reads, writes, and deletes run on the runtime's blocking pool, so waiting for the disk doesn't block one of the runtime's worker threads.

Why does the SSD tier keep stored bytes and not decoded blocks? The handle's checksum covers the stored bytes, so a block read from disk passes the same check as a block read from the store. The stored form is also smaller, because data and index blocks are compressed.

Why does the disk key use the store's identity and not its scope number? A process assigns scope numbers in the order that it opens object stores, so after a restart the same store can have a different number, and another store can have the number that the first store had. A disk key with the number would miss the server's blocks after a restart, or find another store's blocks. The store's identity is the same in every process, so a restarted server finds its blocks, and a server that serves two stores keeps their blocks apart.

Why does the SSD tier rebuild its index from file names, and not store the index in a file? A separate index file would need writes of its own, and after a crash it could list blocks that aren't on disk, or miss blocks that are. An index rebuilt from the file names lists exactly the blocks in the directory.

Why does a fold insert every block of the segments it writes? The writer that just folded is the process most likely to read the folded rows next. For example, after a fold of a batch of new files, the writer's next stats and reads of those files look up the rows that the fold just wrote. With every block of the fold's segments in memory (and on disk, when the SSD tier is on), those lookups hit the cache instead of the store. The blocks are ordinary entries, charged to the segment budget and evicted like any other block. A fold of 4,500 new files inserts about 13 MiB of decoded blocks, which is about 5% of the default 256 MiB budget.

Why doesn't a compaction insert every block too? A compaction rewrites rows that are already in segments, and no read asked for those rows. So a compaction inserts only the blocks that the first read of a new segment would load: the index and filter blocks, which every lookup in the segment reads, and the data blocks of a segment small enough that a read fetches the whole segment in one GET (at most 256 KiB stored).

Why write a block to disk when it's inserted, and not when it leaves memory? When a block is inserted, the caller has its stored bytes, which the handle's checksum covers. Writing them then keeps the memory tier to decoded blocks, as in the memory implementation, and keeps the disk to exactly the bytes that the store has. A write when a block leaves memory would need either the block's stored bytes kept in memory beside its decoded form, or a second encoding of the decoded block on disk with a checksum of its own.

Why does a memory hit refresh the block's place on disk? Without the refresh, the disk could evict a block that memory still keeps, and the first read after memory evicts that block would cost a GET that the disk was meant to save.

## What a read fetches

This section describes the data blocks that a read fetches, and where LoonFS keeps them.

A read fetches the data blocks of its key range that the block cache doesn't have (a lookup also looks in its memo first). A lookup of one key fetches one block: the block that contains the key. A scan of a key range, such as a page of a listing, fetches the next blocks of its remaining key range in refills of up to 1 MiB of stored bytes, one GET for each refill, so a cold page whose entries fill several blocks of a segment costs one GET. A scan of one directory's children, for a listing or a recursive listing, reads ahead. When the directory's rows end within the refill's first 1 MiB, the refill continues into the next blocks of the segment, up to 1 MiB in all and within the decoded budget that the next paragraph describes. (A scan without a block cache doesn't read ahead, because it would drop the extra blocks.) A diff page reads ahead the same way when it looks up the inode row, parent binding, subtree tombstone, and newest revision, attribute, and access rows of each inode that its commits touch. A merge plan looks up the same rows, but it loads their blocks for many inodes at once before the lookups run, as the last question of this section describes. Other scans and lookups fetch no block outside their key range.

A refill also stops at its share of the scan's decoded budget. Each scan has a budget of 2 MiB of decoded blocks for each refill, and the segments that the scan has open share it equally, so a scan with two segments open takes up to 1 MiB of decoded blocks from each one. A refill always takes its first block, so when a scan has more segments open than its budget has room for blocks (32 blocks of the 64 KiB data-block target), each refill takes one block from its segment. Every block that a refill returns counts toward its share of the decoded budget, whether the block cache had the block or the refill fetched it, and the 1 MiB cap counts the bytes that the refill fetches. If a refill starts with a block that the block cache has, the refill returns cached blocks of its key range only, and ends at the first block that the cache doesn't have, so a listing whose blocks are cached sends no GET, and every fetch starts a refill of its own with the full caps. A refill looks up its blocks in the block cache one at a time and stops at its share, so it reads no block past its share from the SSD tier. A refill reads ahead only when it fetches a block of its key range. The scan keeps a refill's blocks until it has consumed them. The budget is the scan's own, so a refill never waits for memory, and it never loads fewer blocks because other reads are running. LoonFS decodes each block that it fetches and inserts the block into the block cache (into both tiers, when the SSD tier is on), so a later read of the block finds it in the cache, whether the later read is the same read or another one. A damaged block fails only a read that decodes it.

A read's memo keeps the read's decoded index blocks, filter blocks, and lookup blocks until the read ends, up to 2 MiB. (A scan keeps the blocks of its refills itself, so the memo doesn't record them.) A lookup looks in the memo before the block cache. When a block that the memo records would take the memo past 2 MiB, the memo evicts its own oldest blocks, so a lookup never fails or waits for memory. For example, a page of a listing looks up the latest revision of each file it lists, and those lookups share the page's memo. (A scan that reads one range for a caller, such as garbage collection's scan of content layouts, releases the blocks of its memo before it hands rows to the caller.)

Why does a scan's refill fetch up to 1 MiB of blocks, and not one block? The tail latency of a GET from an object store is nearly flat from tens of kilobytes to about 1 MiB, and the store charges for each request, so a GET of several consecutive blocks costs about as much as a GET of one block. (1 MiB is an implementation default, `MAX_SCAN_REFILL_BYTES`.)

Why does a directory's scan read ahead past the directory's rows? A recursive listing scans the directories of a tree one after another, and so does a client that lists each directory of a tree in turn. A directory's rows are sorted by the directory's inode ID, which begins with the sequence number of the commit that created the directory. So when a tree's directories were created in path order, the directories that a listing scans next have their rows in the next blocks of the same segment. If each refill stopped at the end of its directory's rows, the listing would fetch those blocks one GET at a time as it reached them. For example, a cold page of 1,000 entries over a tree of 4,368 directories and 5,000 files scans about 470 directories. If each refill stopped at the directory's last row, the page would send six GETs of one 5 KB block each to its largest segment, and with read-ahead it sends one GET to that segment. The cost is that a cold listing of one small directory fetches up to 1 MiB where it would otherwise fetch a few kilobytes, still in one GET. Other scans and lookups don't read ahead, so a stat or a read of one file fetches the blocks that it uses and no more.

Why does a diff page read ahead when it looks up an inode's rows? A diff page looks up the rows of each inode that its commits touch, in inode ID order. If each lookup fetched only the block with that inode's rows, the page would send one GET for each block of rows that it reaches. An inode's rows are sorted by the inode's ID, which begins with the sequence number of the commit that created the inode, and the inodes that a series of commits touches were often created together (for example, the files that one program writes into the same directory). So the inodes that the page looks up next often have their rows in the blocks after the first inode's rows. For example, on the local store, a diff of one directory over 236,258 commits of a namespace of 100,000 files sent 1,387 requests, and 1,090 of them were GETs of one block of revision rows each. With read-ahead, the same diff sent 411 requests, and 121 of them were GETs of revision rows. The cost is the same as for a directory's scan. A diff page that touches a few inodes fetches up to 1 MiB for a lookup whose block isn't cached, where it would otherwise fetch a few kilobytes, still in one GET.

Why does each scan and each memo have a budget of its own, and not a share of one budget for every read? A shared budget lets one read use memory that other reads aren't using, but when the reads together need more than the budget, a refill has to load fewer blocks, and on an object store a refill of fewer blocks turns one GET into several. The number of reads that run at once already has a limit (`max_concurrent_reads`, 64 by default), so a constant budget for each read bounds the memory of all of them, and an operator can compute that bound from the config (see [Memory outside the block cache](#memory-outside-the-block-cache)).

Why does a refill that starts with cached blocks end at the first block that isn't cached? A recursive listing's earlier refills leave the blocks after each directory in the block cache. If one refill took those cached blocks and then the uncached blocks after them under one budget, the cached blocks would use up the budget, and each later directory would fetch the one block past them in its own GET, so a listing over a large segment would send one GET for each directory again. When the refill ends at the first uncached block instead, the next refill fetches from that block with the full budget.

Why do cached blocks count toward the decoded budget at all? The scan keeps every block that a refill returns until the scan has consumed the block, so without the count a warm scan of a read-ahead directory would keep, and read from the SSD tier, every cached block left in the segment.

Why is a scan's budget 2 MiB? A directory's rows compress well, so a segment's blocks of directory rows take about 5 KB stored for each 64 KiB decoded, and the decoded budget, not the 1 MiB stored cap, limits how far a refill of those blocks reaches. The cold recursive page above sends one data GET to each segment at 2 MiB. On a tree of 100,000 files, an 8 MiB budget cut a recursive walk's page from 18 requests to 2 and the walk from 22 s to 4.5 s, but it made a cold first page of a small flat directory about 75 ms slower in every workload, because the refill decoded read-ahead blocks that a one-directory page never uses. A larger budget also costs memory in every operation (see [Memory outside the block cache](#memory-outside-the-block-cache)). (2 MiB is the constant `MAX_SCAN_DECODED_BYTES`, and the memo's 2 MiB is `MAX_BLOCK_MEMO_BYTES`.)

Why is a memo's budget 2 MiB? The index and filter blocks of a full segment take at most about 160 KiB in memory. An 8 MiB segment has about 128 data blocks, whose index entries take about 72 KiB when the rows have 200-byte names, and a segment of 65,536 rows has an 80 KiB filter. So 2 MiB keeps those blocks for about 12 segments, which covers a lookup in each of the 7 delta runs that make a family's compaction due and a few base runs. A read also inserts every block that it fetches into the block cache, so a block that the memo evicts costs a cache lookup, not a GET, while the cache still has the block.

Why does a merge plan load its inodes' blocks before it looks up their rows? A merge plan classifies each inode that the fork's commits touch, in inode ID order, and looks up the inode's rows in the fork and in the namespace that it merges into. If each lookup fetched its own blocks when it ran, the plan would wait for one GET after another, even when each GET reads ahead. For example, on S3 from a server with empty caches, a merge of 1,000 changed files among 100,000 waited for about 160 GETs of 26 to 30 ms each, one after another, which took about 6 s.

So before the plan classifies its next inodes, it loads the blocks of those inodes' rows into the block cache, and the lookups then find their blocks there. The plan reads each inode's state in four views: the fork at the start and at the end of the merged range, the head of the namespace that the merge goes into, and that namespace at the fork point (whose state a conflict reports). When the range ends below the fork's head, the plan also checks the subject's rights on each changed inode at that head, and the current revision of each file whose content the merge changes. The load doesn't cover the fork's head. The plan reads all of the fork's views through one snapshot, so the head's lookups read the same segments as the range's end, and they find most of their blocks in the cache. In each view, the load covers the six row families that a lookup of an inode's state reads: the inode row, parent bindings, subtree tombstones, and file revision, attribute, and access rows. For the keys of one family in one view, the load works like this:

1. A lookup reads a key's rows forward from where they start, so in each run LoonFS considers only the segment where the key's rows start. LoonFS loads the filters of those segments and tests each key against them. (A segment of 256 KiB stored or less is fetched whole by the first load of its filter or its index, which inserts all its data blocks into the block cache.)
2. LoonFS reads the index of each of those segments whose filter admits a key, in the runs that the key's lookup reads. In a view that sees every row of the manifest, a lookup of any family but the inode row reads the newest run whose filter admits the key. Other lookups combine every run whose filter admits the key. For each family, up to 16 filter loads, and then up to 16 index loads, run at a time, and the six families' loads in one view run together.
3. In each of those segments, LoonFS chooses the block where the key falls in the index, and also the next block of that segment when the key's rows can continue past the first block's last row. Rows that continue into the run's next segment, such as a long revision history, are left to the lookup.

When LoonFS has chosen the blocks of every view, it fetches them:

1. It drops the blocks that the block cache has, such as those of a segment fetched whole. It sorts the rest of each segment's blocks by offset, and joins two blocks into one ranged GET when the blocks between them take at most 256 KiB stored, up to 1 MiB for the GET. A block larger than 1 MiB is fetched alone. The bytes between two joined blocks are fetched and dropped, so they aren't decoded or cached.
2. It sends the GETs of every segment of one view together, up to 16 at a time, and inserts each block that it fetches into the block cache. The views' GETs run one view after another, so a load has at most 16 GETs of data blocks in flight.

A load chooses blocks for 16 inodes at a time (a "step"), in every view and every family. It stops after the step that takes the blocks that the views chose to its limit, which is the smaller of 32 MiB decoded and an eighth of what the block cache keeps in memory (32 MiB of the default 256 MiB cache), or after the step that takes it to 16,384 inodes, whichever comes first. The count bounds a load of inodes that choose few or no blocks, such as inodes whose rows are all in the WAL tail, so the loads never run far ahead of the plan's memory checks. The limit keeps a load a small part of the cache, because if a load took a large part, the cache could evict the load's first blocks before the plan read them, and the lookups would fetch them again. A block cache that keeps nothing gives a limit of zero, so the load chooses nothing and sends no request. After the fetch, the plan loads the rows of those inodes' ancestors, one level at a time, and then classifies the inodes of every step that the first load examined, and then loads the next inodes. A view that chose nothing for an inode, such as the head for an inode that the fork created, doesn't make the load examine more inodes. The fork's views and the namespace that it was forked from read many of the same segments, so a block that several views choose counts once against the limit. Once the first of those views has fetched the block, the next one finds it in the block cache and sends no GET for it.

The plan reads each inode's ancestors on its way up to the root, so after a load it loads the ancestors' rows too, one level at a time. Neither the load nor this ancestor pass goes through a read's memo of lookup answers, or through the check that a lookup's error goes through when a segment is missing, so neither changes the answer of a later lookup or what its error turns into. (The blocks that a load puts into the block cache can decide whether a later lookup meets a damaged block, as described below.) The pass sends no request: it reads only the WAL tail and the block cache, and it keeps no lookup answers. In each view, it follows the current parent bindings up from each inode that the load covered, one lookup for each inode, level by level, at the view's sequence. It finds the rows in the WAL tail and in the blocks, filters and indexes that the block cache already has. (A segment whose filter the manifest holds inline needs no request for the filter, so the pass can insert that filter into the block cache.) A parent that it can't find without a request ends that chain, and the plan's own lookup fetches it later. A view's chain also stops at the root, at an inode without a current parent binding, at a parent that the view already looked up, and at an inode that a load of the walk covered, whose parent the pass of its own step looked up. A delete unbinds the deleted inode, so a chain stops at a deletion in the trash, where the state's walk stops. Each view keeps the ancestors whose parents it looked up, so it looks up each one once in the walk, and a step's pass looks up the parents of at most 16,384 ancestors. Each level loads every row family of the parents that the views found, in all four views, in as many loads as the parents take. The walk keeps one set of the ancestors that it loaded, so the passes load each ancestor once, and a directory that is the parent in only one view, as the old and the new parent of a file that the fork moved are, is loaded in all four. (A directory that a pass loaded is loaded again if a later step lists it, and its blocks are then in the cache.)

The limit is approximate in four ways. The ancestors' loads come on top of the step's: each of them has a limit of its own, so a step and its ancestors can put several limits' worth of blocks into the cache before the plan reads the step's states. In a tree whose files share their directories, each level has far fewer inodes than the step. A load checks the limit after each step, so it can pass the limit by one step's blocks (for each of the step's inodes, in each view and family, at most two blocks in each run that the family's lookup reads). The limit counts each block's decoded bytes as the segment's index gives them, which is less than the cache charges for the block. And it doesn't count the other blocks of a segment fetched whole. Until it finishes, the load keeps a reference to the index of each segment that it chose blocks in, and those indexes are the ones that the block cache keeps, not copies. The merge allowance doesn't count the loaded blocks, because they're in the block cache, under the cache's budget.

A load only saves the lookups their GETs, so it doesn't fail the merge. At its first error, the load returns without fetching the rest of the blocks that it chose, and the plan classifies the inodes that the load examined. When a fetch fails, the blocks of the views fetched before it, and the blocks that its other GETs already fetched, can already be in the block cache. The load's errors don't go through the checks that a lookup's errors go through when a segment is missing, so they can't change what a later lookup's error becomes. A lookup that needs a block that the load didn't fetch fetches that block itself, without reading ahead. So a merge reports the errors of the blocks that its lookups need. A damaged block that a cold lookup would have fetched in one GET with its first block, and that the lookup doesn't need for its answer, doesn't fail the merge once the lookup's first block is in the block cache: the lookup's refill then returns cached blocks only and ends at the first block that the cache doesn't have. (For example, the newest visible revision of a file can be in the first block of the file's revision rows, with a damaged block after it.) This is a property of the cache, not of loads. Any earlier read that left the first block in the cache has the same effect, including a read that failed on the damaged block, because a GET inserts each block that it decodes before it decodes the next. A lookup of an inode that the plan finds some other way, such as the inode that has a name, fetches its block itself too.

The rule for which walks load is the same everywhere: a walk over a known, sorted list of inodes that reads the state of each of them loads first, in every view that it may read a state in. A walk that reads its inodes only through lookups that an earlier walk already made, or that rereads the state of an inode that an earlier walk loaded, as a conflict does, doesn't load. So besides the classification, these walks load:

- A rebase's read of the skipped inodes, in the fork's view, and its read of the paths of the directories that its subtree checks cover, in the snapshot's view.
- The split hint's measure of the fork's net change, in the fork's two views.

The check of each plan's targets doesn't load, because it reads a plan's inode in the head through lookups that the classification already made, and rereads the inode's state only for the delete of a hidden inode or for a conflict.

A new read of the rows of many inodes picks one of three mechanisms. A walk that reads the states of a known, sorted list of inodes one after another uses this load. A read whose lookups of many inodes can run concurrently, such as a stat of many files by inode ID or a page of a listing, uses the grouped lookups of `preload_inode_groups`, which run up to 16 lookups at once, each group in its own part of the inode ID range. A scan whose next keys are likely to be read next, such as a recursive listing's scan of each directory's children, uses the scan's read-ahead.

For example, on the local store, a plan of 256 files spread among 32,000 directories sent 21 GETs of metadata segments, up to 3 GETs of data blocks at a time, and fetched 3.5 MB. With lookups that read ahead one after another, the same plan sent 28 GETs, one at a time, and fetched 3.2 MB. The cost is the bytes between joined blocks, which a GET fetches only to save a request. (The gap of 256 KiB is the constant `MAX_JOINED_READ_GAP_BYTES`, the 32 MiB is `MAX_KEY_LOAD_DECODED_BYTES`, and the 16,384 inodes are `MAX_INODES_PER_LOAD`.)

## Budgets and counters

This section describes the budget of each tier, the memory that the SSD tier uses, and the counters that each tier reports.

LoonFS keeps each kind of cache entry under a budget of its own, so that one kind can't evict another, and every cache keeps the same family of counters (hits, misses, evictions, and rejections), as [Cache ownership](cache-ownership.md) describes. The memory tier is the segment block cache, with its own counters and its own budget, the segment budget. The segment budget is separate from the budgets for [manifests](../specs/glossary.md#manifest), namespace [heads](../specs/glossary.md#head), [WAL tails](../specs/glossary.md#wal-tail), and content objects, so a burst of block reads doesn't evict a namespace's manifest or a reader's WAL tail.

LoonFS keeps decoded manifests in the manifest cache, under the manifest budget, which is 32 MiB. A read of a namespace starts from that namespace's manifest, so a manifest that isn't in memory costs a GET before the read loads any block. A manifest is charged about 10 to 60 KB for a namespace of 10,000 files (more when the namespace's writes leave more [runs](../specs/glossary.md#run)), and about 240 KB for a namespace of 1,000,000 files written in large commits. So the default budget keeps the manifests of about 600 to 3,000 namespaces of 10,000 files, or about 140 namespaces of 1,000,000 files. A namespace with a grep index has a larger manifest, because the manifest also lists the index's segments, so the budget keeps about half as many of them when the index has about as many segments as the metadata.

For example, in one measurement a server read 64 namespaces of 10,000 files in rotation. With manifests under the segment budget, the server sent a GET to load a namespace's manifest again each time it came back to that namespace, at every segment budget from 64 MiB to 160 MiB. With the manifest budget, the server sent none of those GETs. The stats that had waited for those GETs were among the slowest 2%, so the 99th percentile latency of a stat fell by about 25 ms.

The SSD tier has two settings.

- `directory` is the directory on the local SSD that the SSD tier writes its blocks to. The server creates it if it's missing.
- `max_segment_bytes` is the budget for blocks on disk, shared by every namespace that the server serves. The SSD tier charges each block its stored length, or 4 KiB for a smaller block, so the budget limits the number of blocks on disk as well as their bytes.

Each read or write of a block on disk opens and closes the block's file, so the SSD tier keeps no files open between reads.

The SSD tier also keeps its index and its write queue in memory. The index records the hashed disk key and the stored length of each block on disk, and the write queue keeps the stored bytes of the blocks that are waiting for the writer, up to 64 MiB. If the queue is full when a block is inserted, the SSD tier doesn't write the block, and the block stays in memory. That memory is the 64 MiB write queue plus the index of the blocks on disk, at 168 bytes for each block (the index's measured cost per entry):

```text
64 MiB + max_segment_bytes / 4 KiB x 168 B
```

Because the SSD tier charges each block at least 4 KiB, it keeps at most one block for each 4 KiB of its budget, so that is the most memory that the write queue and the index use. For a 10 GiB tier, it is about 484 MiB, and for a 100 GiB tier, about 4.2 GiB. (For comparison, the mean stored block in a compacted namespace of 20,000 files was 4.1 KiB.)

Why does the SSD tier have one budget for every namespace, and not one per namespace? Tenants' working sets differ by orders of magnitude, and they change over the day. For example, one tenant might read 2 GB of metadata all morning and nothing in the evening, while another reads 5 MB once an hour. A shared least-recently-used budget follows those working sets as they change, and a budget per namespace would need an operator to set and adjust a number for each tenant.

Why does the SSD tier have one budget when memory has one for each kind of entry? The SSD tier extends one cache, the segment block cache, so it keeps one kind of entry. Manifests, namespace heads, WAL tails, and content objects stay in memory under their own budgets.

Why is the default 32 MiB? A 32 MiB budget keeps the manifests of hundreds of namespaces.

Why does the SSD tier charge each block at least 4 KiB? The index keeps an entry in memory for each block on disk, and its term in `fixed` covers one entry for each 4 KiB of the budget. If the SSD tier charged each block only its stored length, a tier of small blocks could keep many more entries than the term covers (a tier of 1 KiB blocks would keep more than three times as many), and the server could use more memory than its limit. The 4 KiB minimum costs disk instead, because a tier of blocks smaller than 4 KiB keeps fewer bytes on disk than its budget.

Why does the SSD tier write blocks from a queue, and skip the write when the queue is full? Without the queue, a read that inserts a block would wait for a disk write before it returns. Without the cap, a disk that's slower than the reads would grow the queue past its term in `fixed`. A block that the SSD tier doesn't write stays in memory, and if memory evicts it, the next read of the block costs a GET, as it would on a server without the tier.

### Memory outside the block cache

Besides the block cache, every operation that reads a namespace keeps blocks of its own: the blocks of its scans' refills and the blocks in its memo. Each of these has a budget that's set by a constant, so the most memory that they use can be computed from the server's concurrency limits. A public read, a publication batch, a fold, a compaction, and a maintenance slot each read through one memo of up to 2 MiB, and each range scan that one of them runs keeps up to 2 MiB of refills. A garbage collection also keeps its live set (the object keys, content IDs, and extent filters that its roots protect), up to 64 MiB (`MAX_COLLECTION_BYTES`). A collection whose live set would exceed that budget fails. Every collection takes a collection permit, whether the scheduler or an operator starts it, and the server has `max_concurrent_maintenance` of them, so at most that many collections run at once. So, with one range scan at a time in each operation, the memory outside the block cache is at most:

```text
(max_concurrent_reads + max_concurrent_publications + max_concurrent_folds
  + max_concurrent_compactions + max_concurrent_maintenance) x (2 MiB + 2 MiB)
+ max_concurrent_maintenance x 64 MiB
```

For example, with the default counts (64 reads, 8 publication batches, 2 folds, 2 compactions, and 8 maintenance slots), the first term is 84 x 4 MiB, which is 336 MiB, and the second is 8 x 64 MiB, which is 512 MiB, so the total is 848 MiB. The 64 reads account for 256 MiB of the first term.

The formula is the worst case when each operation runs one range scan at a time. Two cases go past it. A page of a listing looks up the inodes that it lists in up to 16 groups at once, and a lookup of a file's latest revision can be a range scan over that file's revision rows, so a page can run up to 16 range scans at once. Those scans usually take one block each, because one file's revisions usually fit in one block. And a scan that has more than 32 segments open keeps one block from each, which adds about 64 KiB for each open segment past 32. In practice the memory is much lower than the formula. A scan's blocks are the same allocations that the block cache keeps until the cache evicts them, so they count once in the process, not once in the cache and again in the scan. Most collections keep a few megabytes.

An `install` job's build result is outside the formula. The job reads the result's document, which is at most 1 GiB (`MAX_BUILD_RESULT_BYTES`), decodes it, and keeps the decoded result until the job returns. While the job decodes, it keeps the stored object, the document, and the build in a buffered form, from which it makes the decoded result. In one measurement, a result of 80,000 segment descriptors had a 34 MB document, its decode kept about 180 MB at its peak (about 5.4 times the document), and the decoded result took about 40 MB (about 1.2 times). The job has a compaction permit from before its read until it returns, so at most `max_concurrent_compactions` results are in memory at once. By that measurement, in the worst case each of those jobs keeps about 5.5 GiB while it decodes a 1 GiB document and about 1.2 GiB after. A result that large is the result of a base compaction of a namespace whose manifest is at its 512 MiB limit. The result of a unit of 1,600 output segments is about 2 MiB.

## Stale and corrupted blocks

This section describes why a cached block is never out of date, and what LoonFS does with a block on disk that's damaged.

A cache of data that changes needs invalidation, and a cache on disk can return bytes that differ from the bytes that were written, for example after a crash during a write or on a failing disk.

A metadata segment is immutable, and its key includes a generated segment ID, so the bytes under a segment's key don't change (see [Numbered objects and generated IDs](../specs/format.md#23-numbered-objects-and-generated-ids)). A cached block is a copy of bytes that the next GET would return unchanged, so the block cache needs no invalidation. A [fold](../specs/glossary.md#fold) or a [compaction](../specs/glossary.md#compaction) writes new segments under new IDs, and the blocks of the segments that a compaction rewrote leave the cache when the eviction policy removes them. Blocks of a segment that [garbage collection](../specs/glossary.md#garbage-collection-gc) deletes leave the cache in the same way.

LoonFS checks a block's stored length and CRC32C when it reads the block from the store, and the SSD tier checks them again, against the caller's handle, when it reads the block from disk. If a block on disk fails the check, or the disk read fails, the SSD tier deletes the entry and returns a miss, and the caller fetches the block from the store again.

The SSD tier's directory contains nothing that the server depends on, so an operator can delete its contents at any time, and the reads that follow miss and go to the store. A server without an SSD tier keeps blocks in memory alone, and every block that isn't in memory costs a GET.

Why check a block from disk if it passed the check when it was loaded from the store? The disk can return different bytes than the SSD tier wrote, and a damaged block could still decode into rows, so without the check a read could return wrong metadata. The check costs a CRC32C over the block's stored bytes, which the decode reads anyway.

## Running the SSD tier

This section describes what an operator configures and sees, and what a client sees.

An operator chooses whether a server keeps blocks on local disk, and how much disk to use, and needs to see whether the disk saves requests. The SSD tier is optional and off by default. With it off, the server uses the memory implementation. On a server with the tier, the first read of a block that the server hasn't inserted costs a GET, as it does without the tier, and later reads of that block come from memory or from disk instead of the store, including reads after a restart. A tenant whose blocks aren't cached pays for its first pass over its metadata, and its later passes read from memory or disk, even when other tenants' reads have pushed its blocks out of memory.

A client gets the same results with or without the tier, because the tier changes what a read costs and not what it returns. A read that misses memory and finds its block on disk waits for a read from local disk instead of a GET.

The block cache's metrics keep one cache name, `segment`, in the grammar of the other cache metrics (`loonfs_<cache>_cache_*`), and they report each tier under a `tier` label with the value `memory` or `ssd`. The object cache's metrics use a `key_class` label in the same way. For example, `loonfs_segment_cache_gets_total{tier="ssd",result="hit"}` records the gets that the SSD tier served from disk, and `loonfs_segment_cache_gets_total{tier="ssd",result="miss"}` records the gets that went to the store. Manifests have a budget of their own, so the manifest cache reports a family of metrics of its own, `loonfs_manifest_cache_*`.

The SSD tier records each block that it finds in its directory at startup as an insert, in `loonfs_segment_cache_inserts_total{tier="ssd"}`. The rejections family, `loonfs_segment_cache_rejections_total`, has the same `tier` label and records the blocks that a tier didn't keep. The SSD tier records a rejection when the write queue is full, when the write fails, when the tier is already closed, or when the block is larger than the whole budget, and in each case the block stays in memory. The SSD tier's gauge, `loonfs_segment_cache_retained_stored_bytes`, reports the bytes charged to the blocks on disk. Each block's charge is the larger of its stored length and 4 KiB, plus the index's own allocation for the block, and `max_segment_bytes` limits that same charge. So the gauge can report more bytes than the disk keeps, for example on a tier of blocks smaller than 4 KiB. The SSD tier has a gauge of its own because the disk keeps stored bytes, and the memory gauge, `loonfs_segment_cache_retained_decoded_bytes`, reports decoded bytes.

## Costs

This section lists what the block cache and its SSD tier cost.

| | Cost |
| --- | --- |
| Memory | The memory tier keeps decoded blocks, as the memory implementation does. The SSD tier's 64 MiB write queue and its index, at 168 bytes for each block on disk, are a term in `fixed` |
| Disk | Up to the SSD tier's budget (less on a tier of blocks smaller than 4 KiB), and a write for each inserted block that isn't on disk yet, including the blocks of the segments that folds and compactions write |
| CPU | A disk hit is checked and decoded again. A read decodes every block it fetches |
| Requests | The first read of a block that the server hasn't inserted costs a GET, with or without the tier. A disk hit costs no request |
| Code | One interface with two implementations, and no cache under the block cache |

## Acceptance measurements

This section describes the three measured cases that the SSD tier has to pass before LoonFS adopts the tier.

The SSD tier costs memory, disk, and CPU, so it's worth adopting if it removes requests and latency in the cases it's built for. Each case runs the same reads on a server with the SSD tier and on a server without it, next to the bucket:

| Case | Namespaces | Reads measured |
| --- | --- | --- |
| Restart | A built namespace of 100,000 files, and a restart of the server | The first 100 stats and first-page listings after the restart |
| Working set | A namespace of 1,000,000 files, with a memory budget smaller than its metadata | Stats and listings across the namespace |
| Many namespaces | More namespaces than the memory budget can keep | Reads of each namespace in rotation |

Each case compares the two servers' store requests per call and their latency distributions (p50, p90, and p99), and reads the peak memory of the server with the SSD tier against its memory limit. LoonFS adopts the SSD tier if, in all three cases, the server with the tier sends fewer requests per call and has lower latency, and its peak memory stays within its memory limit.

## What the format and API specs say

- The format's requirements don't cover caches, because caches belong to the runtime. [Block-segment encoding](../specs/format.md#a7-block-segment-encoding) defines the stored length and CRC32C that a block is checked against when it's read from the store and again when it's read from disk, and [Numbered objects and generated IDs](../specs/format.md#23-numbered-objects-and-generated-ids) defines the generated segment IDs that make each segment's key refer to one immutable object.
- The API specification leaves caches to the implementation, and a read returns the same metadata with or without the SSD tier.
- [Caching and combined reads](metadata-block-storage.md#caching-and-combined-reads) describes the block cache and the reads that LoonFS combines.

## Alternatives considered

Keep manifests under the segment budget. Blocks that reads of other namespaces load can then evict a manifest while its namespace goes unread, and the next read of the namespace sends a GET for the manifest before it reads any block.

Keep each namespace's current manifest with its cached head, outside any budget. The default head budget keeps about 18,000 heads, and their manifests could take about 1 GB for namespaces of 10,000 files, or about 4 GB for namespaces of 1,000,000 files. Charging the manifests to the head budget instead would let the manifest of one large namespace evict hundreds of heads.

Keep index and filter blocks under a budget of their own as well. In the measurement that read 64 namespaces in rotation, such a budget saved no GET of an index or filter block at any segment budget from 64 MiB to 160 MiB, so it would add a setting and a family of counters without saving requests.

Put a disk tier under the decoded cache, with its own budget and its own rules, that keeps the stored bytes of some block kinds and not others (for example, index and filter blocks but not the data blocks that scans read). The server then has two caches that keep different sets of blocks under different rules. A block that one cache evicts can stay in the other, a block that a read uses can be one that the disk tier skips, and each cache needs its own counters.

Write a block to disk when it leaves memory, instead of when it's loaded from the store. The disk then keeps the blocks that memory evicted, and a block isn't kept in both tiers. But a block in memory is decoded, and the handle's checksum covers its stored bytes. So either the memory tier keeps each block's stored bytes beside its decoded form, which takes memory budget away from decoded blocks, or the disk keeps a second encoding of each decoded block with a checksum of its own, which a disk hit checks and decodes with different code than a block read from the store.

Cache byte ranges at the object-store layer, under the block cache, in aligned chunks of each object (for example, 1 MiB). Chunk boundaries don't fall on block boundaries, so a block that crosses a boundary needs two chunks, and a read of one 20 KB block fetches and keeps a whole chunk, most of which no read asked for. The block cache above it already keeps the blocks that reads use, so the range cache spends its budget on the bytes around them.

Set a separate SSD budget for each namespace. An operator then sets one number for each tenant, and the working sets move away from those numbers. A tenant that grows misses while other tenants' budgets sit unused, and a tenant that goes idle keeps disk that a busy tenant could use.

Keep whole segment objects on disk instead of blocks. A segment's target size is 8 MiB decoded and a data block's is 64 KiB, so a page that needs a few blocks of a segment brings in about 128 of them. The disk fills with bytes that no read uses.

Raise the memory budget instead of adding a disk tier. Memory costs about an order of magnitude more per byte than local SSD, so keeping the same working sets costs much more, and memory is empty after a restart, so every namespace still starts cold.
