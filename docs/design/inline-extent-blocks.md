# Inline extent blocks

This note proposes a change to where a `content_layouts` segment stores the bytes of each layout row's [inline extent](../specs/glossary.md#inline-extent). In the [Inline extents](inline-extents.md) design, a [layout](../specs/glossary.md#layout) row stores up to the inline threshold (64 KiB by default) of its [chain](../specs/glossary.md#chain)'s recent bytes inside the row, so the bytes are inside a data block of the layouts family. With this change, the data blocks no longer contain the bytes. The segment stores each row's inline extent as a separate compressed section after its data blocks, which this note calls the row's "inline extent block", and the segment's index records where each data block's inline extent blocks start. A lookup of a chain's layout row then reads a data block of a few hundred rows instead of a block that's mostly file bytes. The row and its bytes stay in one segment object, so retention, collection, forks and snapshots need no new rule.

This design amends [Inline extents](inline-extents.md). It would change these parts of the storage format:

- [File contents and ownership](../specs/format.md#15-file-contents-and-ownership) and [Content verification](../specs/format.md#45-content-verification): the segment stores an inline extent's bytes in an inline extent block, which a read fetches when it isn't cached.
- [Publishing a manifest](../specs/format.md#72-publishing-a-manifest): step 3 of the fold protocol and step 1 of the extent assembly rules, where the fold reads an inline extent's bytes.
- [Statistics](../specs/format.md#74-statistics): the statement that `metadata_stored_bytes` includes the layout rows' inline extents becomes one about the inline extent blocks. The metric still sums the segments' stored bytes, but its value changes a little, because each inline extent is compressed alone.
- [Metadata rows and row keys](../specs/format.md#a6-metadata-rows-and-row-keys): the `content_layout` row's `inline_extent?` byte string becomes the inline extent block's stored length and checksum.
- [Block-segment encoding](../specs/format.md#a7-block-segment-encoding): the inline extent blocks, the new offset in each index entry, and the checks of both.
- [Reference-implementation sizing and admission defaults](../specs/format.md#c4-reference-implementation-sizing-and-admission-defaults): the target segment size and the compaction's input bound, which both count inline extent blocks.

The glossary entries for [Inline extent](../specs/glossary.md#inline-extent) and [Content reference](../specs/glossary.md#content-reference) also change, because both say that the layout row stores the bytes. The API specification doesn't change.

## What inline extents cost a layout lookup

This section describes the costs of keeping inline extents inside the data blocks, and what the lab measured.

A data block closes at about 64 KiB of decoded entries, and a layout row with a full inline extent is about 64 KiB long, so a data block of the layouts family can contain as few as one row. Rows that large have three costs, and the [Costs](inline-extents.md#costs) section of that note lists all three:

- **Planning an append reads a block of file bytes.** Planning an append reads the appended chain's size and creator from the chain's greatest layout row, which is the longest row, and the newest of those if several are as long. `content_head` in `crates/loonfs-core/src/metadata/view_revisions.rs` reads them, and `path/write/plan_append.rs` calls it. It reads the row through `content_layout`, which loads the whole row, with its inline extent, from a block that rarely contains the next lookup's row.
- **The block cache keeps few layout rows.** The [block cache](block-cache.md)'s segment budget (256 MiB by default) keeps about 4,000 blocks of 64 KiB, so about 4,000 chains' rows when every row has a full inline extent.
- **A cold read of one small file loads other files' bytes.** The data block that contains the file's row also contains up to 64 KiB of other files' bytes.

The lab measured the first cost on a machine in the same region as the store's bucket (`analysis/turns-timeline-20261211.md` in the lab repository). The measurement used the agent turns phase (`agent_sessions_turns`) of the agent sessions workload at 100,000 files, in which sessions append to transcripts and logs, and ran it "appends alone", a scenario in which each session replaces its state files in its first turn and in no later turn, so the phase is almost all appends. LoonFS plans commits one at a time, in order, in a task that this note calls the commit worker, so every commit queued behind a plan waits for that plan's GETs. The lab measured the GETs that the commit worker's plans sent, which include the reads of chains' sizes and creators (the timeline couldn't separate the layouts family from other metadata families). On LoonFS `34af5d43b`, which has inline extents, the plans sent about 2,550 GETs with a median response size of about 71 KiB, and the phase made 396.0 and 399.3 appends a second. On `0a6269935`, before inline extents, the plans sent 129 to 222 GETs of about 11 KiB, and the phase made 543.1 to 547.9 appends a second.

Draft loonfs/loonfs#2047 reads the chain's size, commit sequence and creator for an append in the commit's caller, before the plan (see [Loading a commit's rows before the in-order plan](commit-lookups.md)). With that change, the phase made 509.2 to 521.7 appends a second in four runs, two of `ed1d7ac56` and two of its earlier commit `8a0ae311b`, which has the same code. The reads moved and didn't get smaller or fewer. The callers sent 2,614 to 2,971 GETs that returned 159.3 to 192.9 MiB, against 430 and 588 GETs that returned 2.7 and 3.4 MiB on `34af5d43b`. This design is expected to make those reads smaller, and to make more of them block-cache hits, because a block of rows without bytes contains the rows of a few hundred chains.

## The segment layout

This section describes where a segment stores inline extents, what a layout row records, and how a reader finds a row's bytes.

An inline extent block stores the bytes of one layout row's inline extent, compressed with zstd as one section, as a data block is. No block is shared between rows, and no inline extent stays inside its row, whatever its length, so an inline extent has one form.

The inline extent blocks follow the segment's last data block, in row order and contiguous, and the extent filter, the Bloom filter and the index block follow them, as today:

```text
+------------+-----+------------+--------------+-----+--------------+---------------+--------+-------+
| data block | ... | data block | inline ext 0 | ... | inline ext n | extent filter | filter | index |
+------------+-----+------------+--------------+-----+--------------+---------------+--------+-------+
```

In every family the data blocks stay contiguous from offset 0, so the index decoder, grep's reader and the SSD tier of the block cache read data blocks as they do today.

This design replaces the row's byte string `inline_extent?` with `inline_extent_block?`, which has two fields, the block's stored length (`stored_bytes`) and its CRC32C (`crc32c`). The block's decoded length is the layout's `inline_extent_bytes`, which the row already records, so no length is recorded twice. A row has `inline_extent_block?` exactly when its `inline_extent_bytes` isn't 0. The row records no offset.

Each entry of a `content_layouts` segment's index also records the absolute offset at which the inline extent blocks of that data block's rows start (`inline_extents_offset`). A data block's rows have their blocks adjacent and in row order, so a row's block starts at that offset plus the stored lengths of the blocks of the rows before it in the same data block. For example, if a data block's entry records 5,000,000 and the block's first three rows have blocks of 900 bytes, none, and 1,200 bytes, the third row's block starts at 5,000,900. So a reader never follows an offset that a row supplies, and a row can't refer to another row's block, to a gap, or into the data blocks. Entries of other families have no such field.

A segment is built in memory and written with one put (`MetadataSegmentWriter` in `crates/loonfs-core/src/segment/build.rs` and `SegmentBlocksBuilder` in `crates/loonfs-types/src/segment_blocks.rs`). The segment writer takes a row and its bytes together, compresses each inline extent into a second buffer as it adds the row, and notes the second buffer's length when each data block's first row is added. When the segment closes, the builder appends the second buffer after the last data block, and each entry's `inline_extents_offset` is the data blocks' total length plus the noted length. The index is encoded at close today, after every block is in place, so this placement needs no second kind of offset and no second pass over the rows.

A data block still closes at 64 KiB of decoded entries. A layout row with an inline extent and no object extent is 263 bytes before compression, not counting the inline extent's bytes (see [Costs](inline-extents.md#costs) in that note), and the two new fields add about 20 bytes, so a data block contains about 230 such rows. (The 20 bytes is an estimate that assumes CBOR field names and 4-byte integers, and the 230 rows follows from it.) A segment closes at the usual targets, 8 MiB decoded or 65,536 rows, and the 8 MiB counts the decoded bytes of its rows and of its inline extent blocks, so a layouts segment stays about as large as today (an estimate).

The storage format hasn't been released, and changes before the stable format keep version 1 (see [Strict decoding and evolution](../specs/format.md#123-strict-decoding-and-evolution)). A `content_layouts` row that an earlier build wrote with an `inline_extent` field has a field that this design removes, so a build of this design rejects the row and the data block that contains it.

## Reading

This section describes the layout lookup, the one function that reads a row's inline extent block, what each costs, and which callers read a block.

The layout lookup (`content_layout`) returns the chain's greatest layout row without its bytes, with the descriptor of the segment that the row came from and the row's block location, which is the block's offset and stored length. (For a segment that a fork inherited, the descriptor includes the namespace whose prefix stores the object.) The scan has that descriptor in `SegmentRowIterator::current_segment` (`crates/loonfs-core/src/compaction/run_iterator.rs`), and today `combine_segment_rows` in `crates/loonfs-core/src/segment/scan.rs` drops it. A layout row in the WAL tail never has an inline extent.

`content_head` and `content_published` use that row as they do today, so there is no separate lookup of a chain's size and creator, and the in-memory layout row never contains bytes. A lookup scans the data blocks of every run whose Bloom filter may contain the chain's content ID and takes the greatest row, so an older row in an older run costs a data block, as today, and no inline extent block.

One function reads a row's inline extent block from the row's segment, through the block cache, and runs the three checks of [Block-segment encoding](../specs/format.md#a7-block-segment-encoding) on it (stored length, CRC32C, and the decoded length, which is the layout's `inline_extent_bytes`). Two callers use it:

- `ContentLocation::resolve` in `crates/loonfs-core/src/storage/content_location.rs`, which every reader and writer of a chain's bytes goes through. It cuts the layout at the reference's size or at the first byte that the WAL tail still contains ([Content verification](../specs/format.md#45-content-verification)), and calls the function only when the cut layout ends inside the inline extent.
- The fold, for the bytes of the greatest row's inline extent (see [Folding](#folding)).

For example, a restore of a revision that ends before the newest layout's inline extent reads no inline extent block on the commit path, because the cut layout ends inside the object extents.

A segment of at most 256 KiB stored is fetched whole on its first read (`MAX_WHOLE_SEGMENT_LOAD_BYTES` in `crates/loonfs-core/src/segment/index_block_load.rs`), and that fetch inserts every data block of the segment into the cache. This note calls that size the "whole-fetch limit". With this design the whole fetch also inserts the segment's inline extent blocks, so a cold read of a small file in a small segment sends one GET, as today.

| Case | Today | With this design |
| --- | --- | --- |
| Cold layout lookup, no bytes needed | One data block, mostly file bytes | One data block of about 230 rows |
| Cold read of a small file, segment over the whole-fetch limit | One data block | One data block, then the file's inline extent block, from the same object |
| Cold read of a small file, segment within the whole-fetch limit | One GET of the whole segment | One GET of the whole segment |

The block cache keeps inline extent blocks as a new kind of segment block, keyed like every other block by the segment's object key, the block's kind and its offset. Because the offset follows from the index and the row's position, a cache hit under that key is the row's own block.

These are the callers of the layout lookup in `crates/loonfs-core/src`:

| Caller | Reads the block | On the commit path |
| --- | --- | --- |
| A read of a file's bytes (`path/read/file_reads.rs`) | When the cut layout ends inside the inline extent | No |
| A content reference read (`read_content_ref` in `engine.rs`) | When the cut layout ends inside the inline extent | No |
| A direct download (`materialize_content_layout` from `file_reads.rs`) | When the cut layout ends inside the inline extent | No |
| A fold (`fold_chain_content` and `write_tail_content` in `storage/tail_content.rs`) | For the greatest row's bytes | No |
| Append planning (`content_head`) | No | Yes |
| An append that starts a new chain (`materialize_content_layout` in `plan_append.rs`) | When the base's cut layout ends inside the inline extent | Yes |
| A copy or a restore (`copy_content` in `path/write/plan_transfer.rs`, `carry_revision_layouts` in `path/write/session.rs`) | When the cut layout ends inside the inline extent | Yes |
| The creator of an empty chain (`materialize_content_layout`) | No | Yes |
| A merge's count of a reference's extents (`fork_layout_extents` in `merge/net_change.rs`) | When the cut layout ends inside the inline extent | No |
| A merge's writes (`net_change.rs`) | When the cut layout ends inside the inline extent | No |

`read_content_ref` and `carry_revision_layouts` also call `content_published`, which reads no block. Neither does a fold's corruption check for a chain whose tail pieces start at offset 0, which looks for a layout row of the chain in the fold's basis manifest (`basis_content_layout`) and uses only whether one exists. A merge's count reads a block before it needs the bytes, because `ContentLocation::resolve` reads it and the count uses only whether the cut layout ends inside the inline extent. The merge's write then finds the block in the block cache.

## Folding

This section describes how a fold reads and writes inline extent blocks.

The fold's rules in [Publishing a manifest](../specs/format.md#72-publishing-a-manifest) don't change. In the inline extent case of [Folding](inline-extents.md#folding), a chain with pieces in the fold's tail has an inline extent of R bytes in its greatest layout row and P bytes of new pieces. The fold reads the R bytes through the function that reads a row's block, and writes the new row's R + P bytes as one new inline extent block. A new small file costs the fold no read.

A fold inserts every block of the segments that it writes into the block cache (`insert_written_segment` in `index_block_load.rs`), and with this design that includes the inline extent blocks. The next fold that covers an append to a chain reads the chain's R bytes, so without the insert every fold of the agent sessions workload would send one GET for each appended chain. The insert has three costs:

- **One cache entry for each folded small file.** A fold of 4,000 small files adds 4,000 entries to the segment budget.
- **One SSD file for each block.** The SSD tier (`crates/loonfs/src/metadata_cache/`) stores each block's stored bytes as a file of its own, charges it its stored length or 4 KiB, whichever is larger, and keeps 168 bytes of index in memory for it. So 4,000 small files take up to 15.6 MiB of the tier's budget (4,000 times 4 KiB). A fold's insert reaches the tier through `TieredSegmentBlocks::insert_block`, which queues the write unless the tier's 64 MiB write queue is full.
- **Pressure on other namespaces.** All the namespaces of a server share the segment budget, so a fold of many small files can evict other namespaces' blocks, such as the blocks that path lookups read.

## Compaction

This section describes how a compaction of the layouts group reads, checks and writes inline extent blocks, and how it bounds their memory.

A compaction reads its inputs' rows as it does today, and its retention keeps or drops each layout row by the row alone (see [Row retention during a base compaction](../specs/format.md#103-row-retention-during-a-base-compaction)). For each row that it keeps, the compaction runs the three checks of [Block-segment encoding](../specs/format.md#a7-block-segment-encoding) on the row's block, which means decompressing it, and then copies the stored bytes to its output as they are. A dropped row's block isn't read or written. So every reader of a section runs the same three checks, and a compaction can't publish a damaged block under a new object checksum. What the copy saves is compressing the bytes again and encoding them into a row.

Each iterator of a compaction keeps a "block range", a span of adjacent inline extent blocks of its input that it fetched in one ranged GET. Retention runs in `run_cluster` in `crates/loonfs-core/src/compaction/group_compaction.rs`, after the iterator returns the row. When a row that the compaction keeps has a block outside the iterator's block range, the compaction fetches a new range, from that row's block up to 2 MiB (`ITERATOR_FETCH_TARGET_BYTES`) of stored bytes or the iterator's share, whichever is smaller, and always at least that one block. A dropped row never starts a fetch, so a long sequence of dropped blocks (the older rows of an appended chain, for example) is skipped. An input segment within the whole-fetch limit is fetched whole when the compaction loads its index, as today, and its block ranges are slices of that object.

A compaction keeps at most 64 MiB of decoded data-block input in memory today, shared equally between its open iterators (`max_decoded_input_bytes_per_step` and `refill_iterators` in `run_iterator.rs`). With this design, an iterator's share also counts the stored bytes of its block range and the buffer that the compaction decompresses one block into to check it, which is at most the inline threshold.

A compaction inserts the data blocks of an output segment within the whole-fetch limit into the block cache, because the first fetch of that segment would insert them, and with this design it also inserts that segment's inline extent blocks.

## Validation

This section describes the checks that keep a segment's index, its rows and its inline extent blocks consistent, and which code runs each check.

- **The index alone.** The index decoder (`decode_index_block` in `segment_blocks.rs`) checks, as today, that the data blocks are contiguous from offset 0. With this design it also checks that either every entry has `inline_extents_offset` or none does, and, when they do, that the first entry's offset is where the last data block ends and that the offsets don't decrease. These checks need nothing from the descriptor, so the SSD tier, whose `decode_stored_block` has only a key, a block kind and a handle, runs them on every index that it reads.
- **The index against the descriptor.** A `content_layouts` segment's entries have the field and other families' entries don't, and the last entry's offset is at most the extent filter's offset. `load_segment_index` and `load_segment_index_for_compaction` in `index_block_load.rs` check this beside `into_index`, after the index is decoded or returned by the cache, so the check runs on cache hits too. Grep's reader (`crates/loonfs-grep/src/index_read.rs`) requires that no entry has the field.
- **Each data block's interval.** One new function in `segment_blocks.rs` takes a decoded layouts data block, its entry's offset, and the offset where its interval ends, which is the next entry's offset or, for the last data block, the extent filter's offset. With checked arithmetic, it checks that a row has `inline_extent_block?` exactly when its `inline_extent_bytes` isn't 0, and that the stored lengths of the data block's rows fill the interval exactly, and it returns each row's block location. `SegmentRowIterator::fill` in `run_iterator.rs` calls it for each data block that it loads from a `content_layouts` segment, because `fill` is the one place where every scan (`segment/scan.rs`) and every compaction (`group_compaction.rs`) pairs a loaded data block with its place in the index. (Today `load_data_blocks` receives only the entries of the blocks that a refill loads, so `fill` also has to pass the end of the last block's interval.) The cached decoded block doesn't contain the locations, so the check runs on every fill, at the cost of an addition for each row.
- **Each block.** The function that reads a row's block, and a compaction before it copies a block, run the three checks of every section.

So a lookup of one chain's layout finds a segment whose index and rows disagree before it fetches any file bytes.

## What stays the same

This section lists the parts of the format and the other designs that this design leaves unchanged.

- **The WAL and the commit path.** What a commit includes, the WAL decoder's rule that no commit's layout has an inline extent, and the inline budgets don't change.
- **The layout rules and the inline threshold.** The rules of [Content layouts](../specs/format.md#content-layouts) and the fold's cases in [Inline extents and objects](../specs/format.md#inline-extents-and-objects) don't change.
- **Retention, collection, forks and snapshots.** A row and its block are in one segment object, every segment writer writes them together, and a compaction keeps or drops them together. So these work as [Inline extents](inline-extents.md) describes, and garbage collection's extent filters don't change, because an inline extent block references no object.

## Costs

This section describes what this design costs.

- **A cold read of a small file sends one more GET when its segment is larger than the whole-fetch limit.** The read fetches the data block and then the inline extent block, one after the other, as it fetched the layouts block and the content object before inline extents. In exchange, it fetches the file's bytes and not a 64 KiB block of other files' bytes.
- **Similar small files compress worse.** Each inline extent block is its own zstd frame, so bytes that repeat across files (common license headers, for example) compress only within one file. A one-off local measurement compared the two. It isn't a lab run. It used the LoonFS repository's own tracked text files of at most 64 KiB at `34af5d43b` (1,064 files, 14,510,457 bytes, or 13.8 MiB), with zstd at level 3, the level of every section (`ZSTD_LEVEL` in `segment_blocks.rs`). Compressed one file at a time, the files take 3,916,645 bytes. Shuffled and compressed in packs of at least 64 KiB, they take 3,705,241 bytes, so one file at a time is 5.7% larger. For the 309 files of at most 4 KiB (500,182 bytes), the figures are 206,626 and 163,016 bytes, 27% larger. The lab's workloads generate files that don't compress, so the lab can't measure this cost.
- **Compaction rewrites every byte that it keeps, and decompresses each kept block.** It also reads each input in two ways, its data blocks in refills and its kept rows' inline extent blocks in block ranges, so a compaction of a large input sends about one more GET for each 2 MiB of inline extent blocks that it keeps. A block range is fetched when the compaction reaches a kept row, after retention, so these GETs run one at a time in the compaction's loop, not with the other iterators' refills.
- **A segment writer keeps more memory at close.** Today a builder appends every section to one buffer (`finish_data_block` and `build` in `segment_blocks.rs`). With this design, the builder copies the second buffer after the first when the segment closes, so for a moment it keeps both copies of the inline extent blocks before the one buffer becomes the put's body.
- **More sections, and more cache entries.** A segment of 65,536 small files has 65,536 inline extent blocks, each with its own CRC32C. The block cache and its SSD tier have a new block kind and keep an entry for each small file read or folded, with the costs that [Folding](#folding) lists. Each entry's key (the segment's object key) is small next to a block of a few kilobytes and large next to a file of a few bytes.

## Other notes and the specification

This section lists the statements in other notes that a build of this design would change.

- [Inline extents](inline-extents.md): that a cold read of a small file makes one lookup in the layouts family ([Reading](inline-extents.md#reading)), that the layout row stores the bytes and a fold takes them from the row's block ([Layouts with inline extents](inline-extents.md#layouts-with-inline-extents) and [Folding](inline-extents.md#folding)), that small files share the layouts family's blocks ([Reasons against keeping values in segments](inline-extents.md#reasons-against-keeping-values-in-segments) and [Costs](inline-extents.md#costs)), and the expected results and stop condition on requests per call in [Measurements](inline-extents.md#measurements), which [Measurements](#measurements) below replaces.
- [Block cache](block-cache.md): a fold inserts inline extent blocks, a compaction inserts them for a segment within the whole-fetch limit, and a read of a small file fetches a data block and then an inline extent block, where [What a read fetches](block-cache.md#what-a-read-fetches) says that a lookup of one key fetches one block.
- [Metadata block storage](metadata-block-storage.md): the segment diagrams, and the description of a whole-segment fetch.
- [Metadata streaming compaction](metadata-streaming-compaction.md): the input bound, which also counts block ranges, and the output segment target, which counts inline extent blocks.
- [Loading a commit's rows before the in-order plan](commit-lookups.md), in the revision of draft #2047: that a data block of the layouts family can contain as few as one row, so that a cold read of a chain's size and creator serves one chain.

These notes need no change:

- [Content collection](content-collection.md) reads extent filters, which don't change.
- [Merge publication](merge-publication.md) writes layout rows that have no inline extent.
- [Grep across a pool](grep-across-a-pool.md) and [Content search index](content-search-index.md) read grep segments, which have no inline extent blocks.
- [The replaced-manifest window](replaced-manifest-window.md) concerns which manifests a reader may still use, and this design adds no manifest or object.

## Measurements

This section describes what the lab measures before LoonFS ships this design, and the results that would stop the design.

The lab builds this design on top of draft #2047 (`ed1d7ac56`), whose reads of chains' sizes and creators this design makes smaller. The build reads each inline extent block inside a timeline span of its own, so the lab's timeline separates those GETs from the data block GETs of the same key class (`metadata_segment`).

The lab runs the agent turns phase at 100,000 files appends alone (`s3-workloads-100k-agent-sessions-appends-alone`) and with the normal mix (`s3-workloads-100k-agent-sessions`), with the timeline, at least twice each, interleaved with runs of `ed1d7ac56` and `0a6269935`. It also runs the read measurements of the 100k workloads once on each of the three builds, including the app drive workload (`app_drive_user_ops`), which reads and replaces files of 32 KiB. It compares the results with these runs of `analysis/turns-timeline-20261211.md`:

| Build | Mix | Runs |
| --- | --- | --- |
| `0a6269935` (before inline extents) | Appends alone | `20261211T032331Z`, `20261211T034317Z`, `20261211T055159Z` |
| `34af5d43b` (inline extents) | Appends alone | `20261211T031304Z`, `20261211T033309Z` |
| `ed1d7ac56` (#2047) | Appends alone | `20261211T054247Z`, `20261211T061036Z` |
| `8a0ae311b` (#2047, the same code as `ed1d7ac56`) | Appends alone | `20261211T040429Z`, `20261211T042249Z` |
| `0a6269935` | Normal mix | `20261211T050653Z` |
| `34af5d43b` | Normal mix | `20261211T045302Z` |
| `ed1d7ac56` | Normal mix | `20261211T044104Z`, `20261211T052132Z` |

A "layouts unit" in the table below is a compaction unit of the layouts group, which merges segments of the layouts family.

| Area | What the lab records | Expected with inline extent blocks |
| --- | --- | --- |
| Appends | Appends a second, append p50 and p99, plans' and callers' GETs with their bytes and summed latency, by timeline span | The rate is above #2047's 509.2 to 521.7 appends alone, near `0a6269935`'s 543.1 to 547.9. The callers' GETs fall well below 2,614 and return far less than 159.3 MiB. |
| Cache | Segment cache misses and evictions in the agent turns phase and the app drive's reads | Fewer misses than `ed1d7ac56`. The app drive's reads evict no blocks, as at 16 KiB and 8 KiB in `analysis/inline-threshold-sweep-20261210.md`. |
| Reads | The `read_small`, `read_revision`, app drive and `agent_sessions_resume` read measurements, at p50 and p95 with requests per call | Warm reads after a fold send no request. A cold small read sends at most the requests that `0a6269935` sends. |
| Compaction | Each layouts unit's wall time, stored bytes read and written, GETs, and peak RSS | Layouts units take no longer in total than on `34af5d43b` (55.6 and 51.4 s appends alone). |

LoonFS doesn't ship inline extent blocks if any of these is true:

- Appends alone, the build makes fewer appends a second than every one of the four runs of #2047, or its agent turns phase sends at least as many store GETs as the fewest of #2047's runs (4,621, in `analysis/turns-timeline-20261211.md`).
- A read measurement in the table above gets more than 10% slower at p50 or p95 than on `0a6269935`, or sends more requests per call than on `0a6269935`.
- The layouts units take longer in total than on `34af5d43b`, or peak RSS is more than 64 MiB above `34af5d43b`'s in any phase.

## Alternatives considered

This section describes the designs that were considered, and where each one breaks down.

- **The blocks before the data blocks, with an absolute offset in each row.** The segment writer would have each block's offset when it adds the row. But a reader would follow an offset that a row supplies, so a damaged row could point to another row's block of the same length and pass every check of the block. The data blocks would also no longer start at offset 0, which changes the index decoder, grep's reader and the SSD tier.
- **Several rows' bytes in one block of about 64 KiB.** Small files would share compression (packs are 5.4% smaller in total, and 21% smaller for files of at most 4 KiB, as [Costs](#costs) measures), and a segment would have fewer sections. But a read of one file would load other files' bytes, and a compaction that drops some rows would have to decompress and pack the kept bytes again.
- **Small inline extents kept in the row under a cap.** A file of a few bytes would cost no block and no second GET. But an inline extent would have two forms that every reader and the compaction handle, and the cap would be a second size setting beside the inline threshold.
- **A cap on the rows of a data block.** No format change. But a block of one row with a 64 KiB inline extent would still be 64 KiB, so a lookup of a chain's size and creator would still read file bytes.
- **The bytes in separate objects, or in a family of their own.** [Alternatives considered](inline-extents.md#alternatives-considered) in that note rejects both.
- **A lower inline threshold.** In the normal mix on `34af5d43b` (`analysis/inline-threshold-sweep-20261210.md`), the agent turns phase made 238.8 appends a second at 16 KiB and at 8 KiB, inside the range of 232.7 to 239.8 at 64 KiB, and sent 5,700 to 7,700 more PUTs, so a lower threshold doesn't make appends faster and adds PUTs.
- **A lookup that always returns the row with its bytes.** But a lookup of a chain's size and creator would then read file bytes, which is the cost that this design removes, or a second kind of lookup would exist beside it.
- **A fold that doesn't insert inline extent blocks into the cache.** The cache would keep more of other blocks, but every fold would send the GETs that [Folding](#folding) describes.
- **A compaction that copies a block after checking only its stored length and CRC32C.** But a valid CRC32C can cover a zstd frame that doesn't decode, or that decodes to the wrong length, and a compaction checks its output objects only by HEAD, so it would publish that block under a new object checksum.
- **Each data block's inline extent blocks just before that data block.** A cold read could fetch a data block and its rows' blocks in one GET. But a data block of about 230 rows can refer to several MiB of blocks, so the GET would fetch many files' bytes.
