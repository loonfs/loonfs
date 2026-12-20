# Metadata block storage

LoonFS stores filesystem metadata in immutable segments, arranged in sorted runs that compaction rewrites into fewer, larger runs. Each namespace manifest describes the complete set of segments needed to reconstruct its folded state. Recent changes are read from the write-ahead log (WAL) until a fold writes them into new segments.

The main storage tradeoff is between object size and read amplification. Larger objects mean fewer objects, and they can be efficient to write, but a metadata lookup shouldn't have to download a whole object. So LoonFS divides each segment into sections that can be read independently.

This note explains that layout and the read path. [Block-segment encoding](../specs/format.md#a7-block-segment-encoding) in the storage format defines the durable encodings and the required behavior, and [Metadata streaming compaction](metadata-streaming-compaction.md) describes the compaction implementation and its resource limits.

## Segment objects

A segment contains sorted rows from one metadata family. The object contains data blocks, a Bloom filter, and an index, in that order. A `content_layouts` segment also has an extent filter between its data blocks and its filter:

```text
+------------+------------+-----+------------+--------+-------+
| data block | data block | ... | data block | filter | index |
+------------+------------+-----+------------+--------+-------+

+------------+-----+------------+---------------+--------+-------+
| data block | ... | data block | extent filter | filter | index |
+------------+-----+------------+---------------+--------+-------+
```

The extent filter is a Bloom filter over the names of the content objects that the segment's layout rows reference, such as `con_3s0drmj8em84yb4mnetqkz2j0x` for a whole object. Garbage collection reads it to keep the objects that a rooted segment references without reading the segment's rows (see [Content collection](content-collection.md)). Lookups don't read it.

The target size of a data block is about 64 KiB before compression. Keys within a family often share long prefixes, so most entries store a shared-prefix length and the rest of the key, instead of another complete key. Entries at restart positions store the full key.

Each data block is compressed separately with zstd. The index block is also compressed, but the Bloom filter block and the extent filter are stored uncompressed. Each section has a CRC32C of its stored bytes. A reader can fetch a section by byte range and check its checksum before it decodes the section.

The segment has no header or footer that describes it. Instead, its descriptor in the manifest contains the handles of the index and filter blocks, and of the extent filter in a `content_layouts` segment. Each handle records an offset, a stored length, a decoded length, and a checksum. The index entries then describe the locations and checksums of the data blocks.

```text
manifest descriptor
    |-- filter handle -> bloom-filter bytes
    `-- index handle  -> index entries -> data-block handles -> rows
```

The descriptor is where a read starts. A reader verifies the CRC of each section that it uses, so the section checksums detect corruption in the sections that a read uses. (A ranged GET can also fetch sections that the reader drops unchecked, such as the blocks between two blocks that a load of many keys fetches in one GET. The reader never decodes or uses those bytes, so they need no check.)

Why keep the handles in the manifest instead of in a footer? Keeping them in the manifest avoids a separate footer lookup, and a second copy of the segment's structural metadata. The cost is that a segment on its own isn't a complete description for recovery, because a reader needs the segment's manifest descriptor to interpret it.

## Reads

This section describes how a reader finds rows in a segment.

A point lookup first compares its key with the segment's minimum and maximum keys, which are in the manifest. If the segment's range doesn't overlap the lookup, no object read is needed. For a segment whose range overlaps the lookup, the reader:

1. Checks the Bloom filter.
2. Finds candidate blocks in the index.
3. Reads the data ranges it needs.

The Bloom filter is built from each row's lookup key, which depends on the family. The filter can show that no row with the requested lookup key exists in the segment, or that the reader has to inspect the data. A positive result from the filter doesn't mean that a row matches.

A small filter is also included in the manifest descriptor, as `filter_inline`, so a reader can rule out a small delta-run segment without another object read. This is especially useful for families keyed by parent, because several delta runs can have overlapping key ranges even when only one of them contains the requested name. The inline bytes are checked against the same length and CRC as the stored filter. They're a copy of the stored filter, not a separate filter with different contents.

The index contains the last row key and the block handle of each data block. A binary search over the index finds the blocks whose ranges might contain the requested rows. Adjacent blocks that are all needed can be fetched in one ranged GET.

For example, a directory lookup might overlap the descriptor ranges of several delta runs. The inline filters can rule out some of those segments without a fetch, and the indexes of the remaining segments identify the relevant blocks. So the read doesn't have to download every segment whose broad key range overlaps the directory.

A key can also have rows in several runs. For example, a file that's written once before each of seven folds has a revision in each of the seven runs that those folds write, and the filters of all seven runs admit the file's key (none of the filters can show that its run has no row for the key). A lookup for the newest fact about a key (a file's latest revision, the newest version of a name's [directory binding](../specs/glossary.md#directory-binding-direntry), or an inode's newest attributes or access row) needs only the newest of those runs. Each run covers its own range of commits, and a compaction puts its output run at the position of the runs that it rewrote, so a newer run's rows for a key are newer than every older run's rows for that key. ([Compaction windows](../specs/format.md#102-compaction-windows) in the storage format defines that order.)

So LoonFS checks the filters of every run, then reads the admitted runs one at a time, newest first, and stops at the first run that has a row for the key. A run whose filter admitted the key by a false positive has no rows for the key, and the lookup goes on to the next run. For a read that sees every row of the manifest, LoonFS then applies the visibility rules to the rows of that one run, as it would to the combined rows of every run. A read whose sequence is below some run's sequence still combines the rows of every admitted run for a binding, attribute, or access lookup, because the newest run's rows for the key could all be newer than the read. In the example, a lookup of the file's latest revision sends one GET instead of seven with a cold cache, and with a warm cache it reads the index and data blocks of one run from the cache instead of seven runs' blocks, and decodes nothing.

A lookup that needs every fact for a key, such as a file's revision listing or a tombstone check, still combines the rows of every run.

Why read one run at a time instead of several at once? The newest admitted run has a row for the key unless its filter admitted the key by a false positive, and a filter does that for about 1% of the keys that its run doesn't have. So reading more runs at once would mostly fetch blocks that the lookup then discards. A false positive costs the lookup one more round trip.

## Caching and combined reads

LoonFS caches decoded index, filter, and data blocks in memory, up to a byte budget. A server can also keep every block that the cache inserts on its local SSD, as a second tier of the same cache with a byte budget of its own. The SSD tier keeps each block in its stored form, which is the block's section exactly as the segment stores it. So LoonFS checks a block that it reads back from disk against the block's stored length and CRC32C, and decodes it, with the same code as a block read from the store. The cache affects how much a read costs, but not the metadata it returns.

The implementation also combines reads when transferring some extra bytes is cheaper than another object-store round trip:

- In one ranged GET, a scan fetches the next data blocks of its key range that no cache has, up to 1 MiB of stored bytes and the segment's share of the scan's 2 MiB decoded budget (always at least one block), and inserts each block into the block cache, as [What a read fetches](block-cache.md#what-a-read-fetches) describes. A scan of one directory's children reads ahead past the directory's rows, up to the same 1 MiB, because a recursive listing scans a tree's directories one after another, and the next directory's rows are often in the blocks that follow. A lookup of one key fetches one block. A lookup of an inode's rows for a diff page reads ahead instead, and a merge plan loads the blocks of many inodes' rows before it looks them up, in GETs that join blocks across gaps of up to 256 KiB, as [What a read fetches](block-cache.md#what-a-read-fetches) describes.
- On a cold read, the filter and the index after it can be fetched together. The extent filter of a `content_layouts` segment comes before the filter, so that fetch doesn’t include it.
- A segment of at most 256 KiB stored is read in one GET, and LoonFS checks and decodes every section in it. A lookup's read inserts the segment's filter and index blocks into the block cache, and it inserts the data blocks too when they decode to at most 4 MiB in all (half the default segment target). Otherwise the lookup drops the decoded data blocks, and a later read fetches the blocks that it needs by byte range, so a scan of the whole segment sends a ranged GET for each refill. A compaction reads such an input segment the same way, and it decodes each data block only when a refill asks for the block, so the decoded input limit still applies.

These optimizations change only how LoonFS reads a segment. They don't change block boundaries, checksum coverage, or the visibility rules applied to the rows.

## Folds and compaction

A fold and a compaction both publish manifests, but they do different work. A fold writes the visible WAL tail into a new run, which is a delta run, except for the first fold over an empty manifest. The number of rows a fold encodes is proportional to the changes since the previous fold, but the complete manifest still describes the whole retained metadata. A compaction rewrites complete runs of one family group, and the runs outside its window stay referenced without being rewritten.

Each published manifest replaces the previous one when the put-if-absent of the next numbered manifest succeeds, and readers keep using the earlier manifest until then. [Retention and compaction](../specs/format.md#10-retention-and-compaction) in the storage format defines where a compaction's output run is placed and which rows the compaction can remove. [Metadata streaming compaction](metadata-streaming-compaction.md) describes window selection, resource bounds, and restart behavior.

## Constants and tunables

The encoding and the writer's target sizes have different compatibility requirements.

Bloom hashing and the block grammar are rules of the durable format. The filter and the extent filter use two 64-bit hashes with constant seeds and seven probes. Any change to how stored filters are interpreted requires a new format version.

Block sizes, segment targets, the scan refill, and ordinary maintenance budgets are implementation settings:

| Setting | Default | Meaning |
| --- | --- | --- |
| Data-block target | 64 KiB decoded | A block is closed once it reaches its target. |
| Scan refill | 1 MiB stored | A scan fetches the next blocks of its key range (and, for a directory's scan, the blocks after them) up to this size in one GET, and always takes the first block. |
| Scan decoded budget | 2 MiB decoded | The segments that a scan has open share this budget equally, and each refill stops at its segment's share. Every block that a refill returns counts toward the share, whether the block cache had it or the refill fetched it, and a first block larger than the share is taken on its own. The scan keeps a refill's blocks until it has consumed them. |
| Joined read gap | 256 KiB stored | A load of the blocks of many keys fetches two blocks in one GET when the blocks between them take at most this many bytes, up to the scan refill's size for the GET. |
| Key load decoded limit | 32 MiB decoded, or an eighth of the block cache's memory if that's less | A load of the blocks of many inodes' rows in several views chooses blocks for 16 inodes at a time, and stops after the step that takes the blocks of all its views to this size. A segment small enough to be fetched whole is fetched whole when the load reads its filter or index, and the blocks that this caches don't count toward the limit. |
| Block memo | 2 MiB decoded | A read's memo of index, filter, and lookup blocks evicts its oldest blocks past this budget. |
| Segment byte target | 8 MiB decoded | A segment can exceed the target by its final row. |
| Segment row target | 65,536 rows | Segments are also split by row count. |
| Filter | 10 bits per key | A filter has at least 64 bits. |
| Extent filter | 20 bits per key | An extent filter has at least 4,096 bits. |
| Compaction input limit | 8 complete runs | A compaction reads at most eight complete runs. |
| Decoded input memory | 64 MiB decoded SST data | Every compaction keeps at most this much decoded data-block memory across its open inputs. This budget is separate from the size-tiering decisions, which use stored bytes. |

Changing a writer target is different from changing the stored encoding. Readers interpret the actual handles and lengths in each descriptor. The targets don't replace decoder validation or the resource limits that readers enforce.
