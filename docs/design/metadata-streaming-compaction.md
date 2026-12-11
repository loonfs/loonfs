# Metadata streaming compaction

LoonFS stores metadata in immutable runs. WAL folds add delta runs, and compaction rewrites selected runs into a more efficient layout. Every compaction runs as one "unit": it plans a window from the current manifest, rewrites the window incrementally, writes each segment as it fills, and publishes the completed output in one numbered manifest. Readers keep using the earlier manifest's runs until that publication succeeds.

[Retention and compaction](../specs/format.md#10-retention-and-compaction) in the storage format defines window placement, row retention, and the publication checks. This note explains planning, resource use, and the tradeoffs in how a unit runs.

## Selecting a window

This section describes how the planner chooses which runs to compact.

Compaction works on family groups, which [Metadata rows and row keys](../specs/format.md#a6-metadata-rows-and-row-keys) lists. The planner ranks the groups that have delta rows by their delta row count, and it picks the first group that has a window due. A group whose only run is a base isn't selected.

Within a group, the automatic size-tiered policy looks for a size tier, as [Compaction windows](../specs/format.md#102-compaction-windows) describes. A tier starts at a run and grows toward older runs while each older run is at most four times the size of the smallest run already in it. The newest tier of at least four runs (`MetadataRunPolicy::min_compaction_runs`) is due, and the unit compacts the whole tier, up to eight runs. A tier reaches the base when the base is at most four times the tier's smallest run, so the base is rewritten after newer runs of at least a quarter of its size build up. A group with seven delta runs (`MetadataRunPolicy::max_delta_runs`) and no tier compacts a window of its newest runs. The window starts with the two newest runs and grows toward older runs while each older run is at most four times the total size of the runs already in it. The limit is one below the eight runs a unit compacts, so the window can take every delta run and the base, and a group whose delta runs have grown to about a quarter of its base compacts the base. Stored bytes and row counts come from the manifest's descriptors, so planning reads no segment.

The unit compacts the whole window it selects, whatever its size.

| Rule or bound | Behavior |
| --- | --- |
| Size tiering | Compacts a tier of at least four runs of similar size, or a window of a group's newest runs once the group has seven delta runs. |
| Eight-run limit | Applies to every unit. |
| Compaction input | At most 64 MiB of input in memory at once (decoded data blocks, plus the stored bytes of the inline extent blocks that the compaction fetched). |

A large backlog needs several units. Each unit rewrites one window, and a `metadata` job runs units while one is due. Size tiering reduces repeated rewrites of the base, but obsolete metadata can stay until enough newer data builds up.

A compaction that starts at the group's oldest run produces a base run, and it can remove rows under the format's retention rules. A compaction that starts above the oldest run produces a delta run.

Why can't a compaction above the oldest run remove rows? An excluded older run might contain rows that a row in the window supersedes, such as an older binding version below an unbound one, or a listed deletion whose removal row is in the window.

Why does a new run wait instead of being compacted into the base? When a fold publishes while a unit runs, the unit publishes its output over the fold's manifest (see [Publication and restart](#publication-and-restart)), and the unit's group is left with its new base and the fold's run. Compacting those two would rewrite the whole base for one fold's rows, so the fold's run waits until later folds make a tier with it. The other groups compact the fold's run into their own tiers as usual.

## Reading and writing incrementally

This section describes how a compaction reads its input and writes its output incrementally.

The compaction reads the selected runs through sorted iterators, and it produces rows in family key order. Each iterator reads one run's segments in order. The input fan-in is limited to eight runs, so it doesn't grow with the total history.

The output writer closes a data block at about 64 KiB decoded, and a segment at about 8 MiB decoded or 65,536 rows, where the 8 MiB counts the decoded bytes of the segment's rows and of its [inline extent blocks](../specs/format.md#inline-extent-blocks). A final row can exceed a byte target, and an oversized row is never split. Filters and indexes also use memory, so these targets don't guarantee a memory limit that's independent of row size.

A compaction of the layouts group also copies the inline extent block of each layout row that it keeps. It checks the block with the three checks of every section ([Block-segment encoding](../specs/format.md#a7-block-segment-encoding)) and copies the block's stored bytes to its output unchanged. Each iterator keeps a range of adjacent inline extent blocks of its input that it fetched in one ranged GET, starting at the first kept row's block, and the compaction fetches a new range only when a row that it keeps has a block outside the current range. A dropped row never starts a fetch, so a long sequence of dropped blocks (the older rows of an appended chain, for example) is skipped. A range can still include the blocks of dropped rows between kept rows, and the compaction fetches those blocks but neither checks nor copies them. In the layouts group, each iterator's share of the decoded input bound is split in two halves. One half bounds the iterator's data blocks, and the other bounds its range, which takes at most 2 MiB of stored bytes and at most that half, but always includes the block that started the fetch. A range ends at the block of the last row that the iterator has decoded, and it's dropped when the iterator opens the next segment of its run. An input segment of at most 256 KiB stored is fetched whole, and its ranges are slices of that object.

A compaction limits decoded input buffering, concurrent fetches, cached blocks, and output buffers, whatever the size of its window. Each family's retention operator keeps a constant number of fields and decides each row as it arrives, without keeping a row back. As a result, one inode's long attribute history, or one name's many binding versions, doesn't have to be kept in memory as a complete group.

```text
selected immutable runs
          |
          v
sorted iterators -> family retention -> completed segment objects
                                                |
                                                v
                        HEAD each output, then validate inputs
                                                |
                                                v
                     check the outputs' age, publish next numbered manifest
```

Output segments are written with new IDs under `namespaces/{namespace_id}/segments/`, and the published descriptors reference those objects where they are. Nothing is copied from a staging prefix.

## Binding retention

This section describes which binding rows a compaction keeps.

The slot index and the child index contain the same binding events (both bound and unbound) in two different orders, and the slot index also contains a summary row for each revision of a bound file. An edge is a parent, a name, and a child. A compaction that includes the oldest run groups the rows of both indexes by edge. For each edge and each kind of row, it keeps every version above the floor and the newest version at or below the floor, unless the edge's newest binding event at or below the floor is unbound, and then it keeps no row of the edge at or below the floor.

An unbound version is a tombstone. A compaction that includes the oldest run is the only kind that can remove it, and it removes the older versions that the tombstone hides at the same time. A compaction above the oldest run keeps every row.

Within an edge, binding keys sort by position, newest first, so the first row of each kind at or below the floor is that kind's floor version, and the operator decides it when it arrives. It also tracks the last edge it kept bound at the floor. In the slot index, it refuses a second child bound in one slot at the floor, and in the child index, it refuses a second parent bound for one child at the floor. A compaction reads each index as a separate sorted stream, and it applies the same rule to each one.

## Validating a compaction

This section describes the checks a compaction runs before it publishes.

Every metadata row key identifies one logical row. Input keys must be strictly increasing within the combined stream of each family. A compaction rejects a duplicate even if retention would otherwise remove it, and even if the duplicate is split across segments or runs.

The binding output keyed by parent and name, and the binding output keyed by child, must contain the same binding events. The digest of the slot index leaves out its summary rows. Before publication, the compaction compares order-independent digests of the two outputs. This check is separate from duplicate detection, because the same duplicate in both families could leave their digests equal.

The published manifest must also pass the manifest validation in [Manifests, runs, and segments](../specs/format.md#71-manifests-runs-and-segments).

## Publication and restart

This section describes how a compaction publishes its output, and what happens when a unit's install is refused or a unit is stopped.

A unit has two steps. Its build plans from the writer session's position, writes its output segments and publishes nothing, and its install publishes the result, as [Streaming compaction](../specs/format.md#104-streaming-compaction) describes. Before the unit takes its turn in the session's [publication lane](../specs/glossary.md#publication-lane), the install sends one HEAD for each output segment, which shows that the output exists with the stored checksum that its descriptor records and returns the segment's provider timestamp. In its turn, the install checks the unit's selected inputs against the session's newest published manifest, which the session has in memory, and publishes the replacement over that manifest with one put. A fold, a retention window change, or another group's compaction that published before the unit's turn keeps the unit's inputs, so the replacement keeps the runs that the earlier publication added. If a compaction of the same group already replaced the unit's inputs, the install is refused without a put. A put that loses returns `writer_fenced`, because only another writer's claim can win it. Two bounds limit the publication:

- **Output age.** Immediately before the put, the publication refuses the install when the oldest output's provider timestamp is more than `MAX_BUILD_OUTPUT_AGE_MS` (11 hours and 55 minutes) before the writer's clock. When the provider applies the put, a collector finds the output at most 12 hours and 5 minutes old, below the 24-hour grace window, so no collection deletes an output that the manifest lists, even one that runs between the HEADs and the put.
- **Publication deadline.** The publication runs under one 15-minute metadata publication budget, which starts at the unit's turn. A publication past that budget fails with the publication budget error.

After a refused unit, the same call plans its next unit from the newest manifest, and the call stops after three refused units in a row.

Unreferenced output follows the same collection age rule whether the unit failed, was cancelled, or was refused.

Every unit uses one of the compaction permits in the runtime's execution budget (two by default) while it runs. An embedding application sets the limit with `ExecutionBudgetBuilder::max_concurrent_compactions`, and it can share one budget across runtimes.

Shutdown cancels a unit's build between blocks, so a fetch or write that's in progress finishes first. It cancels the unit's install at once while the install sends its HEADs or waits for its turn in the publication lane, so a slow store doesn't delay the shutdown, and it lets an install that has started its publication run to its end. A replacement process plans again from the current manifest, instead of resuming the partial output.

Why doesn't a replacement process resume the partial output? Resuming would need a record of compaction progress in the durable format. Planning again keeps that progress out of the format, and the cost is the repeated I/O.
