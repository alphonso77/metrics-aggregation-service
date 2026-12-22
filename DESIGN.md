# Metrics Aggregation Service: design

```
POST /samples -> hash (retry?) -> validate -> WAL -> in-memory tree, one per hour
                                               | checkpoint (worker thread)
GET /stats, /top <- memory + files       hour files -> day files -> month files
```

**Data model.** Samples are combined into `min, max, sum, count` and not kept individually. These merge in any order; average is `sum / count` on read. The hierarchy is a tree: each node has a parent and a kind (metric or folder, since `a/b` can be both). On disk, rows are sorted by `(parent, name, kind)`, so a folder's children are contiguous.

**Folder levels.** Every folder level is stored; none is derived at query time. Deriving `api` could mean scanning millions of metrics. Storing it means each batch updates each distinct metric plus its ancestors, once per batch and hour rather than once per sample.

**Grouping.** A folder's average cannot be built from its children's averages; from sums and counts it is exact. So every row stores those four statistics, and write cost grows with depth: one row per path level.

**Windows.** UTC calendar hour, day and month. Hour files are kept forever, so all history is queryable. A closed day's hours roll up into a day file, and a closed month's days into a month file. A query reads the window's own file, lower-level files not yet rolled up, and memory. Late samples are just another hour file not yet rolled up. A window whose queries keep reading many files is logged and compacted early.

**Top-N.** The same exact operation at both scopes: rank a folder's direct children by sum. A subfolder counts everything beneath it. The namespace is the root folder, so its candidates are the top-level folders. Sum each child across sources, then keep the best N. Ranking before summing would be wrong: a child can lead overall without leading in any one source. With 1M direct children it takes about 0.3 s, and pauses ingest that long if they are in memory.

**Durability and retries.** Each batch reaches the OS via the WAL before it is acknowledged, so a process crash loses nothing. Fsync runs every second, so power loss costs about a second. A 64-bit hash of the raw payload is remembered across restarts for at least an hour, and a repeat in that time is not counted. If checkpoints fall behind, ingest returns 503.

| Complexity | Time | Memory |
|---|---|---|
| Ingest, S samples with M distinct names, depth D | O(S + M x D) | O(active nodes since last checkpoint) |
| Stats, F files | O(F x log blocks) | One block at a time |
| Top-N, C children | O(F x C), plus ranking (O(C) typical) | O(C + N) |

**At 100x.** One server is not enough: its single ingest thread is the limit. Partition by full metric name and keep this design inside each partition. Stats queries merge the partitions' rows. Top-N has each partition return every child's sum, not its own top N, and ranks after summing.

Assumptions and departures from the brief: [docs/clarifications.md](docs/clarifications.md).
