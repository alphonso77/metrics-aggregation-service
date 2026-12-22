# Metrics Aggregation Service: design

One server (TypeScript on Bun) with its own log-structured storage.

```
POST /samples -> hash (retry?) -> validate -> WAL -> in-memory tree, one per hour
                                               | checkpoint (worker thread)
GET /stats, /top <- memory + files       hour files -> day files -> month files
```

**Data model.** Samples are combined into `min, max, sum, count` and not kept individually. These merge in any order; average is `sum / count` on read. The hierarchy is a tree: each node has a parent and a kind (metric or folder, since `a/b` can be both). On disk, rows are sorted by `(parent, name, kind)`, so a folder's children are contiguous.

**Folder levels.** Every level is stored; none is derived at query time. Deriving `api` could mean scanning millions of metrics. Storing it means each batch updates each distinct metric plus its ancestors, once per batch rather than once per sample.

**How grouping shapes the design.** Statistics are kept as `min, max, sum, count` because a folder's average cannot be built from its children's averages; from sums and counts it is exact and weighted by samples. Write cost grows with depth: one row per path level.

**Windows.** UTC calendar hour, day and month. Hour files are kept forever, so all history is queryable. Closed hours roll up into a day file, and closed days into a month file. A query reads the window's own file, lower-level files not yet rolled up, and memory. Late samples are just another hour file not yet rolled up. Heavily queried open windows are compacted early.

**Top-N.** One operation serves both scopes: rank a folder's direct children by sum. These are its metrics and subfolders (a subfolder counts all beneath it). The namespace is the root folder, so its candidates are the top-level folders. Sum each child across sources, then keep the best N; ranking first would be wrong: the overall leader may lead in no single source.

| Complexity | Time | Memory |
|---|---|---|
| Ingest (S samples, M names, depth D) | O(S + M x D) | O(nodes since checkpoint) |
| Stats (F files read) | O(F x log blocks) | O(F) blocks |
| Top-N (C children) | O(F x C) + O(C) ranking | O(C + N) |

**At 100x.** One server is not enough: its single ingest thread tops out near 1M samples/s. Partition by full metric name and keep this design inside each partition. Stats queries merge the partitions' `min, max, sum, count` exactly. Top-N has each partition return every child's sum, not its own top N, and ranks after summing: O(partitions x C).

**Assumptions.** Names without a slash are rejected. Batches are all-or-nothing. Late data is accepted. A byte-identical batch resent within an hour is a retry and is not counted again. Unknown names and empty windows return `count: 0`. Timestamps are epoch milliseconds, or ISO 8601 with `Z` or an offset. A batch spans at most 10,000 hours; values are limited to ±1e280 so sums can't overflow.

Durability, retries, growth, limits and departures from the brief: [docs/clarifications.md](docs/clarifications.md).
