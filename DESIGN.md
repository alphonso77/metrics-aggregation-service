# Metrics Aggregation Service: design

```
POST /samples -> hash (retry?) -> validate -> WAL -> in-memory tree, one per hour
                                                          | checkpoint (worker thread)
GET /stats, /top <- memory + files       hour files -> day files -> month files
```

**Data model.** Samples are combined into `min, max, sum, count` and not kept individually. These merge in any order; average is `sum / count` on read. The hierarchy is a tree: each node has a parent and a kind (metric or folder, since `a/b` can be both). On disk, rows are sorted by `(parent, name, kind)`, so a folder's children are contiguous.

**Folder levels.** Every level is stored; none is derived at query time. Deriving `api` could mean scanning millions of metrics. Storing it means each batch updates each distinct metric plus its ancestors, once per batch rather than once per sample.

**Windows.** UTC calendar hour, day and month. Hour files are kept forever, so all history is queryable. Closed hours roll up into a day file, and closed days into a month file. A query reads the window's own file, lower-level files not yet rolled up, and memory. Late samples are just another hour file not yet rolled up. If a window gets too many queries that each read many files, it is logged and compacted early in the background.

**Top-N.** The same exact operation at both scopes; the namespace is the root folder. Sum each child across sources, then keep the best N. Ranking before summing would be wrong: a child can lead overall without leading in any one source.

**Durability and retries.** Each batch reaches the OS via the WAL before it is acknowledged, so a process crash loses nothing. Fsync runs every second, so power loss costs about a second. A 64-bit hash of the raw payload is remembered across restarts for a retry window, and a repeat within it is not counted. The window is timed by the server's clock from when the batch arrived, not by the samples' timestamps. It lasts at least 1 hour, usually 1-2 hours, and up to about 3 when traffic is sparse, because the hourly rotation waits for the next request.

| Complexity | Time | Memory |
|---|---|---|
| Ingest, S samples with M distinct names, depth D | O(S + M x D) | O(active nodes since last checkpoint) |
| Stats, F files | O(F x log blocks) | O(F) blocks |
| Top-N, C children | O(F x C), plus ranking (O(C) typical) | O(C + N) |

**Growth.** Depends on active metrics per hour, not on sample volume. At a measured 35 bytes/row, 1M metrics active every hour is about 310 GB/year; 10M is about 3.1 TB/year. That is the price of keeping hourly history forever.

**At 100x.** One server is not enough: partition by full metric name, which spreads load evenly, and have queries merge folder partials from all partitions before ranking.

**Assumptions.** Batches are all-or-nothing. Byte-identical batches within the retry window are the same batch; a retry that regroups samples is not recognized. Late data is accepted at any age. Unknown names and empty windows both return `count: 0`. Timestamps are epoch milliseconds, or ISO 8601 with `Z` or an offset. A batch may span at most 10,000 distinct hours, and values are limited to ±1e280 so sums can't overflow. Clients batch their samples: retry-check memory scales with batches/s, not samples (about 23 MB at 100 batches/s; roughly 60-115 GB with one-sample requests at 500k/s), and nothing caps it.

**Known limits.** Top-N on a folder with 1M direct children takes about 0.3 s, and pauses ingest that long if they are in memory. If checkpoints fall behind, ingest returns 503 instead of exhausting memory. Retries are recognized for at least 1 hour after the original arrives (server time); a later retry is counted again.
