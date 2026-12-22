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

**Data directory.** `manifest.json` lists the live files, and replacing it atomically commits a checkpoint or merge. At startup, files with the service's own names that it doesn't list are crash leftovers and are deleted; other files are left alone. If the manifest is missing but segments exist, the server refuses to start.

| Complexity | Time | Memory |
|---|---|---|
| Ingest, S samples with M distinct names, depth D | O(S + M x D) | O(active nodes since last checkpoint) |
| Stats, F files | O(F x log blocks) | O(F) blocks |
| Top-N, C children | O(F x C), plus ranking (O(C) typical) | O(C + N) |

**Growth.** Depends on active metrics per hour, not on sample volume. At a measured 35 bytes/row, 1M metrics active every hour is about 310 GB/year; 10M is about 3.1 TB/year. That is the price of keeping hourly history forever.

**At 100x.** One server is not enough: partition by full metric name, which spreads load evenly, and have queries merge folder partials from all partitions before ranking.

**Assumptions.** Batches are all-or-nothing. Byte-identical batches within the retry window are the same batch; a retry that regroups samples is not recognized. Late data is accepted at any age. Unknown names and empty windows both return `count: 0`. Timestamps are epoch milliseconds, or ISO 8601 with `Z` or an offset. A batch may span at most 10,000 distinct hours, and values are limited to ±1e280 so sums can't overflow. Clients batch their samples: retry-check memory scales with batches/s, not samples, because about two hours of hashes are held at 16-32 bytes each (720k hashes, 11-23 MB, at 100 batches/s; 3.6B hashes, roughly 60-115 GB, with one-sample requests at 500k/s), and nothing caps it.

**Known limits.** Top-N on a folder with 1M direct children takes about 0.3 s, and pauses ingest that long if they are in memory. If checkpoints fall behind, ingest returns 503 instead of exhausting memory. Retries are recognized for at least 1 hour after the original arrives (server time); a later retry is counted again. With batched clients, throughput is limited by the single main thread, which decodes, logs and applies every batch, not by the retry check.

**Next step.** Cap retry-check memory with a `MAX_DEDUPE_HASHES` limit, like `MAX_NODES` (default 2^22, about 128 MB for both hash sets). Reaching it rotates the sets early, so under load the retry window shrinks instead of memory running out; each early rotation is counted and logged. Rejected: a minimum batch size (refuses small clients and doesn't bound memory), not deduplicating when full (silent double counts), and a Bloom filter (a false positive drops a new batch).

**Open question.** Must retries older than the retry window be recognized? Without changing the request contract, the only lever is keeping hashes longer. Each extra hour costs about 6-12 MB at 100 batches/s. Keeping them forever means about 3 billion hashes a year at 100 batches/s, on disk, and 128-bit hashes, since 64-bit ones would have about a 1 in 4 chance of a collision in the first year.

## Code map

| File | Owns |
|---|---|
| `server.ts`, `http.ts`, `lock.ts` | Settings and background timers; routes and request parsing; one server per directory |
| `store.ts` | Coordinates ingest, queries, checkpoints and merges |
| `batch.ts`, `names.ts` | Request formats and validation |
| `memtable.ts`, `segment.ts`, `wal.ts`, `dedupe.ts` | In-memory tree, sorted files, log, retry check. Tuned for speed, so benchmark any change |
| `catalog.ts`, `manifest.ts`, `layout.ts` | Which files are live and which a query needs; the manifest; file names |
| `compaction.ts`, `hot-windows.ts` | Which files to merge next (no I/O); which windows to compact early |
| `top.ts`, `window.ts`, `aggregate.ts` | Ranking; window levels; the stored aggregate |
| `jobs.ts`, `worker.ts`, `worker-pool.ts` | Checkpoint and merge jobs, run in worker threads |

**To extend it.** A coarser window level, such as a year, is an entry in `LEVELS` and `BOUNDS` in `window.ts`; queries, rollups, the API and `/status` follow, and existing data rolls up into it. Raise `VERSION` in `manifest.ts` with it, so an older server refuses the directory. A route is an entry in `ROUTES` in `http.ts`. A new stored statistic touches `aggregate.ts`, `memtable.ts` and the row format in `segment.ts`; these are deliberately not generic, because they are the hot path.
