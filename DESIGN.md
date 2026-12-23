# Metrics Aggregation Service: design

```
POST /samples -> hash (retry?) -> validate -> WAL -> in-memory tree, one per hour
                                               | checkpoint (worker thread)
GET /stats, /top <- memory + files       hour files -> day files -> month files
```

**Data model.** Samples are combined into `min, max, sum, count` and not kept individually. These merge in any order; average is `sum / count` on read. The hierarchy is a tree: each node has a parent and a kind (metric or folder, since `a/b` can be both). On disk, rows are sorted by `(parent, name, kind)`, so a folder's children are contiguous.

**Folder levels.** Every folder level is stored; none is derived at query time. Deriving `api` could mean scanning millions of metrics. Storing it means each batch updates each distinct metric plus its ancestors, once per batch and hour rather than once per sample. Limitation: because every level costs a node per hour and a row per file, a new metric name may have at most 32 path segments (folders plus the metric).

**Grouping.** A folder's average cannot be built from its children's averages; from sums and counts it is exact. So every row stores all four, and write cost grows with depth.

**Windows.** UTC calendar hour, day and month. Hour files are kept forever, so all history is queryable. A closed day's hours roll up into a day file, and a closed month's days into a month file. A query reads the window's own file, lower-level files not yet rolled up, and memory. Late samples are just another hour file not yet rolled up. A window whose queries keep reading many files is logged and compacted early.

**Top-N.** The same exact operation at both scopes: rank a folder's direct children by sum. A subfolder counts everything beneath it. The namespace is the root folder, so its candidates are the top-level folders. Sum each child across sources, then keep the best N. Ranking before summing would be wrong: a child can lead overall without leading in any one source.

**Durability and retries.** Each batch reaches the OS via the WAL before it is acknowledged, so a process crash loses nothing. Fsync runs every second, so power loss costs about a second. A 64-bit hash of the raw payload is remembered across restarts for at least an hour, and a repeat in that time is not counted. The hour holds up to about 1,165 new batches/s: above that, a hash set reaches `MAX_DEDUPE_HASHES` within the hour and rotates early, so the retry window shrinks to the last 4 to 8 million batches instead of memory growing. Room for the hash is made before the batch is logged, so a batch answered with an error is never counted. If checkpoints fall behind or keep failing, ingest returns 503.

**Data directory.** `manifest.json` lists the live files, and replacing it atomically commits a checkpoint or merge. At startup, files with the service's own names that it doesn't list are crash leftovers and are deleted; other files are left alone. The server refuses to start if the manifest is missing but segments exist, or if a file it lists is missing or not the size it records. One server per directory is enforced by a file lock that the operating system drops when the process ends.

| Complexity | Time | Memory |
|---|---|---|
| Ingest, S samples with M distinct names per hour, depth D | O(S + M x D) | O(active nodes since last checkpoint) |
| Stats, F files | O(F x log blocks) | One block at a time |
| Top-N, C children | O(F x C), plus ranking (O(C) typical) | O(C + N) |

**At 100x.** The single ingest thread is the limit (about 1M samples/s at 1M names). Partition by hash of the full metric name, with this design inside each partition; queries merge the partitions' rows, and top-N sums each child across them before ranking. On one large server (untested), partitions are threads fed from a shared WAL. The tradeoff: in bursts, trees fill seconds behind the log, so queries lag.

Assumptions and departures from the brief: [docs/clarifications.md](docs/clarifications.md).

Diagrams, what each file does and how to extend it: [docs/code-map.md](docs/code-map.md).
