# Clarifications

What the brief left open, how each point was settled, and where the build departs from the brief. The design itself is in [DESIGN.md](../DESIGN.md).

## Decided in the design session

The brief was discussed in a live design session on 2026-12-21, with follow-up sessions the next day. These answers came from those sessions; the brief leaves each of them open.

- **Batches.** A request can carry many samples. A binary format is offered alongside JSON to cut parsing cost.
- **Late samples** are accepted.
- **Retries.** A batch resent byte for byte within the retry window is not counted again. Retries are detected with no client ID and no change to the request contract.
- **Windows** are calendar-aligned, not rolling, and every window size is queryable across all history.
- **A path can be both a metric and a folder,** for example `api/checkout` and `api/checkout/latency-ms`. This came from the live discussion and is not in the session transcripts.
- **Slow queries.** The cost of merging files at query time is tracked, and windows that are queried heavily are compacted in the background.
- **Durability.** A write-ahead log, with the loss of the last moments before a power failure accepted.
- **Scale.** One server for the build, checked with a stress test; partition by full metric name at 100x.
- **Stack.** Bun with TypeScript, and a storage format the project owns.

## Assumed during the build

Each is a choice the build had to make. The retry-window and batching points were reviewed in the follow-up session; the rest were never discussed.

- **Windows are in UTC.** The session confirmed only that they are calendar-aligned.
- **Batches are all-or-nothing:** one invalid sample rejects the whole batch.
- **Unknown names and empty windows** return `count: 0`, not an error.
- **A retry that regroups samples is not recognized,** because the check compares a 64-bit hash of the whole payload. Two different batches can share a hash, and the second is then dropped: about a 1 in 10,000 chance per year at 100 batches/s.
- **The retry window is timed by the server's clock** from when the batch arrived, not by the samples' timestamps. It lasts at least 1 hour and less than 3, unless a hash set fills first (see "Retry-check memory is capped" below).
- **Clients batch their samples.** Retry-check memory grows with batches per second, not samples: about 720k hashes and 11-23 MB at 100 batches/s, up to the cap.
- **Timestamps** are epoch milliseconds, or ISO 8601: a date, or a time with `Z` or an offset. Anything before 3 March 1973 is rejected as probable epoch seconds; in a query, this applies only to a numeric `at`. Future timestamps are accepted, up to the year 9999.
- **Names.** Beyond the brief's one-slash rule, empty path segments are rejected, so a name cannot start or end with a slash or contain two in a row.
- **A path that is both a metric and a folder** is kept as two entries. The folder's statistics exclude the same-named metric's samples, and top-N lists the path twice.
- **Top-N** breaks ties by name. N defaults to 10, and the window defaults to the current one.
- **Input limits:** a batch spans at most 10,000 distinct hours; values are limited to ±1e280 so sums can't overflow; names are at most 1,024 characters with no control characters, and a new name has at most 32 path segments (folders plus the metric), because every level is a node per hour and a row per file; a request body is at most 16 MB; N is at most 1,000. These narrow the brief's "numeric value (float)" and "a timestamp".

## Where the build departs from the brief

Where the brief and the design session disagree, the session's decision was built.

| Brief | Session decision | Result |
|---|---|---|
| An AI usage log is a required deliverable. | Ignore that requirement. | No AI usage log. |
| "Retained data must grow slowly." | Hour windows must stay queryable across the entire history; linear growth is acceptable. | Hourly data is kept forever. Storage depends on metrics active per hour, not on sample volume: at a measured 35 bytes/row, 1M metrics active every hour is about 310 GB/year, and 10M about 3.1 TB/year. |
| "Storage, memory, and compute should be minimized." | Detect retries with no client ID and no change to the request contract. | The retry check holds a hash per batch for the retry window, so its memory grows with batches per second. |
| Built in a 60-minute session. | Performance comes before build speed and ease of inspection. | A storage engine built for throughput, not the quickest one to build. The first session ran past 80 minutes, and work continued the next day. |

One decision reversed during the session: retries were first to be accepted and counted, then detected and not counted. The later decision was built.

## Retry-check memory is capped

- **The cap.** `MAX_DEDUPE_HASHES` limits each of the two hash sets (default 2^22, about 128 MB for both; at most 2^27, because the runtime limits one array to 4 GiB). A set that fills rotates early, so the retry window shrinks instead of memory growing. A set fills within the hour above about 1,165 new batches/s; at 55k one-sample requests/s, the most one server accepted in testing, the window is about 76 to 152 seconds.
- **What an early rotation costs.** A retry of a batch older than the last one to two sets is counted again. Each early rotation is logged and counted as `earlyRotations` in `/status`.
- **Why it can't miscount.** Room for a batch's hash is made before the batch is logged, and remembering it afterward allocates nothing. Before this, a set that reached the runtime's ceiling failed new batches after logging them, so batches answered with an error were counted, once per retry.
- **Rejected:** a minimum batch size (refuses small clients and doesn't bound memory), not deduplicating when full (silent double counts), and a Bloom filter (a false positive drops a new batch).

## Known limits

- **The directory lock** covers servers on one host, including containers sharing a volume or a host folder with each other. It does not cover network file systems, a directory shared between hosts, or someone deleting `directory.lock` while a server runs. It also does not cover a server run on the host beside one in a Docker Desktop container on the same folder (measured on macOS): each side's kernel holds its own locks, both servers start, and neither can detect the other. At startup the server tries the lock from a second process; if the file system grants it twice, or the try gives no answer, the server warns and still starts. On Linux the data directory's path, with symbolic links followed, can be at most 489 bytes, and the path up to each symbolic link must stay under 512 bytes. That is a limit of the SQLite build that holds the lock; a path past either stops startup, with a message that says so except when a link's own target runs through a directory that long.
- **A damaged log file.** If a log file is damaged while the server is running, the next checkpoint notices, logs the file and is written from memory, so nothing is lost. After a restart, a damaged file is replayed only up to the damage, with a warning. Damage to a record's 24-byte header, which the checksum doesn't cover, can instead stop the server from starting.
- **Deep names.** One 32-level name across 10,000 hours still creates about 320,000 nodes from a 200 KB batch.

## Open question

**Must retries older than the retry window be recognized?** Without changing the request contract, the only lever is keeping hashes longer. Each extra hour costs about 6-12 MB at 100 batches/s. Keeping them forever means about 3 billion hashes a year at 100 batches/s, on disk, and 128-bit hashes, since 64-bit ones would have about a 1 in 4 chance of a collision in the first year. Any answer has to keep time and space close to today's.
