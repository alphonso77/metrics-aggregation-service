# Clarifications

What [DESIGN.md](../DESIGN.md) leaves out to stay on one page: durability, the retry check and its cost, storage growth, known limits, and where the build departs from the brief.

## Durability and retries

Each batch reaches the OS via the WAL before it is acknowledged, so a process crash loses nothing. Fsync runs every second, so power loss costs about a second.

A 64-bit hash of the raw payload is remembered across restarts for a retry window, and a repeat within it is not counted. The window is timed by the server's clock from when the batch arrived, not by the samples' timestamps. It lasts at least 1 hour, usually 1-2 hours, and up to about 3 when traffic is sparse, because the hourly rotation waits for the next request.

## Retry-check memory

Memory for the retry check scales with batches per second, not samples, so the design assumes clients batch. About two hours of hashes are held, at 16-32 bytes each.

| Load | Hashes held | Memory |
|---|---|---|
| 100 batches/s | 720k | 11-23 MB |
| 55k one-sample requests/s (the most one server accepted in testing) | about 400M | about 8 GB |

No setting caps this. The only ceiling is the runtime's: a hash set cannot grow past 2^28 (268M) hashes, because Bun limits a typed array to 4 GiB. That takes more than about 74,500 batches/s sustained for an hour, which is above what the test machine could accept but not far above it. See the first known limit for what happens there.

## Growth

Storage depends on active metrics per hour, not on sample volume. At a measured 35 bytes/row, 1M metrics active every hour is about 310 GB/year; 10M is about 3.1 TB/year. That is the price of keeping hourly history forever.

## Known limits

- **A full hash set miscounts.** Once a set reaches 2^28 hashes, every new batch until the next hourly rotation is written to the WAL, then fails with a 500 before its hash is remembered ([src/store.ts:120-121](../src/store.ts#L120-L121)). The next checkpoint rebuilds from the WAL, so the failed batch is counted anyway, and once more for each retry. Not fixed; the next step below removes it.
- **Late retries are counted again.** A retry that arrives after the retry window is a new batch.
- **False duplicates are possible.** Two different batches can share a 64-bit hash, and the second is dropped silently. At 100 batches/s the chance is about 1 in 10,000 per year.
- **Top-N on a very wide folder is slow.** A folder with 1M direct children takes about 0.3 s, and pauses ingest that long if they are in memory.
- **Overload returns 503.** If checkpoints fall behind, ingest refuses batches instead of exhausting memory.
- **One main thread limits throughput.** With batched clients, the thread that decodes, logs and applies every batch is the limit, not the retry check.
- **Sustained load is untested beyond 30 seconds.** Benchmark runs are short, and the sender shares the machine with the server.

## Next step

Cap retry-check memory with a `MAX_DEDUPE_HASHES` limit, like `MAX_NODES` (default 2^22 per set, about 128 MB for both sets). Reaching it rotates the sets early, so under load the retry window shrinks instead of memory running out; each early rotation is counted and logged. The check must run before the WAL append, and the limit must stay below 2^28.

Rejected: a minimum batch size (refuses small clients and doesn't bound memory), not deduplicating when full (silent double counts), and a Bloom filter (a false positive drops a new batch).

## Open questions

- **Must retries older than the retry window be recognized?** Without changing the request contract, the only lever is keeping hashes longer. Each extra hour costs about 6-12 MB at 100 batches/s. Keeping them forever means about 3 billion hashes a year at 100 batches/s, on disk, and 128-bit hashes, since 64-bit ones would have about a 1 in 4 chance of a collision in the first year. Any answer has to keep time and space close to today's.
- **Are windows UTC?** The build assumes so. The brief doesn't say, and the design session confirmed only that windows are calendar-aligned.

## Where the build departs from the brief

The brief was refined in a live design session on 2026-12-21 and in follow-up sessions the next day. Where the two disagree, the session's decision was built.

| Brief | Session decision | Result |
|---|---|---|
| An AI usage log is a required deliverable. | Ignore that requirement. | No AI usage log. |
| "Retained data must grow slowly." | Hour windows must stay queryable across the entire history; linear growth is acceptable. | Hourly data is kept forever (see Growth). |
| "Storage, memory, and compute should be minimized." | Detect retries with no client ID and no change to the request contract. | Retry-check memory grows with batches per second (see Retry-check memory). |
| Built in a 60-minute session. | Performance comes before build speed and ease of inspection. | Own storage format instead of SQLite; the first session ran past 80 minutes, and work continued the next day. |
| The design document is one page maximum. | DESIGN.md was made the record of the retry check's limits, and grew past one page. | The brief wins: DESIGN.md is back to one page, and the rest is here. |

One decision reversed during the session: retries were first to be accepted and counted, then detected and not counted. The later decision was built.

## What the design session added

The brief is silent on these:

- Samples arrive in batches, with a binary format alongside JSON.
- Late samples are accepted.
- A byte-identical batch resent within the retry window is not counted again.
- Windows are calendar-aligned, not rolling, and every window size is queryable across all history.
- A path can be both a metric and a folder. The two are kept apart: the folder's statistics exclude the same-named metric's samples.
- The cost of merging files at query time is tracked, and heavily queried windows are compacted in the background.
- A write-ahead log, with the loss of the last moments before a power failure accepted.
- A stress and performance test.
- One server for the build; partitioning by full metric name at 100x.
- Bun with TypeScript, and a storage format the project owns.

The assumptions listed in DESIGN.md that are not in this list (all-or-nothing batches, `count: 0` for unknown names, timestamp formats, the input limits) were made during the build and come from neither the brief nor the session. The input limits narrow the brief's "numeric value (float)" and "a timestamp".
