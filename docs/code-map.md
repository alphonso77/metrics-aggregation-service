# Code map

How the code is laid out and how to extend it. The design itself is in [DESIGN.md](../DESIGN.md).

In both diagrams, orange is the write path, blue is queries, and dashed grey is background work.

## Architecture

Yellow boxes are the modules split out of `store.ts` and `server.ts`.

![Architecture: writes pass the retry check, decoder and log before reaching memory; queries read memory plus the files the catalog selects; worker threads write new files that the catalog makes live](architecture.svg)

## Process flow

![Process flow: the steps of a write with its possible replies, checkpoints and merges running alongside, and queries reading from memory and disk](process-flow.svg)

## Files

All under `src/`.

| File | Owns |
|---|---|
| `server.ts`, `settings.ts`, `http.ts`, `lock.ts` | Startup and background timers; settings and their validation; routes and request parsing; one server per directory |
| `store.ts` | Coordinates ingest, queries, checkpoints and merges |
| `batch.ts`, `names.ts` | Request formats and validation |
| `memtable.ts`, `segment.ts`, `wal.ts`, `dedupe.ts` | In-memory tree, sorted files, log, retry check. Tuned for speed, so benchmark any change |
| `catalog.ts`, `manifest.ts`, `layout.ts`, `files.ts` | Which files are live and which a query needs; the manifest; file names; full reads and atomic writes |
| `compaction.ts`, `hot-windows.ts` | Which files to merge next (no I/O); which windows to compact early |
| `top.ts`, `window.ts`, `aggregate.ts` | Ranking; window levels; the stored aggregate |
| `jobs.ts`, `worker.ts`, `worker-pool.ts` | Checkpoint and merge jobs, run in worker threads |

## Extending it

- **A coarser window level, such as a year,** is an entry in `LEVELS` and `BOUNDS` in `window.ts`. Queries, rollups, the API and `/status` follow, and existing data rolls up into it. Raise `VERSION` in `manifest.ts` with it, so an older server refuses the directory from the new server's first checkpoint or merge on.
- **A route** is an entry in `ROUTES` in `http.ts`.
- **A new stored statistic** touches `aggregate.ts`, `memtable.ts` and the row format in `segment.ts`. These are deliberately not generic, because they are the hot path.
