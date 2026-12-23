# Metrics Aggregation Service

Accepts metric samples and reports min, max, sum, average and top-N by hour, day or month, for metrics and folders. See [DESIGN.md](DESIGN.md) for how it works.

## Run

Needs [Bun](https://bun.sh) 1.5 or later (`npm i -g bun`). The service has no runtime dependencies.

```sh
bun run start     # http://127.0.0.1:3000, data in ./data
bun run sample    # in another terminal: sends demo data and prints some queries
```

## API

**`POST /samples`** takes one sample or an array. The whole batch is accepted or rejected. A name may have at most 32 path segments.

```sh
curl localhost:3000/samples -d '[{"name":"api/checkout/latency-ms","value":12.5,"timestamp":"2026-12-21T10:00:00Z"}]'
# {"accepted":1,"duplicate":false}
```

For less parsing work, send `Content-Type: application/x-metrics-batch`; the layout is documented in `src/batch.ts`, and `encodeBinary` there produces it. Any other content type is read as JSON.

**`GET /stats`** needs `window=hour|day|month` and either `metric=` or `folder=`.
**`GET /top`** needs `window`; `folder` (default: whole namespace) and `n` (default 10, max 1000) are optional.
Both accept `at`, any moment inside the window (default: now). A parameter given more than once is rejected.

```sh
curl 'localhost:3000/stats?folder=api&window=day&at=2026-12-21'
curl 'localhost:3000/top?folder=api&window=month&n=5'
```

**`GET /status`** returns counters, file totals and memory use.

## Test

```sh
bun install       # dev-only: types for the type checker
bun run test
bun run typecheck
bun run bench                                  # 100k/s, then a 500k/s burst, over 1M names
bun run bench -- --names 10000000 --wal off    # other options are listed in scripts/bench.ts
```

The benchmark starts its own server on a temporary directory and checks the final totals.

Two of the tests guard the others:

- `tests/invariant.test.ts` injects failures into ingest, checkpoints and merges, with fixed seeds, and checks one rule: a batch is counted if and only if the server accepted it.
- `tests/mutants.test.ts` reintroduces 20 known bugs one at a time, each in a copy of the project, and fails if any test file named beside a bug still passes. A fix that matters gets an entry there.

## Settings (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `PORT`, `HOST` | `3000`, `127.0.0.1` | Listen address |
| `DATA_DIR` | `data` | Storage directory, for one server at a time (see below) |
| `WAL_SYNC_MS` | `1000` | Fsync interval: the most data a power loss can cost |
| `MAX_WAL_BYTES`, `MAX_NODES` | 512 MB, 2,000,000 | Checkpoint when either is reached. Writes get a 503 at twice either while a checkpoint is unfinished or the last one failed |
| `MAX_DEDUPE_HASHES` | 4,194,304 | Most batch hashes each of the two retry-check sets holds (about 128 MB in all at the default; at most 134,217,728). A full set rotates early, which shortens the retry window; `/status` counts these as `earlyRotations` |
| `HOT_FILES`, `HOT_QUERIES` | `16`, `20` | Compact a window early after this many queries in a minute that each read more than this many files |
| `WAL` | on | `off` disables all persistence; for benchmarks only |

An empty value means unset. Numbers must be whole and in range (`PORT` 0 to 65535, `WAL_SYNC_MS` 1 to 2147483647, the rest at least 1); anything else stops the server at startup with a message naming the variable.

Run one server per data directory: two writing the same one would corrupt it. A second server on a directory that is in use refuses to start. One case is not caught: a server run directly on the host beside one in a Docker Desktop container, both on the same folder. Docker Desktop runs containers in a virtual machine with its own kernel, so neither server sees the other's lock and both start (measured on macOS). The other limits of the lock are in [docs/clarifications.md](docs/clarifications.md#known-limits).
