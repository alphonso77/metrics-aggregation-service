import { existsSync, mkdirSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { FOLDER, METRIC } from "./aggregate.ts";
import { BINARY_CONTENT_TYPE, BINARY_FORMAT, JSON_FORMAT } from "./batch.ts";
import { InputError, validateMetricName, validatePath } from "./names.ts";
import { InconsistentStateError, OverloadedError, Store } from "./store.ts";
import { MAX_TIMESTAMP, parseIsoTime, windowEnd, windowStart, type Level } from "./window.ts";
import { createWorkerRunner } from "./worker-pool.ts";

const MAX_BODY_BYTES = 16 * 1024 * 1024;
const MAX_TOP_N = 1000;
const RETRY_DELAY_MS = 30_000;

export function createHandler(store: Store, now: () => number = Date.now) {
  return async (request: Request): Promise<Response> => {
    try {
      const url = new URL(request.url);
      const route = `${request.method} ${url.pathname}`;
      if (route === "POST /samples") {
        const binary = request.headers.get("content-type") === BINARY_CONTENT_TYPE;
        const body = new Uint8Array(await request.arrayBuffer());
        return Response.json(store.ingest(body, binary ? BINARY_FORMAT : JSON_FORMAT));
      }
      if (route === "GET /stats") return Response.json(stats(store, url.searchParams, now()));
      if (route === "GET /top") return Response.json(await top(store, url.searchParams, now()));
      if (route === "GET /status") {
        return Response.json({ ...store.status(), rssBytes: process.memoryUsage.rss() });
      }
      return Response.json({ error: "not found" }, { status: 404 });
    } catch (err) {
      if (err instanceof InputError) return Response.json({ error: err.message }, { status: 400 });
      if (err instanceof OverloadedError) {
        return Response.json({ error: err.message }, { status: 503, headers: { "retry-after": "1" } });
      }
      console.error(err);
      if (err instanceof InconsistentStateError) process.exit(1); // Restarting replays the WAL correctly.
      return Response.json({ error: "internal error" }, { status: 500 });
    }
  };
}

function parseWindow(params: URLSearchParams, now: number): { level: Level; start: number } {
  const level = params.get("window");
  if (level !== "hour" && level !== "day" && level !== "month") {
    throw new InputError("window must be hour, day or month");
  }
  const at = params.get("at");
  const ts = at === null ? now : /^\d+$/.test(at) ? Number(at) : parseIsoTime(at);
  if (!(ts >= 0 && ts < MAX_TIMESTAMP)) throw new InputError("at must be epoch milliseconds or an ISO 8601 (a date, or a time with Z or an offset)");
  return { level, start: windowStart(level, ts) };
}

const describe = (level: Level, start: number) => ({
  window: level,
  start: new Date(start).toISOString(),
  end: new Date(windowEnd(level, start)).toISOString(),
});

function stats(store: Store, params: URLSearchParams, now: number) {
  const metric = params.get("metric");
  const folder = params.get("folder");
  if ((metric === null) === (folder === null)) throw new InputError("pass exactly one of metric or folder");
  const { level, start } = parseWindow(params, now);
  if (metric !== null) validateMetricName(metric);
  else validatePath(folder!);
  const { min, max, sum, count } = store.aggregate((metric ?? folder)!, metric !== null ? METRIC : FOLDER, level, start);
  return {
    ...(metric !== null ? { metric } : { folder }),
    ...describe(level, start),
    count,
    min: count ? min : null,
    max: count ? max : null,
    sum: count ? sum : null,
    avg: count ? sum / count : null,
  };
}

async function top(store: Store, params: URLSearchParams, now: number) {
  const folder = params.get("folder");
  if (folder !== null) validatePath(folder);
  const { level, start } = parseWindow(params, now);
  const n = Number(params.get("n") ?? 10);
  if (!Number.isInteger(n) || n < 1 || n > MAX_TOP_N) throw new InputError(`n must be an integer from 1 to ${MAX_TOP_N}`);
  return { folder, ...describe(level, start), entries: await store.top(folder ?? "", level, start, n) };
}

/** Two servers writing one directory would corrupt it. */
function lockDirectory(dir: string): () => void {
  mkdirSync(dir, { recursive: true });
  const path = join(dir, "LOCK");
  if (existsSync(path)) {
    const pid = Number(readFileSync(path, "utf8"));
    let alive = Number.isInteger(pid) && pid > 0; // An empty or garbled file is a crash leftover.
    if (alive) {
      try {
        process.kill(pid, 0); // Signal 0 only checks that the process exists.
      } catch (err) {
        alive = (err as NodeJS.ErrnoException).code !== "ESRCH"; // EPERM means it's someone else's.
      }
    }
    if (alive && pid !== process.pid) throw new Error(`${dir} is in use by process ${pid} (delete ${path} if that's wrong)`);
  }
  writeFileSync(path, String(process.pid));
  return () => unlinkSync(path);
}

function envNumber(name: string, fallback: number): number {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isFinite(value) || value < 0) throw new Error(`${name} must be a non-negative number`);
  return value;
}

if (import.meta.main) {
  const dir = process.env.DATA_DIR ?? "data";
  const unlock = lockDirectory(dir);
  const store = new Store({
    dir,
    runJob: createWorkerRunner(),
    maxWalBytes: envNumber("MAX_WAL_BYTES", 512 * 1024 * 1024),
    maxNodes: envNumber("MAX_NODES", 2_000_000),
    hotFiles: envNumber("HOT_FILES", 16),
    hotQueries: envNumber("HOT_QUERIES", 20),
    wal: process.env.WAL !== "off",
  });
  const server = Bun.serve({
    port: envNumber("PORT", 3000),
    hostname: process.env.HOST ?? "127.0.0.1",
    maxRequestBodySize: MAX_BODY_BYTES,
    fetch: createHandler(store),
  });

  const report = (what: string) => (err: unknown) => console.error(`${what} failed, will retry:`, err);
  /** Runs a background job, waiting a while after a failure instead of retrying every tick. */
  const withBackoff = (what: string, run: () => Promise<void>) => {
    let retryAt = 0;
    return () => {
      if (Date.now() < retryAt) return;
      run().catch((err) => {
        retryAt = Date.now() + RETRY_DELAY_MS;
        report(what)(err);
      });
    };
  };
  const checkpoint = withBackoff("checkpoint", () => store.checkpoint());
  const maintain = withBackoff("compaction", () => store.maintain());
  setInterval(() => store.sync().catch(report("WAL sync")), envNumber("WAL_SYNC_MS", 1000));
  setInterval(() => {
    if (store.checkpointDue()) checkpoint();
    maintain();
  }, 1000);

  const shutdown = async () => {
    await server.stop();
    await store.close();
    unlock();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
  console.log(`listening on ${server.url}`);
}
