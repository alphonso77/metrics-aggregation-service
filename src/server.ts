/** Entry point: reads the settings, then runs the HTTP server and the background jobs. */
import { createHandler } from "./http.ts";
import { lockDirectory } from "./lock.ts";
import { Store } from "./store.ts";
import { createWorkerRunner } from "./worker-pool.ts";

const MAX_BODY_BYTES = 16 * 1024 * 1024;
const TICK_MS = 1000;
const RETRY_DELAY_MS = 30_000;

function envNumber(name: string): number | undefined {
  const text = process.env[name];
  if (text === undefined) return undefined;
  const value = Number(text);
  if (!Number.isFinite(value) || value < 0) throw new Error(`${name} must be a non-negative number`);
  return value;
}

const report = (what: string) => (err: unknown) => console.error(`${what} failed, will retry:`, err);

/** Runs a background job, waiting a while after a failure instead of retrying every tick. */
function withBackoff(what: string, run: () => Promise<void>): () => void {
  let retryAt = 0;
  return () => {
    if (Date.now() < retryAt) return;
    run().catch((err) => {
      retryAt = Date.now() + RETRY_DELAY_MS;
      report(what)(err);
    });
  };
}

const dir = process.env.DATA_DIR ?? "data";
const unlock = lockDirectory(dir);
const store = new Store({
  dir,
  runJob: createWorkerRunner(),
  maxWalBytes: envNumber("MAX_WAL_BYTES"),
  maxNodes: envNumber("MAX_NODES"),
  hotFiles: envNumber("HOT_FILES"),
  hotQueries: envNumber("HOT_QUERIES"),
  wal: process.env.WAL !== "off",
});
const server = Bun.serve({
  port: envNumber("PORT") ?? 3000,
  hostname: process.env.HOST ?? "127.0.0.1",
  maxRequestBodySize: MAX_BODY_BYTES,
  fetch: createHandler(store),
});

const checkpoint = withBackoff("checkpoint", () => store.checkpoint());
const maintain = withBackoff("compaction", () => store.maintain());
setInterval(() => store.sync().catch(report("WAL sync")), envNumber("WAL_SYNC_MS") ?? 1000);
setInterval(() => {
  if (store.checkpointDue()) checkpoint();
  maintain();
}, TICK_MS);

const shutdown = async () => {
  await server.stop();
  await store.close();
  unlock();
  process.exit(0);
};
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
console.log(`listening on ${server.url}`);
