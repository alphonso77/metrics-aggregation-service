/** Entry point: reads the settings, then runs the HTTP server and the background jobs. */
import { createHandler } from "./http.ts";
import { lockDirectory } from "./lock.ts";
import { readSettings } from "./settings.ts";
import { Store } from "./store.ts";
import { createWorkerRunner } from "./worker-pool.ts";

const MAX_BODY_BYTES = 16 * 1024 * 1024;
const TICK_MS = 1000;
const RETRY_DELAY_MS = 30_000;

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

const settings = readSettings(process.env); // First, so a bad setting stops the start before anything is touched.
const unlock = lockDirectory(settings.dataDir);
const store = new Store({
  dir: settings.dataDir,
  runJob: createWorkerRunner(),
  maxWalBytes: settings.maxWalBytes,
  maxNodes: settings.maxNodes,
  maxDedupeHashes: settings.maxDedupeHashes,
  hotFiles: settings.hotFiles,
  hotQueries: settings.hotQueries,
  wal: settings.wal,
});
const server = Bun.serve({
  port: settings.port,
  hostname: settings.host,
  maxRequestBodySize: MAX_BODY_BYTES,
  fetch: createHandler(store),
});

const checkpoint = withBackoff("checkpoint", () => store.checkpoint());
const maintain = withBackoff("compaction", () => store.maintain());
setInterval(() => store.sync().catch(report("WAL sync")), settings.walSyncMs);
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
