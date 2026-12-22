/**
 * Open-loop load test against a real server process.
 *   bun run bench -- [--names 1000000] [--rate 100000] [--burst 500000] [--seconds 30] [--burst-seconds 10]
 *                    [--batch 1000] [--format binary|json] [--wal on|off] [--queries on|off]
 * Batches are sent on a fixed schedule and latency counts from the scheduled time, so a stalled
 * server shows up as latency instead of quietly slowing the sender. Totals are checked at the end.
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { BINARY_CONTENT_TYPE, encodeBinary } from "../src/batch.ts";
import { HOUR_MS, windowStart } from "../src/window.ts";

const { values: args } = parseArgs({
  args: process.argv.slice(2).filter((a) => a !== "--"),
  options: {
    names: { type: "string", default: "1000000" },
    rate: { type: "string", default: "100000" },
    burst: { type: "string", default: "500000" },
    seconds: { type: "string", default: "30" },
    "burst-seconds": { type: "string", default: "10" },
    batch: { type: "string", default: "1000" },
    format: { type: "string", default: "binary" },
    wal: { type: "string", default: "on" },
    queries: { type: "string", default: "on" },
  },
});
const nameCount = Number(args.names);
const batchSize = Number(args.batch);
const MAX_IN_FLIGHT = 64;

const dir = mkdtempSync(join(tmpdir(), "metrics-bench-"));
const server = Bun.spawn(["bun", join(import.meta.dir, "../src/server.ts")], {
  env: { ...process.env, DATA_DIR: dir, PORT: "0", WAL: args.wal },
  stdout: "pipe",
  stderr: "inherit",
});
const firstLine = new TextDecoder().decode((await server.stdout.getReader().read()).value);
const url = /http\S+/.exec(firstLine)![0];

const metricName = (i: number) => `bench/svc-${i % 100}/host-${Math.floor(i / 100) % 1000}/metric-${i}`;
const total = { sent: 0, sum: 0, min: Infinity, max: -Infinity };
const hours = new Set<number>();

function makeBatch(): { body: Uint8Array<ArrayBuffer>; commit: () => void } {
  const names: string[] = new Array(batchSize);
  const nameIndex = new Uint32Array(batchSize);
  const timestamps = new Float64Array(batchSize);
  const values = new Float64Array(batchSize);
  const now = Date.now();
  let sum = 0;
  let min = Infinity;
  let max = -Infinity;
  for (let i = 0; i < batchSize; i++) {
    names[i] = metricName(Math.floor(Math.random() * nameCount));
    nameIndex[i] = i;
    timestamps[i] = now - Math.floor(Math.random() * 1000);
    const value = Math.floor(Math.random() * 2 ** 28); // Integers so totals compare exactly; big enough to need 8 bytes on disk.
    values[i] = value;
    sum += value;
    if (value < min) min = value;
    if (value > max) max = value;
  }
  const body = args.format === "json"
    ? new TextEncoder().encode(JSON.stringify(names.map((name, i) => ({ name, value: values[i], timestamp: timestamps[i] }))))
    : encodeBinary({ names, nameIndex, timestamps, values });
  return {
    body,
    commit: () => {
      total.sent += batchSize;
      total.sum += sum;
      total.min = Math.min(total.min, min);
      total.max = Math.max(total.max, max);
      hours.add(windowStart("hour", now)).add(windowStart("hour", now - 1000));
    },
  };
}

const percentile = (sorted: number[], p: number) => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] ?? NaN;
const summary = (ms: number[]) => {
  ms.sort((a, b) => a - b);
  return `p50 ${percentile(ms, 0.5).toFixed(1)} ms, p99 ${percentile(ms, 0.99).toFixed(1)} ms, max ${percentile(ms, 1).toFixed(1)} ms`;
};
const status = async () => (await fetch(`${url}status`)).json() as Promise<any>;

async function phase(label: string, rate: number, seconds: number): Promise<void> {
  const latencies: number[] = [];
  const queryLatencies: number[] = [];
  const pending = new Set<Promise<void>>();
  const batches = Math.round((rate * seconds) / batchSize);
  const interval = (batchSize / rate) * 1000;
  let failed = 0;
  let peakRss = 0;
  let running = true;

  const querying = (async () => {
    while (running) {
      const folder = `bench/svc-${Math.floor(Math.random() * 100)}`;
      for (const path of [`stats?folder=${folder}&window=day`, `top?folder=${folder}&window=month`]) {
        if (args.queries === "off") break;
        const t = performance.now();
        await (await fetch(url + path)).arrayBuffer();
        queryLatencies.push(performance.now() - t);
      }
      peakRss = Math.max(peakRss, (await status()).rssBytes);
      await Bun.sleep(100);
    }
  })();

  const cpu = process.cpuUsage();
  const start = performance.now();
  for (let i = 0; i < batches; i++) {
    const due = start + i * interval;
    const wait = due - performance.now();
    if (wait > 1) await Bun.sleep(wait);
    while (pending.size >= MAX_IN_FLIGHT) await Promise.race(pending);
    const { body, commit } = makeBatch();
    const request = fetch(`${url}samples`, {
      method: "POST",
      body,
      headers: { "content-type": args.format === "json" ? "application/json" : BINARY_CONTENT_TYPE },
    }).then(async (res) => {
      await res.arrayBuffer();
      if (res.ok) {
        commit();
        latencies.push(performance.now() - due);
      } else failed++;
    });
    const tracked: Promise<void> = request.finally(() => pending.delete(tracked));
    pending.add(tracked);
  }
  await Promise.all(pending);
  const elapsed = (performance.now() - start) / 1000;
  const used = process.cpuUsage(cpu);
  running = false;
  await querying;
  console.log(`\n${label}: target ${rate.toLocaleString()}/s for ${seconds}s`);
  console.log(`  achieved   ${Math.round((latencies.length * batchSize) / elapsed).toLocaleString()} samples/s, ${failed} failed batches`);
  console.log(`  ingest     ${summary(latencies)}`);
  if (queryLatencies.length) console.log(`  queries    ${summary(queryLatencies)}`);
  console.log(`  peak RSS   ${(peakRss / 1e6).toFixed(0)} MB`);
  console.log(`  sender CPU ${(((used.user + used.system) / 1e6 / elapsed) * 100).toFixed(0)}% of a core`);
}

try {
  console.log(`names=${nameCount.toLocaleString()} batch=${batchSize} format=${args.format} wal=${args.wal}`);
  if (Number(args.seconds) > 0) await phase("sustained", Number(args.rate), Number(args.seconds));
  if (Number(args["burst-seconds"]) > 0) await phase("burst", Number(args.burst), Number(args["burst-seconds"]));

  let s = await status();
  while (s.checkpointing) {
    await Bun.sleep(200);
    s = await status();
  }
  const got = { count: 0, sum: 0, min: Infinity, max: -Infinity };
  for (const hour of hours) {
    const r = (await (await fetch(`${url}stats?folder=bench&window=hour&at=${hour}`)).json()) as any;
    if (r.count === 0) continue;
    got.count += r.count;
    got.sum += r.sum;
    got.min = Math.min(got.min, r.min);
    got.max = Math.max(got.max, r.max);
  }
  const ok = got.count === total.sent && got.sum === total.sum && got.min === total.min && got.max === total.max;
  console.log(`\ntotals ${ok ? "match" : "DO NOT MATCH"}: ${total.sent.toLocaleString()} samples sent, ${got.count.toLocaleString()} counted`);
  const { rows, bytes, files } = s.segments.hour;
  if (rows) console.log(`hour files: ${files}, ${rows.toLocaleString()} rows, ${(bytes / rows).toFixed(1)} bytes/row`);
  console.log(`checkpoints ${s.checkpoints}, merges ${s.merges}`);
  if (!ok) process.exitCode = 1;
} finally {
  server.kill();
  await server.exited;
  rmSync(dir, { recursive: true });
}
