import { describe, expect, spyOn, test } from "bun:test";
import { appendFileSync, mkdirSync, readdirSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { FOLDER, METRIC, type Aggregate } from "../src/aggregate.ts";
import { JSON_FORMAT } from "../src/batch.ts";
import { Deduper } from "../src/dedupe.ts";
import * as files from "../src/files.ts";
import { runJob } from "../src/jobs.ts";
import { dedupeName, MANIFEST_NAME, segmentName } from "../src/layout.ts";
import { Store } from "../src/store.ts";
import { WalWriter } from "../src/wal.ts";
import { DAY_MS, HOUR_MS, LEVELS, windowStart, type Level } from "../src/window.ts";
import { ingest, openStore, tempDir, toJson, type Sample } from "./helpers.ts";

const T = Date.parse("2026-03-10T14:20:00Z");
const DAY = windowStart("day", T);

describe("against a brute-force model", () => {
  /** Small seeded generator, so a failure is reproducible. */
  const random = (seed: number) => () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };

  for (const seed of [1, 2, 3, 4, 5]) {
    test(`checkpoints, rollups, late data and restarts never change an answer (seed ${seed})`, async () => {
      const rand = random(seed);
      const pick = <X>(xs: X[]) => xs[Math.floor(rand() * xs.length)];
      const dir = tempDir();
      let clock = Date.parse("2026-01-28T00:00:00Z");
      const open = () => openStore({ dir, now: () => clock, hotFiles: 2, hotQueries: 3 });
      const warn = spyOn(console, "warn").mockImplementation(() => {});
      let store = open();
      const all: { name: string; value: number; timestamp: number }[] = [];
      const names = ["a/x", "a/b", "a/b/x", "a/b/ÿ", "a/b/日本", "a/bc/x", "c/d/e/f", "c/d/e/g", "é/x"];

      const check = async () => {
        const level = pick<Level>(["hour", "day", "month"]);
        const start = windowStart(level, pick(all).timestamp);
        const inWindow = all.filter((s) => windowStart(level, s.timestamp) === start);
        const expected = (match: (name: string) => boolean): Aggregate => {
          const v = inWindow.filter((s) => match(s.name)).map((s) => s.value);
          return { min: Math.min(...v), max: Math.max(...v), sum: v.reduce((x, y) => x + y, 0), count: v.length };
        };
        const metric = pick(names);
        expect(store.aggregate(metric, METRIC, level, start)).toEqual(expected((n) => n === metric));
        const folder = pick(["a", "a/b", "a/bc", "c", "c/d", "c/d/e", "é"]);
        expect(store.aggregate(folder, FOLDER, level, start)).toEqual(expected((n) => n.startsWith(folder + "/")));

        const scope = pick(["", "a", "a/b", "c/d/e"]);
        const prefix = scope === "" ? "" : scope + "/";
        const sums = new Map<string, number>();
        for (const s of inWindow) {
          if (!s.name.startsWith(prefix)) continue;
          const [child, ...rest] = s.name.slice(prefix.length).split("/");
          const key = `${child}|${rest.length ? "folder" : "metric"}`;
          sums.set(key, (sums.get(key) ?? 0) + s.value);
        }
        const top = await store.top(scope, level, start, 3);
        expect(top.map((e) => e.sum)).toEqual([...sums.values()].sort((x, y) => y - x).slice(0, 3));
        for (const e of top) expect(sums.get(`${e.name}|${e.type}`)).toBe(e.sum);
      };

      for (let step = 0; step < 400; step++) {
        const action = rand();
        if (action < 0.5 || all.length === 0) {
          const batch = Array.from({ length: 1 + Math.floor(rand() * 8) }, () => ({
            name: pick(names),
            value: Math.floor(rand() * 2000) - 1000, // Integers, so sums compare exactly.
            timestamp: clock - (rand() < 0.2 ? Math.floor(rand() * 40 * DAY_MS) : Math.floor(rand() * 1000)),
          }));
          if (!ingest(store, batch).duplicate) all.push(...batch);
        } else if (action < 0.6) await store.checkpoint();
        else if (action < 0.7) await store.maintain();
        else if (action < 0.85) clock += Math.floor(rand() * 9 * HOUR_MS);
        else if (action < 0.88) store = open(); // Restart without a clean shutdown.
        await check();
      }
      await store.checkpoint();
      await store.maintain();
      await check();
      expect(store.status().segments.month.files).toBeGreaterThan(0); // The run did exercise rollups.
      warn.mockRestore();
    });
  }
});

describe("retried batches", () => {
  const batch: Sample[] = [{ name: "a/b", value: 5, timestamp: T }];

  test("aren't counted again, even after a checkpoint and restart", async () => {
    const dir = tempDir();
    const now = () => T;
    let store = openStore({ dir, now });
    expect(ingest(store, batch)).toEqual({ accepted: 1, duplicate: false });
    expect(ingest(store, batch)).toEqual({ accepted: 0, duplicate: true });
    store = openStore({ dir, now }); // Hash recovered from the WAL.
    expect(ingest(store, batch).duplicate).toBe(true);
    await store.checkpoint();
    store = openStore({ dir, now }); // Hash recovered from the snapshot.
    expect(ingest(store, batch).duplicate).toBe(true);
    expect(store.aggregate("a/b", METRIC, "day", DAY)).toEqual({ min: 5, max: 5, sum: 5, count: 1 });
  });

  test("are remembered for at least an hour, then forgotten", () => {
    let clock = T;
    const store = openStore({ now: () => clock });
    ingest(store, batch);
    clock += HOUR_MS;
    expect(ingest(store, batch).duplicate).toBe(true);
    clock += 2 * HOUR_MS;
    expect(ingest(store, batch).duplicate).toBe(false);
  });

  test("a rejected batch changes nothing and can be fixed and resent", () => {
    const store = openStore();
    const bad = [...batch, { name: "noslash", value: 1, timestamp: T }];
    expect(() => ingest(store, bad)).toThrow("must contain at least one slash");
    expect(() => ingest(store, bad)).toThrow("must contain at least one slash"); // Not reported as a duplicate.
    expect(store.aggregate("a/b", METRIC, "day", DAY).count).toBe(0);
  });
});

describe("durability", () => {
  test("a torn final record is ignored and earlier ones survive", () => {
    const dir = tempDir();
    const store = openStore({ dir });
    ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
    appendFileSync(join(dir, readdirSync(dir).find((f) => f.startsWith("wal-"))!), new Uint8Array(40).fill(9));
    const warn = spyOn(console, "warn").mockImplementation(() => {});
    expect(openStore({ dir }).aggregate("a/b", METRIC, "day", DAY).sum).toBe(5);
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
  });

  test("a failed checkpoint loses nothing and succeeds on retry", async () => {
    let fail = true;
    const store = new Store({
      dir: tempDir(),
      runJob: async (job) => {
        if (fail) throw new Error("disk full");
        return runJob(job);
      },
    });
    ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
    await expect(store.checkpoint()).rejects.toThrow("disk full");
    ingest(store, [{ name: "a/b", value: 6, timestamp: T }]);
    expect(store.aggregate("a/b", METRIC, "day", DAY).sum).toBe(11);
    fail = false;
    expect(store.checkpointDue()).toBe(true);
    await store.checkpoint();
    await store.checkpoint();
    expect(store.aggregate("a/b", METRIC, "day", DAY).sum).toBe(11);
  });

  test("samples accepted after a new WAL fails to open survive the retry and a restart", async () => {
    const dir = tempDir();
    const store = openStore({ dir });
    ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
    const fsync = spyOn(files, "fsyncDirectory").mockImplementation(() => { // Fails once the new WAL exists.
      if (readdirSync(dir).filter((f) => f.startsWith("wal-")).length > 1) throw new Error("EIO");
    });
    await expect(store.checkpoint()).rejects.toThrow("EIO");
    fsync.mockRestore();
    ingest(store, [{ name: "a/b", value: 6, timestamp: T }]);
    await store.checkpoint();
    expect(store.aggregate("a/b", METRIC, "day", DAY).sum).toBe(11);
    expect(openStore({ dir }).aggregate("a/b", METRIC, "day", DAY).sum).toBe(11);
  });

  test("a logged batch that today's validation would reject doesn't block startup", async () => {
    const dir = tempDir();
    const body = toJson([{ name: "noslash", value: 1, timestamp: T }, { name: "a/b", value: 5, timestamp: T }]);
    const wal = new WalWriter(join(dir, "wal-1.log"));
    wal.append(body, JSON_FORMAT, Deduper.hash(body), T);
    await wal.close();
    expect(openStore({ dir }).aggregate("a/b", METRIC, "day", DAY).sum).toBe(5);
  });
});

describe("data directory", () => {
  test("a lost manifest stops startup instead of deleting every segment", async () => {
    const dir = tempDir();
    const store = openStore({ dir });
    ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
    await store.checkpoint();
    const manifest = readFileSync(join(dir, "manifest.json"));
    unlinkSync(join(dir, "manifest.json"));
    expect(() => openStore({ dir })).toThrow("manifest.json is missing");
    writeFileSync(join(dir, "manifest.json"), manifest);
    expect(openStore({ dir }).aggregate("a/b", METRIC, "day", DAY).sum).toBe(5);
  });

  test("cleanup deletes the service's own leftovers and nothing else", () => {
    const dir = tempDir();
    openStore({ dir });
    const others = ["firmware.bin", "notes.tmp", "video.seg"];
    const leftovers = [
      ...LEVELS.map((level) => segmentName(level, windowStart(level, T), 99)),
      dedupeName(99), `${dedupeName(99)}.tmp`, `${MANIFEST_NAME}.tmp`,
    ];
    for (const file of [...others, ...leftovers]) writeFileSync(join(dir, file), "x");
    openStore({ dir });
    const left = readdirSync(dir);
    expect(left).toEqual(expect.arrayContaining(others));
    for (const file of leftovers) expect(left).not.toContain(file);
  });

  test("a manifest from a newer version is refused", () => {
    const dir = tempDir();
    openStore({ dir });
    const path = join(dir, "manifest.json");
    writeFileSync(path, JSON.stringify({ ...JSON.parse(readFileSync(path, "utf8")), version: 2 }));
    expect(() => openStore({ dir })).toThrow("version 2");
  });
});

test("repeated expensive queries compact an open window in the background", async () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  const store = openStore({ now: () => T, hotFiles: 4, hotQueries: 3 });
  for (let h = 0; h < 14; h++) ingest(store, [{ name: "a/b", value: 1, timestamp: DAY + h * HOUR_MS }]);
  await store.checkpoint();
  await store.maintain();
  expect(store.status().segments.day.files).toBe(0); // The day is still open, so no rollup yet.
  for (let q = 0; q < 3; q++) {
    await store.maintain(); // The server runs this every second; it must not reset the count.
    expect(store.aggregate("a/b", METRIC, "day", DAY).sum).toBe(14);
  }
  expect(warn).toHaveBeenCalledTimes(1);
  await store.maintain();
  expect(store.status().segments.day.files).toBe(1);
  expect(store.aggregate("a/b", METRIC, "day", DAY).sum).toBe(14);
  expect(store.aggregate("a/b", METRIC, "hour", DAY).sum).toBe(1); // Hourly history is kept.
  warn.mockRestore();
});

test("a late sample doesn't rewrite a big closed file, and is still counted", async () => {
  let clock = T;
  const store = openStore({ now: () => clock });
  ingest(store, Array.from({ length: 5000 }, (_, i) => ({ name: `a/m${i}`, value: 1, timestamp: T })));
  clock += 40 * DAY_MS;
  await store.checkpoint();
  await store.maintain();
  const month = windowStart("month", T);
  const before = store.stats.merges;
  ingest(store, [{ name: "a/m0", value: 1, timestamp: T }]);
  await store.checkpoint();
  await store.maintain();
  expect(store.stats.merges - before).toBe(2); // Hour to day and day to month: only the small file.
  expect(store.aggregate("a", FOLDER, "month", month).sum).toBe(5001);
  for (let i = 1; i < 20; i++) {
    ingest(store, [{ name: "a/m0", value: 1, timestamp: T + i }]);
    await store.checkpoint();
    await store.maintain();
  }
  expect(store.aggregate("a", FOLDER, "month", month).sum).toBe(5020);
  expect(store.status().segments.month.files).toBeLessThan(8);
});

test("many distinct hours count toward the memory limit", () => {
  const store = openStore({ maxNodes: 10_000 });
  ingest(store, Array.from({ length: 1000 }, (_, i) => ({ name: "a/b", value: 1, timestamp: T - i * HOUR_MS })));
  expect(store.checkpointDue()).toBe(true);
});

test("a failed job deletes the files it wrote", async () => {
  const dir = tempDir();
  const store = openStore({ dir });
  ingest(store, [{ name: "a/b", value: 1, timestamp: T }, { name: "a/b", value: 1, timestamp: T + HOUR_MS }]);
  const wal = readdirSync(dir).find((f) => f.startsWith("wal-"))!;
  mkdirSync(join(dir, `hour-${windowStart("hour", T + HOUR_MS)}-99.seg`)); // Blocks the second output.
  expect(() => runJob({ type: "checkpoint", dir, seq: 99, walFiles: [wal] })).toThrow();
  expect(readdirSync(dir)).not.toContain(`hour-${windowStart("hour", T)}-99.seg`);
});

test("a folder spanning many blocks reads back correctly", async () => {
  const store = openStore();
  const samples = Array.from({ length: 20_000 }, (_, i) => ({ name: `big/m${i}`, value: i + 0.1, timestamp: T }));
  ingest(store, [...samples, { name: "a/first", value: 1, timestamp: T }, { name: "z/last", value: 2, timestamp: T }]);
  await store.checkpoint();
  expect((await store.top("big", "day", DAY, 2)).map((e) => e.name)).toEqual(["m19999", "m19998"]);
  for (const i of [0, 1234, 19_999]) expect(store.aggregate(`big/m${i}`, METRIC, "day", DAY).sum).toBe(i + 0.1);
  expect(store.aggregate("big", FOLDER, "day", DAY).count).toBe(20_000);
});
