import { afterEach, describe, expect, mock, spyOn, test } from "bun:test";
import { readdirSync, readFileSync, renameSync, truncateSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { FOLDER, METRIC } from "../src/aggregate.ts";
import * as files from "../src/files.ts";
import { runJob, type JobRunner } from "../src/jobs.ts";
import { VERSION, type Manifest } from "../src/manifest.ts";
import { OverloadedError } from "../src/store.ts";
import { DAY_MS, HOUR_MS, windowStart } from "../src/window.ts";
import { ingest, openStore, tempDir } from "./helpers.ts";

const T = Date.parse("2026-03-10T14:20:00Z");
const DAY = windowStart("day", T);

afterEach(() => mock.restore()); // So a failing test's injected faults don't fail the tests after it.

const readManifest = (dir: string): Manifest => JSON.parse(readFileSync(join(dir, "manifest.json"), "utf8"));
const filesIn = (dir: string, pattern: RegExp) => readdirSync(dir).filter((f) => pattern.test(f)).sort();
const count = (store: ReturnType<typeof openStore>, name = "a/b") => store.aggregate(name, METRIC, "day", DAY).count;

describe("a file the manifest lists", () => {
  /** Two checkpointed hours, so one damaged file leaves the other intact. */
  async function checkpointed() {
    const dir = tempDir();
    const store = openStore({ dir });
    ingest(store, [{ name: "a/b", value: 5, timestamp: T }, { name: "a/b", value: 6, timestamp: T + HOUR_MS }]);
    await store.checkpoint();
    await store.close();
    return { dir, segment: join(dir, readManifest(dir).segments[0].file), dedupe: join(dir, readManifest(dir).dedupeFile!) };
  }

  test("stops startup if a segment is missing, and the store opens once it is restored", async () => {
    const { dir, segment } = await checkpointed();
    renameSync(segment, `${segment}.moved`);
    expect(() => openStore({ dir })).toThrow(`${segment} is missing`);
    expect(() => openStore({ dir })).toThrow(`${segment} is missing`); // Still refused; the first attempt changed nothing.
    renameSync(`${segment}.moved`, segment);
    expect(openStore({ dir }).aggregate("a/b", METRIC, "day", DAY)).toEqual({ min: 5, max: 6, sum: 11, count: 2 });
  });

  test("stops startup if a segment is cut short", async () => {
    const { dir, segment } = await checkpointed();
    const whole = readFileSync(segment);
    truncateSync(segment, whole.length - 1);
    expect(() => openStore({ dir })).toThrow(`${segment} is ${whole.length - 1} bytes instead of ${whole.length}`);
    writeFileSync(segment, whole);
    expect(openStore({ dir }).aggregate("a/b", METRIC, "day", DAY)).toEqual({ min: 5, max: 6, sum: 11, count: 2 });
  });

  test("stops startup if the retry-check snapshot is missing", async () => {
    const { dir, dedupe } = await checkpointed();
    renameSync(dedupe, `${dedupe}.moved`);
    expect(() => openStore({ dir })).toThrow(`${dedupe} is missing`);
    renameSync(`${dedupe}.moved`, dedupe);
    expect(count(openStore({ dir }))).toBe(2);
  });
});

describe("when a checkpoint can't even start", () => {
  const metrics = (batch: number) => Array.from({ length: 100 }, (_, i) => ({ name: `a/m${batch}-${i}`, value: 1, timestamp: T }));

  test("ingest is refused at twice the limit, and resumes once a checkpoint succeeds", async () => {
    const dir = tempDir();
    const store = openStore({ dir, maxNodes: 1000 });
    const fsync = spyOn(files, "fsyncDirectory").mockImplementation(() => { // No new WAL can be opened.
      if (filesIn(dir, /^wal-/).length > 1) throw new Error("EIO");
    });
    let accepted = 0;
    const fill = async () => {
      for (let batch = 0; batch < 100; batch++) {
        ingest(store, metrics(batch));
        accepted += 100;
        if (store.checkpointDue()) await store.checkpoint().catch(() => {}); // As the server's timer does.
      }
    };
    await expect(fill()).rejects.toBeInstanceOf(OverloadedError);
    expect(store.status().memoryNodes).toBeLessThan(2 * 1000 + 200);
    expect(() => ingest(store, metrics(-1))).toThrow(OverloadedError);
    expect(store.aggregate("a", FOLDER, "day", DAY).count).toBe(accepted); // Still answering, and nothing lost.

    fsync.mockRestore();
    await store.checkpoint();
    expect(ingest(store, metrics(-1)).accepted).toBe(100);
    expect(store.aggregate("a", FOLDER, "day", DAY).count).toBe(accepted + 100);
    expect(openStore({ dir }).aggregate("a", FOLDER, "day", DAY).count).toBe(accepted + 100);
  });

  test("a burst is still accepted when no checkpoint has failed", () => {
    const store = openStore({ maxNodes: 1000 });
    for (let batch = 0; batch < 50; batch++) ingest(store, metrics(batch));
    expect(store.status().memoryNodes).toBeGreaterThan(2 * 1000);
  });
});

describe("close() while a job is running", () => {
  /** Stands in for a worker that is still busy: the first job starts only when released. */
  function heldJobs() {
    let held = true;
    let start = () => {};
    const run: JobRunner = async (job) => {
      if (held) await new Promise<void>((resolve) => (start = resolve));
      return runJob(job);
    };
    const release = () => {
      held = false;
      start();
    };
    return { run, release };
  }

  test("a checkpoint that finishes afterward commits and deletes nothing", async () => {
    const dir = tempDir();
    const jobs = heldJobs();
    const closed = openStore({ dir, runJob: jobs.run });
    ingest(closed, [{ name: "a/b", value: 5, timestamp: T }]);
    const checkpoint = closed.checkpoint();
    await closed.close();

    const store = openStore({ dir });
    ingest(store, [{ name: "a/b", value: 6, timestamp: T }]);
    const manifest = readManifest(dir);
    const files = readdirSync(dir);
    jobs.release();
    await checkpoint;
    expect(closed.stats.checkpoints).toBe(0);
    expect(readManifest(dir)).toEqual(manifest);
    expect(readdirSync(dir)).toEqual(expect.arrayContaining(files));
    await store.checkpoint();
    expect(count(store)).toBe(2);
    expect(count(openStore({ dir }))).toBe(2);
  });

  test("a merge that finishes afterward commits and deletes nothing", async () => {
    const dir = tempDir();
    const jobs = heldJobs();
    let clock = T;
    const setup = openStore({ dir, now: () => clock });
    for (const value of [5, 6]) {
      ingest(setup, [{ name: "a/b", value, timestamp: T }]);
      await setup.checkpoint();
    }
    await setup.close();
    clock += 2 * DAY_MS; // The hour is closed now, so its two files are due to be merged.

    const closed = openStore({ dir, now: () => clock, runJob: jobs.run });
    const merge = closed.maintain();
    await closed.close();
    const store = openStore({ dir, now: () => clock });
    const manifest = readManifest(dir);
    const files = readdirSync(dir);
    jobs.release();
    await merge;
    expect(closed.stats.merges).toBe(0);
    expect(readManifest(dir)).toEqual(manifest);
    expect(readdirSync(dir)).toEqual(expect.arrayContaining(files));
    expect(count(store)).toBe(2);
    await store.maintain();
    expect(count(store)).toBe(2);
    expect(count(openStore({ dir, now: () => clock }))).toBe(2);
  });

  test("a checkpoint or merge asked for afterward does nothing", async () => {
    const dir = tempDir();
    const store = openStore({ dir });
    ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
    await store.close();
    await store.close();
    const files = readdirSync(dir);
    await store.checkpoint();
    await store.maintain();
    expect(readdirSync(dir)).toEqual(files);
  });
});

describe("starts that take no writes", () => {
  test("don't pile up empty WAL files", async () => {
    const dir = tempDir();
    for (let start = 0; start < 5; start++) await openStore({ dir }).close();
    expect(filesIn(dir, /^wal-/)).toHaveLength(1);
  });

  test("keep the WAL of an earlier start that did", async () => {
    const dir = tempDir();
    ingest(openStore({ dir }), [{ name: "a/b", value: 5, timestamp: T }]);
    for (let start = 0; start < 5; start++) expect(count(openStore({ dir }))).toBe(1);
    expect(filesIn(dir, /^wal-/)).toHaveLength(2); // The one with the sample, and the one now open.
    const store = openStore({ dir });
    ingest(store, [{ name: "a/b", value: 6, timestamp: T }]);
    await store.checkpoint();
    expect(count(openStore({ dir }))).toBe(2);
  });

  test("leave a WAL holding only a torn record alone, and still warn about it", async () => {
    const dir = tempDir();
    await openStore({ dir }).close();
    const [torn] = filesIn(dir, /^wal-/);
    writeFileSync(join(dir, torn), new Uint8Array(40).fill(9));
    const warn = spyOn(console, "warn").mockImplementation(() => {});
    await openStore({ dir }).close();
    expect(warn).toHaveBeenCalledWith(`${torn}: ignored 40 bytes after the last intact record`);
    warn.mockRestore();
    expect(filesIn(dir, /^wal-/)).toContain(torn);
  });
});

describe("the manifest's version", () => {
  for (const version of [0, undefined]) {
    test(`is raised to this server's by the first commit (found: ${version ?? "none"})`, async () => {
      const dir = tempDir();
      writeFileSync(join(dir, "manifest.json"), JSON.stringify({ version, nextSeq: 1, walFloor: 0, dedupeFile: null, segments: [] }));
      const store = openStore({ dir });
      ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
      await store.checkpoint();
      expect(readManifest(dir).version).toBe(VERSION);
      expect(count(openStore({ dir }))).toBe(1);
    });
  }
});
