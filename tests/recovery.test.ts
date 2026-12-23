import { afterEach, describe, expect, mock, spyOn, test } from "bun:test";
import {
  appendFileSync, cpSync, mkdirSync, readdirSync, readFileSync, renameSync, rmdirSync, statSync, truncateSync, writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { FOLDER, METRIC } from "../src/aggregate.ts";
import * as files from "../src/files.ts";
import { runJob, type JobRunner } from "../src/jobs.ts";
import { VERSION, type Manifest } from "../src/manifest.ts";
import { OverloadedError, type Store } from "../src/store.ts";
import { createWorkerRunner } from "../src/worker-pool.ts";
import { DAY_MS, HOUR_MS, LEVELS, windowStart } from "../src/window.ts";
import { ingest, openStore, tempDir, toJson } from "./helpers.ts";

const T = Date.parse("2026-03-10T14:20:00Z");
const DAY = windowStart("day", T);

afterEach(() => mock.restore()); // So a failing test's injected faults don't fail the tests after it.

const readManifest = (dir: string): Manifest => JSON.parse(readFileSync(join(dir, "manifest.json"), "utf8"));
const filesIn = (dir: string, pattern: RegExp) => readdirSync(dir).filter((f) => pattern.test(f)).sort();
const liveSegments = (dir: string) => readManifest(dir).segments.map((s) => s.file).sort();
const count = (store: Store, name = "a/b") => store.aggregate(name, METRIC, "day", DAY).count;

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

const sample = (i: number) => [{ name: "a/b", value: 1, timestamp: T + i }];

describe("a WAL damaged after its samples were acknowledged", () => {
  const RECORD_BYTES = 24 + toJson(sample(0)).length; // Header, then the body. Every sample(i) is the same length.

  /** Changes one byte in the body of the file's nth record. */
  function damageRecord(path: string, n: number) {
    const bytes = readFileSync(path);
    expect(bytes.length % RECORD_BYTES).toBe(0);
    bytes[n * RECORD_BYTES + 24 + 5] ^= 0xff;
    writeFileSync(path, bytes);
  }

  test("loses nothing at the checkpoint, which is written from memory and logs the file", async () => {
    const dir = tempDir();
    const store = openStore({ dir });
    for (let i = 0; i < 100; i++) ingest(store, sample(i));
    const [wal] = filesIn(dir, /^wal-/);
    damageRecord(join(dir, wal), 10);

    const error = spyOn(console, "error").mockImplementation(() => {});
    await store.checkpoint();
    expect(error).toHaveBeenCalledTimes(1);
    expect(error.mock.calls[0][0]).toContain(`${wal} (${10 * RECORD_BYTES} of its ${100 * RECORD_BYTES} bytes`);
    expect(store.status().memoryNodes).toBe(0); // The checkpoint did commit; the answers below come from files.
    expect(count(store)).toBe(100);
    expect(filesIn(dir, /\.seg$/)).toEqual(liveSegments(dir)); // The worker's short segment is gone.
    expect(filesIn(dir, /^wal-/)).not.toContain(wal);

    const restarted = openStore({ dir });
    expect(restarted.aggregate("a/b", METRIC, "day", DAY)).toEqual({ min: 1, max: 1, sum: 100, count: 100 });
    expect(ingest(restarted, sample(50)).duplicate).toBe(true);
  });

  test("is noticed in a file replayed at startup too", async () => {
    const dir = tempDir();
    const crashed = openStore({ dir });
    for (let i = 0; i < 50; i++) ingest(crashed, sample(i));
    const [replayed] = filesIn(dir, /^wal-/);
    const store = openStore({ dir });
    for (let i = 50; i < 80; i++) ingest(store, sample(i)); // Fewer, so the two files differ in size.
    damageRecord(join(dir, replayed), 20);

    const error = spyOn(console, "error").mockImplementation(() => {});
    await store.checkpoint();
    expect(error.mock.calls.map(([message]) => message)).toEqual([expect.stringContaining(`${replayed} (`)]);
    expect(error.mock.calls[0][0]).not.toContain(filesIn(dir, /^wal-/).at(-1)!); // The open file is intact.
    expect(count(store)).toBe(80);
    expect(count(openStore({ dir }))).toBe(80);
  });

  test("isn't suspected when the log only ends in a torn record", async () => {
    const dir = tempDir();
    const crashed = openStore({ dir });
    for (let i = 0; i < 50; i++) ingest(crashed, sample(i));
    appendFileSync(join(dir, filesIn(dir, /^wal-/)[0]), new Uint8Array(40).fill(9));
    spyOn(console, "warn").mockImplementation(() => {}); // The torn record is reported at startup.
    const store = openStore({ dir });
    for (let i = 50; i < 80; i++) ingest(store, sample(i));

    const error = spyOn(console, "error");
    await store.checkpoint();
    expect(error).not.toHaveBeenCalled();
    expect(count(store)).toBe(80);
    expect(count(openStore({ dir }))).toBe(80);
  });
});

test("the worker threads report what the store checks: a checkpoint and a merge both commit", async () => {
  const dir = tempDir();
  let clock = T;
  const store = openStore({ dir, now: () => clock, runJob: createWorkerRunner() });
  const error = spyOn(console, "error");
  for (const value of [5, 6]) {
    ingest(store, [{ name: "a/b", value, timestamp: T }]);
    await store.checkpoint();
  }
  clock += 2 * DAY_MS; // The hour is closed, so its two files are merged.
  await store.maintain();
  expect(store.stats.checkpoints).toBe(2);
  expect(store.stats.merges).toBeGreaterThan(0);
  expect(error).not.toHaveBeenCalled(); // In particular, no WAL was taken for damaged.
  expect(count(openStore({ dir, now: () => clock }))).toBe(2);
});

describe("log replayed at startup", () => {
  test("counts toward the WAL limit, so repeated crashes can't pile it up", async () => {
    const dir = tempDir();
    const open = () => openStore({ dir, now: () => T, maxWalBytes: 10_000 });
    const logged = () => filesIn(dir, /^wal-/).reduce((total, file) => total + statSync(join(dir, file)).size, 0);
    let store = open();
    let samples = 0;
    for (const due of [false, true]) {
      // Each run logs 6 kB, under the limit on its own, and the process dies before any checkpoint.
      for (const start = logged(); logged() < start + 6000;) ingest(store, sample(samples++));
      store = open();
      expect(store.status().walBytes).toBe(logged());
      expect(store.checkpointDue()).toBe(due);
    }
    await store.checkpoint();
    expect(store.status().walBytes).toBe(0);
    expect(store.checkpointDue()).toBe(false);
    expect(count(store)).toBe(samples);
  });
});

describe("a manifest commit that keeps failing", () => {
  /** The manifest's temporary file can't be created, as on a full disk. */
  const blockManifest = (dir: string) => mkdirSync(join(dir, "manifest.json.tmp"));
  const unblockManifest = (dir: string) => rmdirSync(join(dir, "manifest.json.tmp"));
  const HOURS = [T, T + HOUR_MS, T + 2 * HOUR_MS];

  /** Counts the jobs run, to tell a retried commit from a repeated job. */
  function countingJobs() {
    const ran = { checkpoint: 0, merge: 0 };
    const run: JobRunner = async (job) => {
      ran[job.type]++;
      return runJob(job);
    };
    return { run, ran };
  }

  test("doesn't make a checkpoint write its segments again", async () => {
    const dir = tempDir();
    const jobs = countingJobs();
    const store = openStore({ dir, runJob: jobs.run });
    ingest(store, HOURS.map((timestamp) => ({ name: "a/b", value: 1, timestamp })));
    await store.checkpoint();
    ingest(store, HOURS.map((timestamp) => ({ name: "a/b", value: 2, timestamp })));
    let expected = 6;

    blockManifest(dir);
    for (let attempt = 1; attempt <= 4; attempt++) {
      await expect(store.checkpoint()).rejects.toThrow("manifest.json.tmp");
      expect(jobs.ran.checkpoint).toBe(2); // The one committed above and this one's first attempt.
      expect(filesIn(dir, /\.seg$/)).toHaveLength(3 + 3); // The live ones and one attempt's, however many attempts.
      ingest(store, [{ name: "a/b", value: 10 + attempt, timestamp: T }]);
      expect(count(store)).toBe(++expected);
      expect(store.checkpointDue()).toBe(true);
    }
    unblockManifest(dir);
    await store.checkpoint();
    expect(jobs.ran.checkpoint).toBe(2);
    expect(count(store)).toBe(expected);
    expect(filesIn(dir, /\.seg$/)).toEqual(liveSegments(dir));
    await store.checkpoint(); // The samples that arrived meanwhile.
    expect(filesIn(dir, /\.seg$/)).toEqual(liveSegments(dir));

    expect(count(openStore({ dir }))).toBe(expected);
    expect(filesIn(dir, /\.seg$/)).toEqual(liveSegments(dir));
  });

  for (const [kind, checkpoints] of [["compaction", 2], ["rollup", 1]] as const) {
    test(`doesn't make a ${kind} run again, and a checkpoint may commit before its retry`, async () => {
      const dir = tempDir();
      const jobs = countingJobs();
      let clock = T;
      const open = () => openStore({ dir, now: () => clock, runJob: jobs.run });
      const store = open();
      let expected = 0;
      const add = async () => {
        ingest(store, [{ name: "a/b", value: ++expected, timestamp: T }]);
        await store.checkpoint();
      };
      const counts = (s: typeof store) => LEVELS.map((level) => s.aggregate("a/b", METRIC, level, windowStart(level, T)).count);
      for (let i = 0; i < checkpoints; i++) await add();
      clock += 40 * DAY_MS; // The hour, day and month are closed: a compaction if there are two files, then rollups.

      blockManifest(dir);
      for (let attempt = 1; attempt <= 4; attempt++) {
        await expect(store.maintain()).rejects.toThrow("manifest.json.tmp");
        expect(jobs.ran.merge).toBe(1);
        expect(filesIn(dir, /\.seg$/)).toHaveLength(checkpoints + 1);
        expect(counts(store)).toEqual([expected, expected, expected]);
      }
      unblockManifest(dir);
      await add(); // A late sample for the same hour: this commit lands before the merge's.
      expect(counts(store)).toEqual([expected, expected, expected]);
      expect(jobs.ran.merge).toBe(1);

      await store.maintain();
      expect(counts(store)).toEqual([expected, expected, expected]);
      expect(store.status().segments.month.files).toBe(1);
      expect(filesIn(dir, /\.seg$/)).toEqual(liveSegments(dir));
      expect(counts(open())).toEqual([expected, expected, expected]);
      expect(filesIn(dir, /\.seg$/)).toEqual(liveSegments(dir));
    });
  }
});

describe("a commit that throws after the new manifest is already on disk", () => {
  /**
   * Makes the directory fsync that follows a manifest rename fail once, after letting `skip`
   * renames through. It is the one failure that leaves disk with the new manifest and memory
   * with the old.
   */
  function failFsyncAfterManifestRename(dir: string, skip: number) {
    const real = files.fsyncDirectory;
    const read = () => readFileSync(join(dir, "manifest.json"), "utf8");
    let last = read();
    const fsync = spyOn(files, "fsyncDirectory").mockImplementation((path) => {
      real(path);
      if (read() === last) return;
      last = read();
      if (skip-- > 0) return;
      fsync.mockRestore();
      throw new Error("EIO: fsync failed");
    });
  }

  // The samples are 40 days old, so their hour, day and month are closed and merges are due.
  const AT = T - 40 * DAY_MS;
  const cases = [
    { failing: "a checkpoint", skip: 0, act: (store: Store) => store.checkpoint(), other: (store: Store) => store.maintain() },
    { failing: "a compaction", skip: 0, act: (store: Store) => store.maintain(), other: (store: Store) => store.checkpoint() },
    { failing: "a rollup", skip: 1, act: (store: Store) => store.maintain(), other: (store: Store) => store.checkpoint() },
  ];

  for (const { failing, skip, act, other } of cases) {
    test(`during ${failing} counts every sample exactly once, before and after the retry`, async () => {
      const dir = tempDir();
      const open = (from = dir) => openStore({ dir: from, now: () => T }); // A fixed clock keeps retries in their window.
      /** The directory as a crash at this moment would leave it, opened by a new process. */
      const restarted = () => {
        const copy = tempDir();
        cpSync(dir, copy, { recursive: true });
        return { store: open(copy), dir: copy };
      };
      const values: number[] = [];
      const send = (store: Store, value: number) => ingest(store, [{ name: "a/b", value, timestamp: AT + value }]);
      const add = (store: Store, value: number) => {
        expect(send(store, value).duplicate).toBe(false);
        values.push(value);
      };
      const expectExactlyOnce = (store: Store) => {
        const expected = { count: values.length, sum: values.reduce((total, value) => total + value, 0) };
        for (const level of LEVELS) {
          const { count, sum } = store.aggregate("a/b", METRIC, level, windowStart(level, AT));
          expect({ level, count, sum }).toEqual({ level, ...expected });
        }
        for (const value of values) expect(send(store, value).duplicate).toBe(true); // Retries are still recognized.
      };

      // Two committed checkpoints, so there is a retry-check snapshot to replace and files to merge.
      const store = open();
      for (const value of [1, 2]) {
        add(store, value);
        await store.checkpoint();
      }
      add(store, 3);
      const before = readManifest(dir);
      failFsyncAfterManifestRename(dir, skip);
      await expect(act(store)).rejects.toThrow("EIO");
      expect(readManifest(dir).segments).not.toEqual(before.segments);
      const inMemory = store.status().segments;
      expect(inMemory.hour.files + inMemory.day.files).toBe(skip === 0 ? 2 : 1); // Memory still has the old one.

      expectExactlyOnce(store);
      const crashed = restarted();
      expectExactlyOnce(crashed.store);
      await crashed.store.checkpoint();
      await crashed.store.maintain();
      expectExactlyOnce(crashed.store);
      expectExactlyOnce(open(crashed.dir));

      // More data arrives and the other kind of commit lands first, from the manifest in memory.
      add(store, 4);
      await other(store);
      expectExactlyOnce(store);
      expectExactlyOnce(restarted().store);

      await act(store); // The retry.
      await store.checkpoint();
      await store.maintain();
      expectExactlyOnce(store);
      expect(filesIn(dir, /\.seg$/)).toEqual(liveSegments(dir));
      const after = restarted();
      expectExactlyOnce(after.store);
      expect(filesIn(after.dir, /\.seg$/)).toEqual(liveSegments(after.dir));
    });
  }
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

  test("the failed attempts leave no snapshot or WAL files behind", async () => {
    const dir = tempDir();
    const store = openStore({ dir });
    ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
    const before = readdirSync(dir);
    const real = files.fsyncDirectory;
    let seen = 1;
    spyOn(files, "fsyncDirectory").mockImplementation((path) => { // Fails only right after a WAL is created.
      const wals = filesIn(dir, /^wal-/).length;
      if (wals > seen) throw new Error("EIO");
      seen = wals;
      real(path);
    });
    for (let attempt = 0; attempt < 4; attempt++) {
      await expect(store.checkpoint()).rejects.toThrow("EIO");
      expect(readdirSync(dir)).toEqual(before);
    }
    mock.restore();
    await store.checkpoint();
    expect(count(openStore({ dir }))).toBe(1);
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
