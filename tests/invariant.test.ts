import { afterAll, expect, spyOn, test } from "bun:test";
import { FOLDER, METRIC, type Aggregate } from "../src/aggregate.ts";
import { JSON_FORMAT } from "../src/batch.ts";
import { Deduper } from "../src/dedupe.ts";
import * as files from "../src/files.ts";
import { runJob } from "../src/jobs.ts";
import { Store } from "../src/store.ts";
import { DAY_MS, windowStart, type Level } from "../src/window.ts";
import { tempDir, toJson, type Sample } from "./helpers.ts";

/**
 * One rule, checked while failures are injected into ingest, checkpoints and merges:
 * a batch is counted if and only if the server accepted it. So no rejected batch is ever counted,
 * no accepted batch is ever lost, and none is counted twice.
 *
 * Seeds are fixed, so a failure names the seed and step and reproduces exactly.
 * Not injected: failures while a server starts, in the periodic WAL sync, and in file deletion.
 */

/** How often each fault is injected, when it is switched on for a call. */
const FAULT_RATE = 0.25;

/** What was injected, summed over all seeds. Checked after the last one, so the test can't quietly stop testing. */
const injected = {
  invalidBatch: 0, appendFailed: 0, appendTorn: 0, noRoomForHash: 0,
  jobFailed: 0, jobResultLost: 0, directorySyncFailed: 0, fileNotWritten: 0, fileWrittenButSyncFailed: 0,
  restarts: 0, retriesOfAccepted: 0, retriesOfRejected: 0,
};

/** Small seeded generator, so a failure is reproducible. */
const random = (seed: number) => () => {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};

// The faults. Each is off unless a step turns it on, and is drawn from the seed's own generator.
let ingestFault: "none" | "appendFailed" | "appendTorn" | "noRoomForHash" = "none";
let diskFaults: (() => number) | undefined;
const real = {
  writeFully: files.writeFully, writeFileAtomic: files.writeFileAtomic, fsyncDirectory: files.fsyncDirectory,
  makeRoom: Deduper.prototype.makeRoom,
};
const fail = (what: keyof typeof injected) => {
  injected[what]++;
  return new Error(`injected: ${what}`);
};
const mocks = [
  // During ingest the only write is the WAL append, so this fails or tears exactly that record.
  spyOn(files, "writeFully").mockImplementation((fd, bytes, position) => {
    if (ingestFault === "appendFailed") throw fail("appendFailed");
    if (ingestFault === "appendTorn") {
      real.writeFully(fd, bytes.subarray(0, bytes.length >> 1), position);
      throw fail("appendTorn");
    }
    real.writeFully(fd, bytes, position);
  }),
  spyOn(Deduper.prototype, "makeRoom").mockImplementation(function (this: Deduper, now: number) {
    if (ingestFault === "noRoomForHash") throw fail("noRoomForHash");
    return real.makeRoom.call(this, now);
  }),
  spyOn(files, "fsyncDirectory").mockImplementation((dir) => {
    if (diskFaults && diskFaults() < FAULT_RATE) throw fail("directorySyncFailed");
    real.fsyncDirectory(dir);
  }),
  // Covers the manifest and the retry-check snapshot. The second case is the awkward one: the new
  // file is already in place when the caller is told it failed.
  spyOn(files, "writeFileAtomic").mockImplementation((path, content) => {
    const draw = diskFaults ? diskFaults() : 1;
    if (draw < FAULT_RATE / 2) throw fail("fileNotWritten");
    real.writeFileAtomic(path, content);
    if (draw < FAULT_RATE) throw fail("fileWrittenButSyncFailed");
  }),
  spyOn(console, "warn").mockImplementation(() => {}), // Torn log tails and hot windows, as expected here.
];
/**
 * Not expected: the store reports here what it could not handle, such as a log damaged after it was
 * written. Still printed, so that the report is there to read when a seed fails before its last line.
 */
const printError = console.error;
const errors = spyOn(console, "error").mockImplementation((...args) => printError(...args));
mocks.push(errors);
afterAll(() => {
  for (const mock of mocks) mock.mockRestore();
});

const NAMES = ["a/x", "a/b", "a/b/x", "a/b/ÿ", "a/bc/x", "c/d/e/f", "c/d/e/g", "é/x"];
const FOLDERS = ["a", "a/b", "a/bc", "c", "c/d", "c/d/e", "é"];

async function run(seed: number): Promise<void> {
  errors.mockClear();
  const rand = random(seed);
  const faults = random(seed * 7919);
  const pick = <X>(xs: X[]) => xs[Math.floor(rand() * xs.length)];
  const dir = tempDir();
  // The clock moves by seconds, so the whole run fits inside the hour for which a retry is
  // guaranteed to be recognized. Samples reach 40 days back, so days and months still roll up.
  let clock = Date.parse("2026-01-28T00:00:00Z");
  let step = 0;
  const open = () => new Store({
    dir, now: () => clock, hotFiles: 2, hotQueries: 3,
    runJob: async (job) => {
      const draw = diskFaults ? diskFaults() : 1;
      if (draw < FAULT_RATE / 2) throw fail("jobFailed");
      const result = runJob(job);
      if (draw < FAULT_RATE) throw fail("jobResultLost"); // Its files are written, but nobody is told.
      return result;
    },
  });
  let store = open();

  /** The model: every sample of every batch the server accepted, and nothing else. */
  const counted: Sample[] = [];
  const accepted: Uint8Array[] = [];
  const rejected: { body: Uint8Array; batch: Sample[] }[] = [];
  const at = `seed ${seed}, step`;

  const send = (body: Uint8Array) => {
    try {
      return store.ingest(body, JSON_FORMAT);
    } catch (err) {
      if (!/^injected: |must contain at least one slash/.test((err as Error).message)) throw err;
      return undefined; // Rejected: the client got an error.
    } finally {
      ingestFault = "none";
    }
  };

  const check = async () => {
    if (counted.length === 0) return;
    const level = pick<Level>(["hour", "day", "month"]);
    const start = windowStart(level, pick(counted).timestamp as number);
    const inWindow = counted.filter((s) => windowStart(level, s.timestamp as number) === start);
    const expected = (match: (name: string) => boolean): Aggregate => {
      const v = inWindow.filter((s) => match(s.name)).map((s) => s.value);
      return { min: Math.min(...v), max: Math.max(...v), sum: v.reduce((x, y) => x + y, 0), count: v.length };
    };
    const metric = pick(NAMES);
    expect([`${at} ${step}`, store.aggregate(metric, METRIC, level, start)])
      .toEqual([`${at} ${step}`, expected((n) => n === metric)]);
    const folder = pick(FOLDERS);
    expect([`${at} ${step}`, store.aggregate(folder, FOLDER, level, start)])
      .toEqual([`${at} ${step}`, expected((n) => n.startsWith(folder + "/"))]);
    const top = await store.top("", level, start, 3);
    const sums = new Map<string, number>();
    for (const s of inWindow) sums.set(s.name.split("/")[0], (sums.get(s.name.split("/")[0]) ?? 0) + s.value);
    expect([`${at} ${step}`, top.map((e) => e.sum)])
      .toEqual([`${at} ${step}`, [...sums.values()].sort((x, y) => y - x).slice(0, 3)]);
  };

  /** A checkpoint or merge under disk faults. Failing is allowed; changing an answer is not. */
  const background = async (work: () => Promise<void>, faulty: boolean) => {
    diskFaults = faulty ? faults : undefined;
    try {
      await work();
    } catch (err) {
      if (!(err as Error).message.startsWith("injected: ")) throw err;
    } finally {
      diskFaults = undefined;
    }
  };

  for (step = 0; step < 300; step++) {
    const action = rand();
    if (action < 0.4 || counted.length === 0) {
      const batch: Sample[] = Array.from({ length: 1 + Math.floor(rand() * 8) }, () => ({
        name: pick(NAMES),
        value: Math.floor(rand() * 2000) - 1000, // Integers, so sums compare exactly.
        timestamp: clock - (rand() < 0.3 ? Math.floor(rand() * 40 * DAY_MS) : Math.floor(rand() * 1000)),
      }));
      const fault = rand();
      const invalid = fault < 0.08;
      if (invalid) {
        injected.invalidBatch++;
        batch.push({ name: "noslash", value: 1, timestamp: clock });
      } else if (fault < 0.4) {
        ingestFault = pick(["appendFailed", "appendTorn", "noRoomForHash"] as const);
      }
      const body = toJson(batch);
      const reply = send(body);
      if (invalid) expect([`${at} ${step}`, "an invalid batch", reply]).toEqual([`${at} ${step}`, "an invalid batch", undefined]);
      if (reply) {
        expect([`${at} ${step}`, reply]).toEqual([`${at} ${step}`, { accepted: batch.length, duplicate: false }]);
        counted.push(...batch);
        accepted.push(body);
      } else if (!invalid) {
        rejected.push({ body, batch });
      }
    } else if (action < 0.5 && accepted.length > 0) {
      // Resending what was accepted must not count it again.
      injected.retriesOfAccepted++;
      expect([`${at} ${step}`, send(pick(accepted))]).toEqual([`${at} ${step}`, { accepted: 0, duplicate: true }]);
    } else if (action < 0.58 && rejected.length > 0) {
      // Resending what failed must count it once: it was never counted, so it isn't a duplicate.
      injected.retriesOfRejected++;
      const { body, batch } = rejected.splice(Math.floor(rand() * rejected.length), 1)[0];
      expect([`${at} ${step}`, send(body)]).toEqual([`${at} ${step}`, { accepted: batch.length, duplicate: false }]);
      counted.push(...batch);
      accepted.push(body);
    } else if (action < 0.72) {
      await background(() => store.checkpoint(), rand() < 0.6);
    } else if (action < 0.84) {
      await background(() => store.maintain(), rand() < 0.6);
    } else if (action < 0.9) {
      clock += 1 + Math.floor(rand() * 5000);
    } else if (action < 0.95) {
      injected.restarts++;
      const before = store;
      store = open(); // Restart without a clean shutdown: the old server is still open when the new one recovers.
      await before.close(); // Only now, and only to give its file descriptors back.
    }
    await check();
  }

  // With the faults gone, everything settles and a restart agrees.
  await store.checkpoint();
  await store.maintain();
  const before = store;
  store = open();
  await before.close();
  for (let i = 0; i < 40; i++) await check();
  for (const body of accepted) expect(send(body)?.duplicate).toBe(true);
  await store.close();
  expect([`seed ${seed}`, errors.mock.calls]).toEqual([`seed ${seed}`, []]);
}

const SEEDS = [1, 2, 3, 4, 5, 6, 7, 8];
let seedsRun = 0;
for (const seed of SEEDS) {
  test(`a batch is counted if and only if it was accepted, whatever fails (seed ${seed})`, async () => {
    await run(seed);
    // Whichever seed runs last also checks that, between them, every kind of failure was injected.
    if (++seedsRun < SEEDS.length) return;
    for (const [kind, times] of Object.entries(injected)) expect([kind, times > 0]).toEqual([kind, true]);
  }, 60_000); // About 150 ms each here; the default 5 s is too little to promise on a slow machine.
}
