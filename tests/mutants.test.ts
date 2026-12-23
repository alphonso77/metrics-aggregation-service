import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { cpSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { availableParallelism } from "node:os";
import { join } from "node:path";
import { tempDir } from "./helpers.ts";

/**
 * Checks the tests, not the code. Each mutant is a bug that could plausibly come back, written as
 * one small change to the source. It is applied to a copy of the project, and the tests named
 * beside it must then fail. A mutant that survives means those tests no longer guard that line.
 *
 * To add one: pick the line a fix depends on, write the broken version, and name the tests that
 * should notice. If the source text changes, the entry fails with "found 0 times" until updated.
 */
interface Mutant {
  /** The bug, as a sentence. */
  name: string;
  file: string;
  /** Must occur exactly once in the file. */
  find: string;
  replace: string;
  /** The test files that must each fail, and optionally the only tests in them worth running. */
  tests: string[];
  only?: string;
}

const MUTANTS: Mutant[] = [
  {
    name: "the average is the midpoint of min and max",
    file: "src/http.ts",
    find: "avg: count ? sum / count : null,",
    replace: "avg: count ? (min + max) / 2 : null,",
    tests: ["tests/server.test.ts"], only: "average",
  },
  {
    name: "top-N ranks by a child's best single source instead of its sum across sources",
    file: "src/top.ts",
    find: "this.sums.set(key, (this.sums.get(key) ?? 0) + sum);",
    replace: "this.sums.set(key, Math.max(this.sums.get(key) ?? -Infinity, sum));",
    tests: ["tests/aggregation.test.ts"], only: "top-N",
  },
  {
    name: "a month is 30 days long",
    file: "src/window.ts",
    find: "end: (start) => monthsFrom(start, 1),",
    replace: "end: (start) => start + 30 * DAY_MS,",
    tests: ["tests/aggregation.test.ts"], only: "windows",
  },
  {
    name: "a query also reads files that were already rolled up",
    file: "src/catalog.ts",
    find: "if (!s.rolledUp) found.push(s);",
    replace: "found.push(s);",
    tests: ["tests/store.test.ts"], only: "seed 1",
  },
  {
    name: "a compacted file forgets that it was rolled up",
    file: "src/compaction.ts",
    find: "{ ...output, rolledUp: inputs[0].rolledUp }",
    replace: "{ ...output, rolledUp: false }",
    tests: ["tests/invariant.test.ts"],
  },
  {
    name: "room for a batch's hash is made after the batch is logged",
    file: "src/store.ts",
    find: "    if (this.deduper.makeRoom(now)) this.stats.earlyRotations++;\n    this.wal?.append(body, format, hash, now);",
    replace: "    this.wal?.append(body, format, hash, now);\n    if (this.deduper.makeRoom(now)) this.stats.earlyRotations++;",
    tests: ["tests/dedupe.test.ts", "tests/invariant.test.ts"],
  },
  {
    name: "a batch's hash is remembered before the batch is logged",
    file: "src/store.ts",
    find: "    this.wal?.append(body, format, hash, now);\n    this.deduper.add(hash);",
    replace: "    this.deduper.add(hash);\n    this.wal?.append(body, format, hash, now);",
    tests: ["tests/invariant.test.ts"],
  },
  {
    name: "ingest accepts a batch without validating it",
    file: "src/store.ts",
    find: "    validateBatch(batch);\n",
    replace: "",
    tests: ["tests/invariant.test.ts"],
  },
  {
    name: "a hash set holds one more hash than its limit",
    file: "src/dedupe.ts",
    find: "const full = this.current.count >= this.maxHashes;",
    replace: "const full = this.current.count > this.maxHashes;",
    tests: ["tests/dedupe.test.ts"],
  },
  {
    name: "the WAL counts a record that was only half written",
    file: "src/wal.ts",
    find: "    writeFully(this.fd, record, this.size);\n    this.size += record.length;",
    replace: "    try { writeFully(this.fd, record, this.size); } finally { this.size += record.length; }",
    tests: ["tests/invariant.test.ts"],
  },
  {
    name: "a merge's output is deleted when its commit throws, though the manifest may already list it",
    file: "src/store.ts",
    find: "        this.catalog.commit({ segments }); // If this throws, the output is kept, as in checkpoint().",
    replace: "        try { this.catalog.commit({ segments }); } catch (err) { this.catalog.deleteFiles([output.file]); "
      + "this.pendingMerge = undefined; throw err; }",
    tests: ["tests/recovery.test.ts", "tests/invariant.test.ts"],
  },
  {
    name: "replay accepts a logged record whose checksum doesn't match",
    file: "src/wal.ts",
    find: "if (length === 0 || Deduper.hash(body) !== hash) break;",
    replace: "if (length === 0) break;",
    tests: ["tests/recovery.test.ts"], only: "a WAL damaged",
  },
  {
    name: "a checkpoint leaves the WAL floor at the files it just retired",
    file: "src/store.ts",
    find: "walFloor: this.activeWals[0],",
    replace: "walFloor: frozen.wals[0],",
    tests: ["tests/invariant.test.ts"],
  },
  {
    name: "startup doesn't check that the files the manifest lists are there",
    file: "src/catalog.ts",
    find: "    this.checkListedFiles();\n",
    replace: "",
    tests: ["tests/recovery.test.ts"], only: "a file the manifest lists",
  },
  {
    name: "a checkpoint trusts the worker even when it read back less log than was acknowledged",
    file: "src/store.ts",
    find: "(replayedBytes[i] === frozen.walBytes[i] ? []",
    replace: "(true ? []",
    tests: ["tests/recovery.test.ts"], only: "a WAL damaged",
  },
  {
    name: "ingest is unbounded when a checkpoint can't start",
    file: "src/store.ts",
    find: "if (!this.frozen && !this.checkpointFailed) return false;",
    replace: "if (!this.frozen) return false;",
    tests: ["tests/recovery.test.ts"], only: "can't even start",
  },
  {
    name: "WAL files are written under a name startup doesn't recognize",
    file: "src/layout.ts",
    find: "export const walName = (seq: number) => `wal-${seq}.log`;",
    replace: "export const walName = (seq: number) => `log-${seq}.log`;",
    tests: ["tests/layout.test.ts"],
  },
  {
    name: "temporary files are written under a name startup doesn't clean up",
    file: "src/files.ts",
    find: "const tmp = `${path}.tmp`;",
    replace: "const tmp = `${path}.temp`;",
    tests: ["tests/layout.test.ts"],
  },
  {
    name: "a name may be one level deeper than the limit",
    file: "src/names.ts",
    find: "if (depth > MAX_NAME_DEPTH) {",
    replace: "if (depth > MAX_NAME_DEPTH + 1) {",
    tests: ["tests/input.test.ts"], only: "name depth",
  },
  {
    name: "an hour that comes back in a batch replaces its earlier samples",
    file: "src/memtable.ts",
    find: "mergeInto(earlier.aggregates[k], pending[i]!);",
    replace: "earlier.aggregates[k] = pending[i]!;",
    tests: ["tests/input.test.ts"], only: "samples in any order",
  },
  {
    name: "the directory lock is a transaction that locks nothing",
    file: "src/lock.ts",
    find: 'db.exec("BEGIN IMMEDIATE");',
    replace: 'db.exec("BEGIN");',
    tests: ["tests/lock.test.ts"],
  },
];

const ROOT = join(import.meta.dir, "..");

interface Run {
  /** How often the mutant's text was found in its file: 1, or the mutant wasn't applied. */
  found: number;
  /** "failed" only for a failed expectation: a test that merely ran out of time proves nothing. */
  outcome: "passed" | "failed" | "timed out" | "ran nothing";
  output: string;
}

/** Set when these tests are over: runs still going are stopped, and none is started. */
let over = false;
const going = new Set<Bun.Subprocess>();

/**
 * Stops a run and every process it started. Killing only `bun test` would leave the helpers of
 * tests/lock.test.ts alive for a minute, holding the run's output open. Each run is the leader of
 * a process group of its own, so the group is what gets the signal.
 */
function stop(proc: Bun.Subprocess): void {
  try {
    process.kill(-proc.pid, "SIGKILL");
  } catch {
    proc.kill("SIGKILL"); // The group is already gone, or was never made.
  }
}
/** The project copies that exist right now. */
const copies = new Set<string>();

// A detached run gets no Ctrl-C from the terminal, and `bun test` emits no "exit", so end them here.
for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
  process.on(signal, () => {
    going.forEach(stop);
    for (const copy of copies) rmSync(copy, { recursive: true, force: true });
    process.exit(1);
  });
}

/** Runs one test file in a copy of the project, with `mutant` applied if given. */
async function runTests(file: string, only: string | undefined, mutant?: Mutant): Promise<Run> {
  if (over) return { found: 1, outcome: "ran nothing", output: "" };
  const copy = tempDir();
  copies.add(copy);
  try {
    for (const part of ["src", "tests", "package.json", "tsconfig.json"]) {
      cpSync(join(ROOT, part), join(copy, part), { recursive: true });
    }
    let found = 1;
    if (mutant) {
      const path = join(copy, mutant.file);
      const source = readFileSync(path, "utf8");
      found = source.split(mutant.find).length - 1;
      writeFileSync(path, source.replace(mutant.find, () => mutant.replace));
    }
    const tmp = join(copy, "tmp"); // The run's own temporary files go with the copy.
    mkdirSync(tmp);
    // A long timeout per test, so that a slow machine can't make a test "fail" by itself.
    const proc = Bun.spawn(["bun", "test", file, "--timeout", "60000", ...(only ? ["-t", only] : [])], {
      cwd: copy, stdout: "pipe", stderr: "pipe",
      env: { ...process.env, TMPDIR: tmp, NO_COLOR: "1", FORCE_COLOR: "0" }, // Plain output, to read below.
      detached: true, // A process group of its own: see stop().
    });
    going.add(proc);
    let stopped = false;
    const tooLong = setTimeout(() => (stopped = true, stop(proc)), 240_000);
    proc.exited.then(() => (clearTimeout(tooLong), going.delete(proc)));
    const [code, out, err] = await Promise.all([proc.exited, new Response(proc.stdout).text(), new Response(proc.stderr).text()]);
    const output = out + err;
    const count = (what: string) => Number(new RegExp(`^\\s*(\\d+) ${what}$`, "m").exec(output)?.[1] ?? 0);
    const outcome = /timed out after \d+ms/.test(output) || stopped || proc.signalCode ? "timed out"
      : /^\(fail\) /m.test(output) ? "failed" // A test, not the run: a mutant that broke loading would prove nothing.
      : code === 0 && count("pass") > 0 ? "passed" : "ran nothing";
    return { found, outcome, output };
  } finally {
    rmSync(copy, { recursive: true, force: true });
    copies.delete(copy);
  }
}

/** Each run is a process of its own, so only a few go at once: the machine may be busy with other tests too. */
const AT_ONCE = Math.max(2, Math.min(6, availableParallelism() >> 1));
let running = 0;
const waiting: (() => void)[] = [];
async function inTurn<T>(work: () => Promise<T>): Promise<T> {
  if (running >= AT_ONCE) await new Promise<void>((go) => waiting.push(go));
  else running++;
  try {
    return await work();
  } finally {
    const next = waiting.shift();
    if (next) next(); // Hands its turn on.
    else running--;
  }
}

const selection = (file: string, only?: string) => `${file}${only ? ` -t "${only}"` : ""}`;

describe("the tests notice when", () => {
  const mutated = new Map<Mutant, Promise<Run>[]>();
  const unchanged = new Map<string, Promise<Run>>();
  // Queued when the first of these tests is about to run, so a filtered-out file costs nothing.
  beforeAll(() => {
    for (const mutant of MUTANTS) {
      mutated.set(mutant, mutant.tests.map((file) => inTurn(() => runTests(file, mutant.only, mutant))));
      for (const file of mutant.tests) {
        const key = selection(file, mutant.only);
        if (!unchanged.has(key)) unchanged.set(key, inTurn(() => runTests(file, mutant.only)));
      }
    }
  });
  // When only some of these tests were asked for, or one timed out, the other runs are still queued
  // or going. Stop them, and wait until each has removed its copy.
  afterAll(async () => {
    over = true;
    going.forEach(stop);
    await Promise.allSettled([...mutated.values()].flat().concat([...unchanged.values()]));
  }, 60_000);

  for (const mutant of MUTANTS) {
    test(mutant.name, async () => {
      const runs = await Promise.all(mutated.get(mutant)!);
      for (const [i, file] of mutant.tests.entries()) {
        const key = selection(file, mutant.only);
        // Without this, a selection that matches no test, or fails for its own reasons, would look like a catch.
        const control = await unchanged.get(key)!;
        expect([`${key}, unchanged`, control.outcome, control.outcome === "passed" ? "" : control.output])
          .toEqual([`${key}, unchanged`, "passed", ""]);
        expect(`found ${runs[i].found} times in ${mutant.file}`).toBe(`found 1 times in ${mutant.file}`);
        expect([key, runs[i].outcome]).toEqual([key, "failed"]); // Every file named must notice, not just one.
      }
    }, 600_000);
  }
});
