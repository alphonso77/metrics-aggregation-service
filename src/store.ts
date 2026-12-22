import { mkdirSync, readdirSync, readFileSync, unlinkSync } from "node:fs";
import { join } from "node:path";
import { emptyAggregate, FOLDER, mergeInto, type Aggregate, type Kind } from "./aggregate.ts";
import { decodeBatch, type Format } from "./batch.ts";
import { Deduper } from "./dedupe.ts";
import { fsyncDirectory, writeFileAtomic } from "./files.ts";
import type { JobRunner, MergeJob, Segment } from "./jobs.ts";
import { loadManifest, saveManifest, type Manifest } from "./manifest.ts";
import { HourTables, type Memtable } from "./memtable.ts";
import { splitPath } from "./names.ts";
import { SegmentReader } from "./segment.ts";
import { replayWal, WalWriter } from "./wal.ts";
import { DAY_MS, HOUR_MS, windowEnd, windowStart, type Level } from "./window.ts";

export interface StoreOptions {
  dir: string;
  runJob: JobRunner;
  now?: () => number;
  /** Checkpoint when the WAL or the in-memory tables reach these sizes. */
  maxWalBytes?: number;
  maxNodes?: number;
  /** A query reading more files than this counts as slow for its window... */
  hotFiles?: number;
  /** ...and this many slow queries within a minute trigger compaction of that window. */
  hotQueries?: number;
  /** false is for benchmarks only: nothing is persisted. */
  wal?: boolean;
}

/** The server is taking writes faster than it can checkpoint them. */
export class OverloadedError extends Error {}

/** Memory no longer matches the WAL. The process must exit and recover by replaying it. */
export class InconsistentStateError extends Error {}

export interface TopEntry {
  name: string;
  path: string;
  type: "metric" | "folder";
  sum: number;
}

const MERGE_FAN_IN = 8;
const MIN_MERGE_RATIO = 1 / 4;
const CLOSE_GRACE_MS = 5 * 60_000; // Lets ordinary stragglers arrive before a window is rolled up.
const HOT_PERIOD_MS = 60_000;
const MAX_OPEN_READERS = 128;
const QUERY_SLICE_MS = 5;

const walName = (seq: number) => `wal-${seq}.log`;
const windowKey = (level: Level, start: number) => `${level}:${start}`;

export class Store {
  private readonly dir: string;
  private readonly runJob: JobRunner;
  private readonly now: () => number;
  private readonly maxWalBytes: number;
  private readonly maxNodes: number;
  private readonly hotFiles: number;
  private readonly hotQueries: number;
  private readonly walEnabled: boolean;

  private manifest: Manifest;
  private byWindow = new Map<string, Segment[]>();
  private readonly readers = new Map<string, SegmentReader>();
  private nextSeq: number;

  private active = new HourTables();
  private activeWals: number[] = [];
  private wal: WalWriter | undefined;
  private deduper: Deduper;
  /** Tables being written to segments. Still queried until the segments are committed. */
  private frozen: { tables: HourTables; wals: number[]; dedupeFile: string } | undefined;

  private checkpointing = false;
  private maintaining = false;
  private lastCheckpointHour: number;
  private slowQueries = new Map<string, number>();
  private slowSince = 0;
  private readonly hot = new Map<string, { level: Level; start: number }>();

  readonly stats = { samples: 0, batches: 0, duplicates: 0, checkpoints: 0, merges: 0, hotCompactions: 0 };

  constructor(options: StoreOptions) {
    this.dir = options.dir;
    this.runJob = options.runJob;
    this.now = options.now ?? Date.now;
    this.maxWalBytes = options.maxWalBytes ?? 512 * 1024 * 1024;
    this.maxNodes = options.maxNodes ?? 2_000_000;
    this.hotFiles = options.hotFiles ?? 16;
    this.hotQueries = options.hotQueries ?? 20;
    this.walEnabled = options.wal ?? true;
    this.lastCheckpointHour = windowStart("hour", this.now());

    mkdirSync(this.dir, { recursive: true });
    this.manifest = loadManifest(this.dir);
    this.indexSegments();
    this.nextSeq = this.manifest.nextSeq;
    this.deduper = this.manifest.dedupeFile
      ? Deduper.deserialize(readFileSync(join(this.dir, this.manifest.dedupeFile)))
      : new Deduper();
    this.recover();
    if (this.walEnabled) this.openWal();
  }

  // ---- Ingest -------------------------------------------------------------------------------

  /** All or nothing. Fully synchronous, so batches can't interleave. */
  ingest(body: Uint8Array, format: Format): { accepted: number; duplicate: boolean } {
    const now = this.now();
    const hash = Deduper.hash(body);
    if (this.deduper.has(hash, now)) {
      this.stats.duplicates++;
      return { accepted: 0, duplicate: true };
    }
    const batch = decodeBatch(body, format);
    if (this.frozen && (this.active.nodeCount >= 2 * this.maxNodes || (this.wal?.size ?? 0) >= 2 * this.maxWalBytes)) {
      throw new OverloadedError("checkpointing can't keep up; retry shortly");
    }
    this.wal?.append(body, format, hash, now);
    this.deduper.add(hash, now); // It's in the WAL now, so a retry must not add it again.
    try {
      this.active.apply(batch);
    } catch (err) {
      throw new InconsistentStateError("batch was logged but not fully applied", { cause: err });
    }
    this.stats.batches++;
    this.stats.samples += batch.values.length;
    return { accepted: batch.values.length, duplicate: false };
  }

  // ---- Queries ------------------------------------------------------------------------------

  aggregate(path: string, kind: Kind, level: Level, start: number): Aggregate {
    const [parent, name] = splitPath(path);
    const result = emptyAggregate();
    for (const table of this.tablesIn(level, start)) {
      const found = table.get(path, kind);
      if (found) mergeInto(result, found);
    }
    const segments = this.segmentsFor(level, start);
    this.recordReadCost(level, start, segments.length);
    for (const segment of segments) {
      const found = this.reader(segment.file).find(parent, name, kind);
      if (found) mergeInto(result, found);
    }
    return result;
  }

  /** Exact: sums every child of `folder` across all sources before ranking. "" is the namespace. */
  async top(folder: string, level: Level, start: number, n: number): Promise<TopEntry[]> {
    // Everything up to the first await is synchronous, so it sees one consistent snapshot.
    const sums = new Map<string, number>(); // Key: kind digit + name.
    const add = (name: string, kind: Kind, sum: number) => {
      const key = kind + name;
      sums.set(key, (sums.get(key) ?? 0) + sum);
    };
    for (const table of this.tablesIn(level, start)) table.forEachChildSum(folder, add);
    const segments = this.segmentsFor(level, start);
    this.recordReadCost(level, start, segments.length);
    const readers: SegmentReader[] = [];
    try {
      for (const segment of segments) readers.push(this.reader(segment.file).retain());
      let sliceStart = performance.now();
      for (const reader of readers) {
        for (const rows of reader.children(folder)) {
          for (const row of rows) add(row.name, row.kind, row.sum);
          if (performance.now() - sliceStart > QUERY_SLICE_MS) {
            await new Promise((resolve) => setImmediate(resolve)); // Let ingest run.
            sliceStart = performance.now();
          }
        }
      }
    } finally {
      for (const reader of readers) reader.release();
    }
    return selectTop(sums, n).map(([key, sum]) => {
      const name = key.slice(1);
      const type = Number(key[0]) === FOLDER ? "folder" : "metric";
      return { name, path: folder === "" ? name : `${folder}/${name}`, type, sum };
    });
  }

  private *tablesIn(level: Level, start: number): Generator<Memtable> {
    const end = windowEnd(level, start);
    for (const tables of [this.active, this.frozen?.tables]) {
      if (!tables) continue;
      for (const [hour, table] of tables.byHour) if (hour >= start && hour < end) yield table;
    }
  }

  /**
   * Files that together hold each of the window's samples exactly once: those at its own level,
   * plus lower-level files not rolled up yet. Late data needs no special case; it's just an
   * hour file that hasn't been rolled up.
   */
  private segmentsFor(level: Level, start: number): Segment[] {
    const found = [...(this.byWindow.get(windowKey(level, start)) ?? [])];
    const end = windowEnd(level, start);
    const addPending = (lower: Level, step: number) => {
      for (let t = start; t < end; t += step) {
        for (const s of this.byWindow.get(windowKey(lower, t)) ?? []) if (!s.rolledUp) found.push(s);
      }
    };
    if (level === "month") addPending("day", DAY_MS);
    if (level !== "hour") addPending("hour", HOUR_MS);
    return found;
  }

  private reader(file: string): SegmentReader {
    let reader = this.readers.get(file);
    if (reader) this.readers.delete(file); // Reinserted below, so Map order is least recently used first.
    else reader = new SegmentReader(join(this.dir, file));
    this.readers.set(file, reader);
    if (this.readers.size > MAX_OPEN_READERS) this.dropReader(this.readers.keys().next().value!);
    return reader;
  }

  private dropReader(file: string): void {
    this.readers.get(file)?.release();
    this.readers.delete(file);
  }

  // ---- Hot windows --------------------------------------------------------------------------

  /** Counts queries that had to merge many files, and flags the window once there are too many. */
  private recordReadCost(level: Level, start: number, files: number): void {
    if (files <= this.hotFiles) return;
    const now = this.now();
    if (now - this.slowSince >= HOT_PERIOD_MS) {
      this.slowQueries.clear();
      this.slowSince = now;
    }
    const key = windowKey(level, start);
    const count = (this.slowQueries.get(key) ?? 0) + 1;
    this.slowQueries.set(key, count);
    if (count >= this.hotQueries && !this.hot.has(key)) {
      this.hot.set(key, { level, start });
      this.stats.hotCompactions++;
      console.warn(
        `hot window: ${count} queries in a minute each read over ${this.hotFiles} files for the ${level} of `
        + `${new Date(start).toISOString()}; compacting in the background`,
      );
    }
  }

  // ---- Checkpoints --------------------------------------------------------------------------

  checkpointDue(): boolean {
    if (!this.walEnabled) return false;
    if (this.frozen) return true; // A previous attempt failed.
    if (this.active.byHour.size === 0) return false;
    return (this.wal?.size ?? 0) >= this.maxWalBytes
      || this.active.nodeCount >= this.maxNodes
      || windowStart("hour", this.now()) > this.lastCheckpointHour;
  }

  /**
   * Swaps in empty tables and a new WAL, then has the worker rebuild the old tables from the old
   * WAL and write them as segments. Safe to retry: nothing changes until the manifest commit.
   */
  async checkpoint(): Promise<void> {
    if (this.checkpointing || !this.walEnabled) return;
    if (!this.frozen && this.active.byHour.size === 0) return;
    this.checkpointing = true;
    try {
      const frozen = (this.frozen ??= this.freeze());
      const segments = await this.runJob({
        type: "checkpoint", dir: this.dir, seq: this.nextSeq++, walFiles: frozen.wals.map(walName),
      });
      const oldDedupe = this.manifest.dedupeFile;
      this.commit({
        walFloor: this.activeWals[0],
        dedupeFile: frozen.dedupeFile,
        segments: [...this.manifest.segments, ...segments],
      });
      this.frozen = undefined; // Same tick as the commit, so queries never see data twice.
      this.stats.checkpoints++;
      this.deleteFiles([...frozen.wals.map(walName), ...(oldDedupe ? [oldDedupe] : [])]);
    } finally {
      this.checkpointing = false;
    }
  }

  private freeze(): NonNullable<Store["frozen"]> {
    // Snapshot the hashes now: they must cover exactly the WAL files being retired.
    const dedupeFile = `dedupe-${this.nextSeq++}.bin`;
    writeFileAtomic(join(this.dir, dedupeFile), this.deduper.serialize());
    const wals = this.activeWals;
    const oldWal = this.wal!;
    this.activeWals = [];
    try {
      this.openWal();
    } catch (err) {
      this.activeWals = wals;
      throw err;
    }
    oldWal.close().catch((err) => console.error("WAL sync failed:", err));
    const tables = this.active;
    this.active = new HourTables();
    this.lastCheckpointHour = windowStart("hour", this.now());
    return { tables, wals, dedupeFile };
  }

  // ---- Compaction and rollups ---------------------------------------------------------------

  /** Runs merges until none are needed. */
  async maintain(): Promise<void> {
    if (this.maintaining) return;
    this.maintaining = true;
    try {
      for (let job = this.nextMerge(); job; job = this.nextMerge()) {
        const [output] = await this.runJob(job);
        const inputs = new Set(job.inputs);
        // Read the manifest after the await: a checkpoint may have committed meanwhile.
        const current = this.manifest.segments;
        if (job.level === job.inputLevel) {
          output.rolledUp = current.find((s) => inputs.has(s.file))!.rolledUp;
          this.commit({ segments: [...current.filter((s) => !inputs.has(s.file)), output] });
          this.deleteFiles(job.inputs);
        } else {
          this.commit({
            segments: [...current.map((s) => (inputs.has(s.file) ? { ...s, rolledUp: true } : s)), output],
          });
        }
        this.stats.merges++;
      }
      // Other windows keep their counts: this runs every second, but the threshold is per minute.
      for (const key of this.hot.keys()) this.slowQueries.delete(key);
      this.hot.clear();
    } finally {
      this.maintaining = false;
    }
  }

  private nextMerge(): (MergeJob & { inputLevel: Level }) | undefined {
    const plan = (inputs: Segment[], level: Level) => ({
      type: "merge" as const,
      dir: this.dir,
      seq: this.nextSeq++,
      inputs: inputs.map((s) => s.file),
      inputLevel: inputs[0].level,
      level,
      start: windowStart(level, inputs[0].start),
    });

    // 1. Compact files within a window.
    for (const segments of this.byWindow.values()) {
      const { level, start } = segments[0];
      for (const rolledUp of [false, true]) {
        const group = segments.filter((s) => s.rolledUp === rolledUp);
        const inputs = chooseMergeInputs(group, !rolledUp && this.isSettled(level, start));
        if (inputs) return plan(inputs, level);
      }
    }
    // 2. Roll settled hours up into days, then days into months.
    for (const [from, to] of [["hour", "day"], ["day", "month"]] as const) {
      const groups = new Map<number, Segment[]>();
      for (const s of this.manifest.segments) {
        if (s.level !== from || s.rolledUp) continue;
        const start = windowStart(to, s.start);
        if (!this.isSettled(to, start)) continue;
        const group = groups.get(start);
        if (group) group.push(s);
        else groups.set(start, [s]);
      }
      for (const group of groups.values()) return plan(group, to);
    }
    return undefined;
  }

  /** Closed windows are settled, and so is anything inside a hot window. */
  private isSettled(level: Level, start: number): boolean {
    const end = windowEnd(level, start);
    if (end + CLOSE_GRACE_MS <= this.now()) return true;
    for (const h of this.hot.values()) {
      if (start >= h.start && end <= windowEnd(h.level, h.start)) return true;
    }
    return false;
  }

  // ---- Files and recovery -------------------------------------------------------------------

  private commit(change: Partial<Manifest>): void {
    const next = { ...this.manifest, ...change, nextSeq: this.nextSeq };
    fsyncDirectory(this.dir); // New segment files must be durable before anything refers to them.
    saveManifest(this.dir, next);
    this.manifest = next;
    this.indexSegments();
  }

  private indexSegments(): void {
    this.byWindow = new Map();
    for (const segment of this.manifest.segments) {
      const key = windowKey(segment.level, segment.start);
      const group = this.byWindow.get(key);
      if (group) group.push(segment);
      else this.byWindow.set(key, [segment]);
    }
  }

  private openWal(): void {
    const seq = this.nextSeq++;
    this.wal = new WalWriter(join(this.dir, walName(seq)));
    fsyncDirectory(this.dir);
    this.activeWals.push(seq);
  }

  /** Deletes crash leftovers, then replays WAL files that aren't in segments yet. */
  private recover(): void {
    const live = new Set(this.manifest.segments.map((s) => s.file));
    if (this.manifest.dedupeFile) live.add(this.manifest.dedupeFile);
    const wals: number[] = [];
    for (const file of readdirSync(this.dir)) {
      const wal = /^wal-(\d+)\.log$/.exec(file);
      if (wal && Number(wal[1]) >= this.manifest.walFloor) wals.push(Number(wal[1]));
      else if (wal || (/\.(seg|bin|tmp)$/.test(file) && !live.has(file))) this.deleteFiles([file]);
    }
    wals.sort((a, b) => a - b);
    for (const seq of wals) {
      const ignored = replayWal(join(this.dir, walName(seq)), (batch, hash, receivedAt) => {
        this.active.apply(batch);
        this.deduper.add(hash, receivedAt);
      });
      if (ignored > 0) console.warn(`${walName(seq)}: ignored ${ignored} bytes after the last intact record`);
      this.nextSeq = Math.max(this.nextSeq, seq + 1);
    }
    this.activeWals = wals;
  }

  private deleteFiles(files: string[]): void {
    for (const file of files) {
      this.dropReader(file);
      try {
        unlinkSync(join(this.dir, file));
      } catch (err) {
        console.warn(`could not delete ${file}; it will be removed at the next start:`, err);
      }
    }
  }

  async sync(): Promise<void> {
    await this.wal?.sync();
  }

  async close(): Promise<void> {
    await this.wal?.close();
    for (const file of [...this.readers.keys()]) this.dropReader(file);
  }

  status() {
    const levels = { hour: { files: 0, rows: 0, bytes: 0 }, day: { files: 0, rows: 0, bytes: 0 }, month: { files: 0, rows: 0, bytes: 0 } };
    for (const s of this.manifest.segments) {
      levels[s.level].files++;
      levels[s.level].rows += s.rows;
      levels[s.level].bytes += s.bytes;
    }
    return {
      ...this.stats,
      memoryNodes: this.active.nodeCount + (this.frozen?.tables.nodeCount ?? 0),
      walBytes: this.wal?.size ?? 0,
      checkpointing: this.checkpointing,
      segments: levels,
    };
  }
}

/**
 * Settled windows merge into one file and others merge the smallest once there are enough. Either
 * way a big file is left out while the rest are small, so late samples don't keep rewriting it.
 */
function chooseMergeInputs(group: Segment[], settled: boolean): Segment[] | undefined {
  if (group.length < 2) return undefined;
  const sorted = group.sort((a, b) => a.bytes - b.bytes);
  const worthRewritingLast = (files: Segment[]) => {
    const rest = files.slice(0, -1).reduce((total, s) => total + s.bytes, 0);
    return rest >= files[files.length - 1].bytes * MIN_MERGE_RATIO;
  };
  if (settled && worthRewritingLast(sorted)) return sorted;
  if (sorted.length < MERGE_FAN_IN) return undefined;
  const smallest = sorted.slice(0, MERGE_FAN_IN);
  return worthRewritingLast(smallest) ? smallest : smallest.slice(0, -1);
}

/** Highest sums first; ties break by name so results are stable. Keeps at most n entries. */
export function selectTop(sums: Map<string, number>, n: number): [key: string, sum: number][] {
  const before = (a: [string, number], b: [string, number]) =>
    a[1] !== b[1] ? a[1] > b[1] : a[0].slice(1) !== b[0].slice(1) ? a[0].slice(1) < b[0].slice(1) : a[0] < b[0];
  const top: [string, number][] = [];
  for (const entry of sums) {
    if (top.length === n && !before(entry, top[n - 1])) continue;
    let low = 0;
    let high = top.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (before(entry, top[mid])) high = mid;
      else low = mid + 1;
    }
    top.splice(low, 0, entry);
    if (top.length > n) top.pop();
  }
  return top;
}

