import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { emptyAggregate, mergeInto, type Aggregate, type Kind } from "./aggregate.ts";
import { decodeBatch, validateBatch, type Format } from "./batch.ts";
import { SegmentCatalog } from "./catalog.ts";
import { applyMerge, isClosed, planMerge, type Merge } from "./compaction.ts";
import { Deduper } from "./dedupe.ts";
import { fsyncDirectory, writeFileAtomic } from "./files.ts";
import { HotWindows } from "./hot-windows.ts";
import { writeHourSegments, type JobResult, type JobRunner } from "./jobs.ts";
import { dedupeName, walName } from "./layout.ts";
import type { Segment } from "./manifest.ts";
import { HourTables, type Memtable } from "./memtable.ts";
import { splitPath } from "./names.ts";
import type { SegmentReader } from "./segment.ts";
import { ChildSums, type TopEntry } from "./top.ts";
import { replayWal, WalWriter } from "./wal.ts";
import { windowEnd, windowStart, type Level } from "./window.ts";

export interface StoreOptions {
  dir: string;
  runJob: JobRunner;
  now?: () => number;
  /** Checkpoint when the WAL or the in-memory tables reach these sizes. */
  maxWalBytes?: number;
  maxNodes?: number;
  /** Each of the two retry-check hash sets rotates early once it holds this many hashes. */
  maxDedupeHashes?: number;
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

/** Tables being written to segments, with the files that make them recoverable until then. */
interface Frozen {
  tables: HourTables;
  wals: number[];
  /** The bytes of intact records in each of `wals`: what replaying them must read to rebuild `tables`. */
  walBytes: number[];
  dedupeFile: string;
  /** Set once they are written. From then on a retry only has the manifest commit left to do. */
  segments?: Segment[];
}

const QUERY_SLICE_MS = 5;

/**
 * Coordinates ingest, queries, checkpoints and merges over the in-memory tables and the catalog.
 * Everything runs on one thread, so state only changes under a caller across an await.
 */
export class Store {
  private readonly dir: string;
  private readonly runJob: JobRunner;
  private readonly now: () => number;
  private readonly maxWalBytes: number;
  private readonly maxNodes: number;
  private readonly walEnabled: boolean;

  private readonly catalog: SegmentCatalog;
  private readonly hotWindows: HotWindows;

  private active = new HourTables();
  /** The files holding everything in `active`. More than one after a restart. */
  private activeWals: number[] = [];
  /** For each of them replayed at startup, the bytes of intact records in it, and their total. */
  private readonly replayedBytes = new Map<number, number>();
  private replayedTotal = 0;
  private wal: WalWriter | undefined;
  private readonly deduper: Deduper;
  /** Still queried until its segments are committed. */
  private frozen: Frozen | undefined;
  /** A merge whose output is written but not committed yet, because the manifest commit failed. */
  private pendingMerge: { merge: Merge; output: Segment } | undefined;

  private checkpointing = false;
  /** The last attempt threw, whether or not it got as far as freezing the tables. */
  private checkpointFailed = false;
  private maintaining = false;
  /** Set by close(). A job still running then must change nothing: the directory may have a new owner. */
  private closed = false;
  private lastCheckpointHour: number;

  readonly stats = {
    samples: 0, batches: 0, duplicates: 0, checkpoints: 0, merges: 0, hotCompactions: 0, earlyRotations: 0,
  };

  constructor(options: StoreOptions) {
    this.dir = options.dir;
    this.runJob = options.runJob;
    this.now = options.now ?? Date.now;
    this.maxWalBytes = options.maxWalBytes ?? 512 * 1024 * 1024;
    this.maxNodes = options.maxNodes ?? 2_000_000;
    this.walEnabled = options.wal ?? true;
    this.hotWindows = new HotWindows(options.hotFiles ?? 16, options.hotQueries ?? 20);
    this.lastCheckpointHour = windowStart("hour", this.now());

    this.catalog = new SegmentCatalog(this.dir);
    const { dedupeFile } = this.catalog;
    this.deduper = dedupeFile
      ? Deduper.deserialize(readFileSync(join(this.dir, dedupeFile)), options.maxDedupeHashes)
      : new Deduper(options.maxDedupeHashes);
    this.activeWals = this.catalog.recover();
    for (const seq of this.activeWals) this.replay(seq);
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
    validateBatch(batch);
    if (this.isOverloaded()) throw new OverloadedError("checkpointing can't keep up; retry shortly");
    // Before the batch is logged: an error after that would leave it counted but answered as failed.
    if (this.deduper.makeRoom(now)) this.stats.earlyRotations++;
    this.wal?.append(body, format, hash, now);
    this.deduper.add(hash); // It's in the WAL now, so a retry must not add it again. This can't fail.
    try {
      this.active.apply(batch);
    } catch (err) {
      throw new InconsistentStateError("batch was logged but not fully applied", { cause: err });
    }
    this.stats.batches++;
    this.stats.samples += batch.values.length;
    return { accepted: batch.values.length, duplicate: false };
  }

  /** A checkpoint is still running and the tables that replaced its own are already twice the limit. */
  private isOverloaded(): boolean {
    // Or the last attempt failed, perhaps before it could swap the tables, and they are twice the
    // limit. With neither, a burst between two checkpoints is let through.
    if (!this.frozen && !this.checkpointFailed) return false;
    return this.active.nodeCount >= 2 * this.maxNodes || this.walBytes >= 2 * this.maxWalBytes;
  }

  // ---- Queries ------------------------------------------------------------------------------

  aggregate(path: string, kind: Kind, level: Level, start: number): Aggregate {
    const [parent, name] = splitPath(path);
    const result = emptyAggregate();
    for (const table of this.tablesIn(level, start)) {
      const found = table.get(path, kind);
      if (found) mergeInto(result, found);
    }
    for (const file of this.filesToRead(level, start)) {
      const found = this.catalog.reader(file).find(parent, name, kind);
      if (found) mergeInto(result, found);
    }
    return result;
  }

  /** Exact: sums every child of `folder` across all sources before ranking. "" is the namespace. */
  async top(folder: string, level: Level, start: number, n: number): Promise<TopEntry[]> {
    // Everything up to the first await is synchronous, so it sees one consistent snapshot.
    const sums = new ChildSums(folder);
    for (const table of this.tablesIn(level, start)) {
      table.forEachChildSum(folder, (name, kind, sum) => sums.add(name, kind, sum));
    }
    const readers: SegmentReader[] = [];
    try {
      for (const file of this.filesToRead(level, start)) readers.push(this.catalog.reader(file).retain());
      let sliceStart = performance.now();
      for (const reader of readers) {
        for (const rows of reader.children(folder)) {
          for (const row of rows) sums.add(row.name, row.kind, row.sum);
          if (performance.now() - sliceStart > QUERY_SLICE_MS) {
            await new Promise((resolve) => setImmediate(resolve)); // Let ingest run.
            sliceStart = performance.now();
          }
        }
      }
    } finally {
      for (const reader of readers) reader.release();
    }
    return sums.top(n);
  }

  private *tablesIn(level: Level, start: number): Generator<Memtable> {
    const end = windowEnd(level, start);
    for (const tables of [this.active, this.frozen?.tables]) {
      if (!tables) continue;
      for (const [hour, table] of tables.byHour) if (hour >= start && hour < end) yield table;
    }
  }

  /** The segment files a query needs. Also records how many, to spot windows worth compacting. */
  private filesToRead(level: Level, start: number): string[] {
    const files = this.catalog.segmentsFor(level, start).map((s) => s.file);
    if (this.hotWindows.record(level, start, files.length, this.now())) this.stats.hotCompactions++;
    return files;
  }

  // ---- Checkpoints --------------------------------------------------------------------------

  checkpointDue(): boolean {
    if (!this.walEnabled) return false;
    if (this.frozen) return true; // A previous attempt failed.
    if (this.active.byHour.size === 0) return false;
    return this.walBytes >= this.maxWalBytes
      || this.active.nodeCount >= this.maxNodes
      || windowStart("hour", this.now()) > this.lastCheckpointHour;
  }

  /**
   * Swaps in empty tables and a new WAL, then has the worker rebuild the old tables from the old
   * WAL and write them as segments. Safe to retry: nothing changes until the manifest commit,
   * and a retry redoes only the steps that haven't succeeded.
   */
  async checkpoint(): Promise<void> {
    if (this.checkpointing || !this.walEnabled || this.closed) return;
    if (!this.frozen && this.active.byHour.size === 0) return;
    this.checkpointing = true;
    try {
      const frozen = (this.frozen ??= this.freeze());
      const walFiles = frozen.wals.map(walName);
      if (!frozen.segments) {
        const result = await this.runJob({
          type: "checkpoint", dir: this.dir, seq: this.catalog.allocateSeq(), walFiles,
        });
        if (this.closed) return;
        frozen.segments = this.segmentsMatching(frozen, result);
      }
      const oldDedupe = this.catalog.dedupeFile;
      // If this throws, the segments are kept for the retry and not deleted: the failure may have
      // come after the new manifest replaced the old one on disk, and then it lists them.
      this.catalog.commit({
        walFloor: this.activeWals[0],
        dedupeFile: frozen.dedupeFile,
        segments: [...this.catalog.segments, ...frozen.segments],
      });
      this.frozen = undefined; // Same tick as the commit, so queries never see data twice.
      this.checkpointFailed = false;
      this.stats.checkpoints++;
      this.catalog.deleteFiles(oldDedupe ? [...walFiles, oldDedupe] : walFiles);
    } catch (err) {
      this.checkpointFailed = true;
      throw err;
    } finally {
      this.checkpointing = false;
    }
  }

  /**
   * The job's segments, if it rebuilt the frozen tables in full. It reads the WAL files, and if
   * one was damaged since it was written the job stops there, so its segments lack samples that
   * were acknowledged. Memory has them all, so the segments are then written from it instead.
   * That blocks ingest, which is acceptable for something this rare. Bytes are compared and not
   * rows, because the missing batches may only have added to rows that exist.
   */
  private segmentsMatching(frozen: Frozen, { segments, replayedBytes }: JobResult): Segment[] {
    const damaged = frozen.wals.flatMap((seq, i) => (replayedBytes[i] === frozen.walBytes[i] ? []
      : [`${walName(seq)} (${replayedBytes[i]} of its ${frozen.walBytes[i]} bytes could be read back)`]));
    if (damaged.length === 0) return segments;
    console.error(`damaged since it was written: ${damaged.join(", ")}. Writing this checkpoint from memory instead`);
    this.catalog.deleteFiles(segments.map((s) => s.file)); // Never committed, so nothing lists them.
    return writeHourSegments(this.dir, this.catalog.allocateSeq(), frozen.tables);
  }

  private freeze(): Frozen {
    // Snapshot the hashes now: they must cover exactly the WAL files being retired.
    const dedupeFile = dedupeName(this.catalog.allocateSeq());
    const oldWal = this.wal!;
    const walBytes = this.activeWals.map((seq) => this.replayedBytes.get(seq) ?? oldWal.size);
    const frozen = { tables: this.active, wals: this.activeWals, walBytes, dedupeFile };
    try {
      writeFileAtomic(join(this.dir, dedupeFile), this.deduper.serialize());
      this.openWal(); // Last step that can fail. If it does, the old tables and WAL stay in use.
    } catch (err) {
      // The retry writes a new snapshot, so this one would be left until the next start.
      if (existsSync(join(this.dir, dedupeFile))) this.catalog.deleteFiles([dedupeFile]);
      throw err;
    }
    oldWal.close().catch((err) => console.error("WAL sync failed:", err));
    this.active = new HourTables();
    this.activeWals = this.activeWals.slice(-1); // Just the one opened above.
    this.replayedBytes.clear();
    this.replayedTotal = 0;
    this.lastCheckpointHour = windowStart("hour", this.now());
    return frozen;
  }

  // ---- Compaction and rollups ---------------------------------------------------------------

  /** Runs merges until none are needed, starting with one whose commit failed last time. */
  async maintain(): Promise<void> {
    if (this.maintaining || this.closed) return;
    this.maintaining = true;
    try {
      const isSettled = (level: Level, start: number) =>
        isClosed(level, start, this.now()) || this.hotWindows.contains(level, start);
      for (;;) {
        if (!this.pendingMerge) {
          const merge = planMerge(this.catalog.windows, isSettled);
          if (!merge) break;
          const { segments: [output] } = await this.runJob({
            type: "merge",
            dir: this.dir,
            seq: this.catalog.allocateSeq(),
            inputs: merge.inputs.map((s) => s.file),
            level: merge.level,
            start: merge.start,
          });
          if (this.closed) return;
          this.pendingMerge = { merge, output };
        }
        // Its inputs are all still live: only merges remove segments, and none runs before this
        // one is committed. Checkpoints may have added some, which applyMerge keeps.
        const { merge, output } = this.pendingMerge;
        const { segments, obsolete } = applyMerge(this.catalog.segments, merge, output);
        this.catalog.commit({ segments }); // If this throws, the output is kept, as in checkpoint().
        this.pendingMerge = undefined;
        this.catalog.deleteFiles(obsolete);
        this.stats.merges++;
      }
      this.hotWindows.clearHot((level, start) => this.catalog.segmentsFor(level, start).length);
    } finally {
      this.maintaining = false;
    }
  }

  // ---- WAL and lifecycle --------------------------------------------------------------------

  /** Log not yet in segments: what the open WAL holds, plus what a restart replayed from older ones. */
  private get walBytes(): number {
    return this.replayedTotal + (this.wal?.size ?? 0);
  }

  /** Changes nothing unless it succeeds: samples in a WAL that isn't tracked would be lost. */
  private openWal(): void {
    const seq = this.catalog.allocateSeq();
    const wal = new WalWriter(join(this.dir, walName(seq)));
    try {
      fsyncDirectory(this.dir);
    } catch (err) {
      wal.close().catch(() => {}); // It's empty.
      this.catalog.deleteFiles([walName(seq)]);
      throw err;
    }
    this.wal = wal;
    this.activeWals = [...this.activeWals, seq];
  }

  private replay(seq: number): void {
    const file = walName(seq);
    const { replayed, ignored } = replayWal(join(this.dir, file), (batch, hash, receivedAt) => {
      this.active.apply(batch);
      if (this.deduper.makeRoom(receivedAt)) this.stats.earlyRotations++;
      this.deduper.add(hash);
    });
    if (ignored > 0) console.warn(`${file}: ignored ${ignored} bytes after the last intact record`);
    this.replayedBytes.set(seq, replayed);
    this.replayedTotal += replayed;
  }

  async sync(): Promise<void> {
    await this.wal?.sync();
  }

  /** Doesn't wait for a running checkpoint or merge; it is abandoned, as if the process had stopped. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.wal?.close();
    this.catalog.close();
  }

  status() {
    return {
      ...this.stats,
      memoryNodes: this.active.nodeCount + (this.frozen?.tables.nodeCount ?? 0),
      walBytes: this.walBytes,
      checkpointing: this.checkpointing,
      segments: this.catalog.totals(),
    };
  }
}
