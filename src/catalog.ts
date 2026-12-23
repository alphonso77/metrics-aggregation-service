import { mkdirSync, readdirSync, statSync, unlinkSync } from "node:fs";
import { join } from "node:path";
import { fsyncDirectory } from "./files.ts";
import { isManagedName, MANIFEST_NAME, walSeq } from "./layout.ts";
import { loadManifest, saveManifest, VERSION, type Manifest, type Segment } from "./manifest.ts";
import { SegmentReader } from "./segment.ts";
import { LEVELS, levelsBelow, windowEnd, windowKey, type Level } from "./window.ts";

const MAX_OPEN_READERS = 128;

/** The files in the data directory: which are live, which windows they cover, and open readers. */
export class SegmentCatalog {
  private manifest: Manifest;
  private nextSeq: number;
  private byWindow = new Map<string, Segment[]>();
  private readonly readers = new Map<string, SegmentReader>();

  constructor(private readonly dir: string) {
    mkdirSync(dir, { recursive: true });
    this.manifest = loadManifest(dir);
    this.checkListedFiles();
    this.nextSeq = this.manifest.nextSeq;
    this.indexSegments();
  }

  get segments(): readonly Segment[] {
    return this.manifest.segments;
  }

  /** Live segments grouped by window. */
  get windows(): ReadonlyMap<string, readonly Segment[]> {
    return this.byWindow;
  }

  get dedupeFile(): string | null {
    return this.manifest.dedupeFile;
  }

  allocateSeq(): number {
    return this.nextSeq++;
  }

  /** Deletes crash leftovers. Returns the WAL files that aren't in segments yet, oldest first. */
  recover(): number[] {
    const live = new Set(this.manifest.segments.map((s) => s.file));
    if (this.manifest.dedupeFile) live.add(this.manifest.dedupeFile);
    const wals: number[] = [];
    for (const file of readdirSync(this.dir)) {
      const seq = walSeq(file);
      const pending = seq !== undefined && seq >= this.manifest.walFloor;
      if (pending) this.nextSeq = Math.max(this.nextSeq, seq + 1);
      // An empty WAL is a start that took no writes. Kept, every such start would add one more to replay.
      if (pending && statSync(join(this.dir, file)).size > 0) wals.push(seq);
      else if (seq !== undefined || (isManagedName(file) && !live.has(file))) this.deleteFiles([file]);
    }
    return wals.sort((a, b) => a - b);
  }

  /** Atomic: after a crash, either all of the change is visible or none of it. */
  commit(change: Partial<Pick<Manifest, "walFloor" | "dedupeFile" | "segments">>): void {
    // This server's version, not the loaded one: an older server must refuse what is written from here on.
    const next = { ...this.manifest, ...change, version: VERSION, nextSeq: this.nextSeq };
    fsyncDirectory(this.dir); // New segment files must be durable before anything refers to them.
    saveManifest(this.dir, next);
    this.manifest = next;
    this.indexSegments();
  }

  /**
   * Files that together hold each of the window's samples exactly once: those at its own level,
   * plus lower-level files not rolled up yet. Late data needs no special case; it's just an
   * hour file that hasn't been rolled up.
   */
  segmentsFor(level: Level, start: number): Segment[] {
    const found = [...(this.byWindow.get(windowKey(level, start)) ?? [])];
    const end = windowEnd(level, start);
    for (const lower of levelsBelow(level)) {
      for (let t = start; t < end; t = windowEnd(lower, t)) {
        for (const s of this.byWindow.get(windowKey(lower, t)) ?? []) if (!s.rolledUp) found.push(s);
      }
    }
    return found;
  }

  /** Stays open only until evicted. Callers that await while using it must retain it. */
  reader(file: string): SegmentReader {
    let reader = this.readers.get(file);
    if (reader) this.readers.delete(file); // Reinserted below, so Map order is least recently used first.
    else reader = new SegmentReader(join(this.dir, file));
    this.readers.set(file, reader);
    if (this.readers.size > MAX_OPEN_READERS) this.dropReader(this.readers.keys().next().value!);
    return reader;
  }

  deleteFiles(files: string[]): void {
    for (const file of files) {
      this.dropReader(file);
      try {
        unlinkSync(join(this.dir, file));
      } catch (err) {
        console.warn(`could not delete ${file}; it will be removed at the next start:`, err);
      }
    }
  }

  totals(): Record<Level, { files: number; rows: number; bytes: number }> {
    const zero = () => ({ files: 0, rows: 0, bytes: 0 });
    const totals = Object.fromEntries(LEVELS.map((level) => [level, zero()])) as Record<Level, ReturnType<typeof zero>>;
    for (const s of this.manifest.segments) {
      const total = totals[s.level];
      total.files++;
      total.rows += s.rows;
      total.bytes += s.bytes;
    }
    return totals;
  }

  close(): void {
    for (const file of [...this.readers.keys()]) this.dropReader(file);
  }

  /**
   * Refuses to start if a listed file is missing or cut short. Carrying on would fail every query
   * and merge that needs the file, forever, and nothing here can rebuild it.
   */
  private checkListedFiles(): void {
    const size = (file: string) => statSync(join(this.dir, file), { throwIfNoEntry: false })?.size;
    const refuse = (file: string, problem: string) => new Error(
      `${join(this.dir, file)} ${problem}, but ${MANIFEST_NAME} lists it; restore it from a backup`,
    );
    for (const { file, bytes } of this.manifest.segments) {
      const found = size(file);
      if (found === undefined) throw refuse(file, "is missing");
      if (found !== bytes) throw refuse(file, `is ${found} bytes instead of ${bytes}`);
    }
    const { dedupeFile } = this.manifest;
    if (dedupeFile && size(dedupeFile) === undefined) throw refuse(dedupeFile, "is missing");
  }

  private dropReader(file: string): void {
    this.readers.get(file)?.release();
    this.readers.delete(file);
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
}
