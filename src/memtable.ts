import { FOLDER, METRIC, type Aggregate, type Kind, type Row } from "./aggregate.ts";
import type { Batch } from "./batch.ts";
import { splitPath } from "./names.ts";
import { HOUR_MS, windowStart } from "./window.ts";

const ROOT = 0;
const NONE = -1;
const TABLE_OVERHEAD_NODES = 32; // Roughly what an empty table costs, so limits notice many small ones.

/**
 * Live aggregates for one hour, held as a tree. Every folder level is stored.
 * Nodes are integer ids into typed arrays, which avoids one JS object per metric.
 * Children form a linked list, so listing a folder costs O(children).
 */
export class Memtable {
  size = 1;
  private capacity = 8; // Small, because a backfill can open thousands of hours.
  private readonly paths: string[] = [""];
  private kinds = new Uint8Array(this.capacity);
  private parents = new Int32Array(this.capacity);
  private firstChild = new Int32Array(this.capacity).fill(NONE);
  private nextSibling = new Int32Array(this.capacity).fill(NONE);
  private mins = new Float64Array(this.capacity).fill(Infinity);
  private maxs = new Float64Array(this.capacity).fill(-Infinity);
  private sums = new Float64Array(this.capacity);
  private counts = new Float64Array(this.capacity);
  private readonly metricIds = new Map<string, number>();
  private readonly folderIds = new Map<string, number>([["", ROOT]]);

  constructor() {
    this.kinds[ROOT] = FOLDER;
    this.parents[ROOT] = NONE;
  }

  /** Merges an aggregate into a metric and each of its ancestor folders. */
  add(name: string, min: number, max: number, sum: number, count: number): void {
    let id = this.metricIds.get(name);
    if (id === undefined) id = this.createMetric(name);
    for (; id !== NONE; id = this.parents[id]) {
      if (min < this.mins[id]) this.mins[id] = min;
      if (max > this.maxs[id]) this.maxs[id] = max;
      this.sums[id] += sum;
      this.counts[id] += count;
    }
  }

  get(path: string, kind: Kind): Aggregate | undefined {
    const id = (kind === FOLDER ? this.folderIds : this.metricIds).get(path);
    return id === undefined ? undefined : this.aggregate(id);
  }

  forEachChildSum(folder: string, visit: (name: string, kind: Kind, sum: number) => void): void {
    const id = this.folderIds.get(folder);
    if (id === undefined) return;
    for (let c = this.firstChild[id]; c !== NONE; c = this.nextSibling[c]) {
      visit(splitPath(this.paths[c])[1], this.kinds[c] as Kind, this.sums[c]);
    }
  }

  /** All rows in file order: folders by path, then each folder's children by name. */
  *sortedRows(): Generator<Row> {
    for (const parent of [...this.folderIds.keys()].sort()) {
      const children: { name: string; id: number }[] = [];
      for (let c = this.firstChild[this.folderIds.get(parent)!]; c !== NONE; c = this.nextSibling[c]) {
        children.push({ name: splitPath(this.paths[c])[1], id: c });
      }
      children.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : this.kinds[a.id] - this.kinds[b.id]));
      for (const { name, id } of children) {
        yield { parent, name, kind: this.kinds[id] as Kind, ...this.aggregate(id) };
      }
    }
  }

  private aggregate(id: number): Aggregate {
    return { min: this.mins[id], max: this.maxs[id], sum: this.sums[id], count: this.counts[id] };
  }

  private createMetric(name: string): number {
    // Names can be slices of a whole request body. Copy, or one name would keep the body in memory.
    const path = Buffer.from(name).toString();
    const id = this.createNode(path, METRIC, this.folderId(splitPath(path)[0]));
    this.metricIds.set(path, id);
    return id;
  }

  private folderId(path: string): number {
    const existing = this.folderIds.get(path);
    if (existing !== undefined) return existing;
    const id = this.createNode(path, FOLDER, this.folderId(splitPath(path)[0]));
    this.folderIds.set(path, id);
    return id;
  }

  private createNode(path: string, kind: Kind, parent: number): number {
    if (this.size === this.capacity) this.grow();
    const id = this.size++;
    this.paths.push(path);
    this.kinds[id] = kind;
    this.parents[id] = parent;
    this.nextSibling[id] = this.firstChild[parent];
    this.firstChild[parent] = id;
    return id;
  }

  private grow(): void {
    const old = this.capacity;
    this.capacity *= 2;
    const enlarge = <T extends Uint8Array | Int32Array | Float64Array>(from: T, fill: number): T => {
      const to = new (from.constructor as new (n: number) => T)(this.capacity);
      to.set(from);
      if (fill !== 0) to.fill(fill, old);
      return to;
    };
    this.kinds = enlarge(this.kinds, 0);
    this.parents = enlarge(this.parents, 0);
    this.firstChild = enlarge(this.firstChild, NONE);
    this.nextSibling = enlarge(this.nextSibling, NONE);
    this.mins = enlarge(this.mins, Infinity);
    this.maxs = enlarge(this.maxs, -Infinity);
    this.sums = enlarge(this.sums, 0);
    this.counts = enlarge(this.counts, 0);
  }
}

/** Memtables by hour start. Late samples simply land in an older hour's table. */
export class HourTables {
  readonly byHour = new Map<number, Memtable>();

  get nodeCount(): number {
    let n = 0;
    for (const table of this.byHour.values()) n += table.size + TABLE_OVERHEAD_NODES;
    return n;
  }

  /**
   * Combines samples per name first, then applies each combined aggregate to the tree.
   * Folder updates therefore scale with distinct names per batch, not with samples.
   */
  apply(batch: Batch): void {
    const { names, nameIndex, timestamps, values } = batch;
    const pending: (Aggregate | undefined)[] = new Array(names.length).fill(undefined);
    let touched: number[] = [];
    let hour = NaN;

    const flush = () => {
      if (touched.length === 0) return;
      let table = this.byHour.get(hour);
      if (!table) this.byHour.set(hour, (table = new Memtable()));
      for (const i of touched) {
        const a = pending[i]!;
        table.add(names[i], a.min, a.max, a.sum, a.count);
        pending[i] = undefined;
      }
      touched = [];
    };

    for (let s = 0; s < values.length; s++) {
      const ts = timestamps[s];
      if (!(ts >= hour && ts < hour + HOUR_MS)) {
        flush();
        hour = windowStart("hour", ts);
      }
      const i = nameIndex[s];
      const value = values[s];
      const current = pending[i];
      if (current === undefined) {
        pending[i] = { min: value, max: value, sum: value, count: 1 };
        touched.push(i);
      } else {
        if (value < current.min) current.min = value;
        if (value > current.max) current.max = value;
        current.sum += value;
        current.count++;
      }
    }
    flush();
  }
}

