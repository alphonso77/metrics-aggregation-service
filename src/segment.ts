import { closeSync, fstatSync, fsyncSync, openSync } from "node:fs";
import { compareKeys, mergeInto, type Aggregate, type Kind, type Row } from "./aggregate.ts";
import { readFully, writeFully } from "./files.ts";

/**
 * Immutable sorted file: ~16 KB blocks, then a JSON index with each block's first key, then a footer.
 * Row: flags, [parent], shared-prefix length + name suffix, then [count, min, max, sum] or one value.
 */
const BLOCK_BYTES = 16 * 1024;
const MAX_ROW_BYTES = 8 * 1024; // Names are at most 1024 characters, so a row is well under this.
const CHUNK_BYTES = 1024 * 1024;
const FOOTER_BYTES = 16;
const MAGIC = 0x3147_4553; // "SEG1"

const KIND = 1; // Same bit as FOLDER.
const SAME_PARENT = 2;
const SINGLE = 4; // One sample, so min = max = sum.
const FLOAT32 = 8; // Every number survives a round trip through 4 bytes.

type IndexEntry = [offset: number, parent: string, name: string, kind: Kind];

export class SegmentWriter {
  rows = 0;
  bytes = 0;
  private readonly fd: number;
  private readonly buffer = new Uint8Array(CHUNK_BYTES + BLOCK_BYTES + MAX_ROW_BYTES);
  private readonly view = new DataView(this.buffer.buffer);
  private readonly encoder = new TextEncoder();
  private at = 0;
  private blockStart = 0;
  private readonly index: IndexEntry[] = [];
  private parent: string | undefined;
  private name = new Uint8Array(4096);
  private previousName = new Uint8Array(4096);
  private previousLength = 0;

  constructor(path: string) {
    this.fd = openSync(path, "w");
  }

  add(row: Row): void {
    if (this.index.length === 0 || this.at - this.blockStart >= BLOCK_BYTES) this.startBlock(row);
    const sameParent = row.parent === this.parent;
    const single = row.count === 1;
    const f32 = Math.fround(row.sum) === row.sum
      && (single || (Math.fround(row.min) === row.min && Math.fround(row.max) === row.max));
    this.buffer[this.at++] =
      row.kind | (sameParent ? SAME_PARENT : 0) | (single ? SINGLE : 0) | (f32 ? FLOAT32 : 0);

    if (!sameParent) {
      const length = this.encoder.encodeInto(row.parent, this.name).written;
      this.varint(length);
      this.buffer.set(this.name.subarray(0, length), this.at);
      this.at += length;
      this.parent = row.parent;
      this.previousLength = 0;
    }
    const length = this.encoder.encodeInto(row.name, this.name).written;
    let shared = 0;
    const limit = Math.min(length, this.previousLength);
    while (shared < limit && this.name[shared] === this.previousName[shared]) shared++;
    this.varint(shared);
    this.varint(length - shared);
    this.buffer.set(this.name.subarray(shared, length), this.at);
    this.at += length - shared;
    [this.name, this.previousName] = [this.previousName, this.name];
    this.previousLength = length;

    if (!single) {
      this.varint(row.count);
      this.float(row.min, f32);
      this.float(row.max, f32);
    }
    this.float(row.sum, f32);
    this.rows++;
  }

  finish(): void {
    this.flush();
    const index = this.encoder.encode(JSON.stringify(this.index));
    const footer = new DataView(new ArrayBuffer(FOOTER_BYTES));
    footer.setFloat64(0, this.bytes, true);
    footer.setUint32(8, index.length, true);
    footer.setUint32(12, MAGIC, true);
    writeFully(this.fd, index, this.bytes);
    writeFully(this.fd, new Uint8Array(footer.buffer), this.bytes + index.length);
    this.bytes += index.length + FOOTER_BYTES;
    fsyncSync(this.fd);
  }

  close(): void {
    closeSync(this.fd);
  }

  /** Each block decodes on its own, so it restates its parent and shares no prefix. */
  private startBlock(row: Row): void {
    if (this.at >= CHUNK_BYTES) this.flush();
    this.blockStart = this.at;
    this.index.push([this.bytes + this.at, row.parent, row.name, row.kind]);
    this.parent = undefined;
  }

  private flush(): void {
    writeFully(this.fd, this.buffer.subarray(0, this.at), this.bytes);
    this.bytes += this.at;
    this.at = 0;
  }

  private varint(value: number): void {
    // Division, not shifts: counts can exceed 32 bits.
    while (value >= 128) {
      this.buffer[this.at++] = (value % 128) | 128;
      value = Math.floor(value / 128);
    }
    this.buffer[this.at++] = value;
  }

  private float(value: number, f32: boolean): void {
    if (f32) this.view.setFloat32(this.at, value, true);
    else this.view.setFloat64(this.at, value, true);
    this.at += f32 ? 4 : 8;
  }
}

export class SegmentReader {
  private readonly fd: number;
  private readonly index: IndexEntry[];
  private readonly dataEnd: number;
  private users = 1;

  constructor(path: string) {
    this.fd = openSync(path, "r");
    try {
      const size = fstatSync(this.fd).size;
      const footer = new DataView(readFully(this.fd, FOOTER_BYTES, size - FOOTER_BYTES).buffer);
      if (footer.getUint32(12, true) !== MAGIC) throw new Error(`corrupt segment ${path}`);
      this.dataEnd = footer.getFloat64(0, true);
      const bytes = readFully(this.fd, footer.getUint32(8, true), this.dataEnd);
      this.index = JSON.parse(new TextDecoder().decode(bytes));
    } catch (err) {
      closeSync(this.fd);
      throw err;
    }
  }

  /** The file closes when its last user releases it, so eviction can't break a running query. */
  retain(): this {
    this.users++;
    return this;
  }

  release(): void {
    if (--this.users === 0) closeSync(this.fd);
  }

  find(parent: string, name: string, kind: Kind): Aggregate | undefined {
    const block = this.blockFor(parent, name, kind);
    if (block < 0) return undefined;
    return this.readBlock(block).find((r) => r.kind === kind && r.name === name && r.parent === parent);
  }

  /** A folder's direct children, one block at a time so the caller can yield between blocks. */
  *children(parent: string): Generator<Row[]> {
    for (let b = Math.max(0, this.blockFor(parent, "", 0)); b < this.index.length; b++) {
      if (this.index[b][1] > parent) return;
      yield this.readBlock(b).filter((r) => r.parent === parent);
    }
  }

  *rows(): Generator<Row> {
    for (let b = 0; b < this.index.length; b++) yield* this.readBlock(b);
  }

  /** Last block whose first key is <= the key, or -1. */
  private blockFor(parent: string, name: string, kind: Kind): number {
    let low = 0;
    let high = this.index.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      const [, p, n, k] = this.index[mid];
      if (compareKeys(p, n, k, parent, name, kind) <= 0) low = mid + 1;
      else high = mid;
    }
    return low - 1;
  }

  private readBlock(block: number): Row[] {
    const start = this.index[block][0];
    const end = block + 1 < this.index.length ? this.index[block + 1][0] : this.dataEnd;
    const bytes = Buffer.from(readFully(this.fd, end - start, start).buffer);
    let at = 0;
    const varint = () => {
      let value = 0;
      let scale = 1;
      let byte: number;
      do {
        byte = bytes[at++];
        value += (byte & 127) * scale;
        scale *= 128;
      } while (byte & 128);
      return value;
    };
    const float = (f32: boolean) => {
      const value = f32 ? bytes.readFloatLE(at) : bytes.readDoubleLE(at);
      at += f32 ? 4 : 8;
      return value;
    };

    const rows: Row[] = [];
    const nameBytes = Buffer.alloc(4096);
    let parent = "";
    while (at < bytes.length) {
      const flags = bytes[at++];
      if (!(flags & SAME_PARENT)) {
        const length = varint();
        parent = bytes.toString("utf8", at, at + length);
        at += length;
      }
      const shared = varint();
      const suffix = varint();
      bytes.copy(nameBytes, shared, at, at + suffix);
      at += suffix;
      const name = nameBytes.toString("utf8", 0, shared + suffix);
      const f32 = (flags & FLOAT32) !== 0;
      const kind = (flags & KIND) as Kind;
      if (flags & SINGLE) {
        const value = float(f32);
        rows.push({ parent, name, kind, min: value, max: value, sum: value, count: 1 });
      } else {
        const count = varint();
        const min = float(f32);
        const max = float(f32);
        rows.push({ parent, name, kind, min, max, sum: float(f32), count });
      }
    }
    return rows;
  }
}

const compareRows = (a: Row, b: Row) => compareKeys(a.parent, a.name, a.kind, b.parent, b.name, b.kind);

/** K-way merge with a binary heap: O(rows * log inputs) time, one block per input in memory. */
export function* mergeSorted(inputs: Iterator<Row>[]): Generator<Row> {
  const heap: { row: Row; input: Iterator<Row> }[] = [];
  const less = (a: number, b: number) => compareRows(heap[a].row, heap[b].row) < 0;
  const siftDown = (i: number) => {
    for (;;) {
      let smallest = i;
      for (const child of [2 * i + 1, 2 * i + 2]) {
        if (child < heap.length && less(child, smallest)) smallest = child;
      }
      if (smallest === i) return;
      [heap[i], heap[smallest]] = [heap[smallest], heap[i]];
      i = smallest;
    }
  };
  for (const input of inputs) {
    const next = input.next();
    if (!next.done) heap.push({ row: next.value, input });
  }
  for (let i = (heap.length >> 1) - 1; i >= 0; i--) siftDown(i);

  let current: Row | undefined;
  while (heap.length > 0) {
    const { row, input } = heap[0];
    const next = input.next();
    if (next.done) {
      const last = heap.pop()!;
      if (heap.length > 0) heap[0] = last;
    } else {
      heap[0].row = next.value;
    }
    siftDown(0);
    if (current && compareRows(current, row) === 0) {
      mergeInto(current, row);
    } else {
      if (current) yield current;
      current = row;
    }
  }
  if (current) yield current;
}
