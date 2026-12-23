import { close, closeSync, fstatSync, fsync, openSync } from "node:fs";
import { Deduper } from "./dedupe.ts";
import { decodeBatch, type Batch, type Format } from "./batch.ts";
import { readFully, writeFully } from "./files.ts";

/**
 * Record: u32 body length, u32 format, u64 payload hash, f64 received-at, then the raw body.
 * The hash is both the retry fingerprint and the checksum that detects a torn write.
 */
const HEADER_BYTES = 24;

export class WalWriter {
  size = 0;
  private fd: number;
  private dirty = false;
  private syncing: Promise<void> = Promise.resolve();

  constructor(path: string) {
    this.fd = openSync(path, "wx");
  }

  /** Hands the record to the OS before returning, so killing the process loses nothing. */
  append(body: Uint8Array, format: Format, hash: bigint, receivedAt: number): void {
    const record = new Uint8Array(HEADER_BYTES + body.length);
    const view = new DataView(record.buffer);
    view.setUint32(0, body.length, true);
    view.setUint32(4, format, true);
    view.setBigUint64(8, hash, true);
    view.setFloat64(16, receivedAt, true);
    record.set(body, HEADER_BYTES);
    // If this throws, size is unchanged and the next record overwrites the partial one.
    writeFully(this.fd, record, this.size);
    this.size += record.length;
    this.dirty = true;
  }

  /** Forces data to disk off the main thread. Bounds loss on power failure to the sync interval. */
  sync(): Promise<void> {
    if (!this.dirty) return this.syncing;
    this.dirty = false;
    this.syncing = this.syncing.catch(() => {}).then(
      () => new Promise((resolve, reject) => fsync(this.fd, (err) => {
        if (err) this.dirty = true;
        err ? reject(err) : resolve();
      })),
    );
    return this.syncing;
  }

  async close(): Promise<void> {
    try {
      await this.sync();
    } finally {
      await new Promise<void>((resolve) => close(this.fd, () => resolve()));
    }
  }
}

/**
 * Replays intact records in order and stops at the first torn one. Returns the bytes of the
 * records replayed and the bytes ignored after them.
 */
export function replayWal(
  path: string, visit: (batch: Batch, hash: bigint, receivedAt: number) => void,
): { replayed: number; ignored: number } {
  const fd = openSync(path, "r");
  try {
    const fileSize = fstatSync(fd).size;
    let position = 0;
    while (position + HEADER_BYTES <= fileSize) {
      const header = readFully(fd, HEADER_BYTES, position);
      const view = new DataView(header.buffer);
      const length = view.getUint32(0, true);
      if (position + HEADER_BYTES + length > fileSize) break;
      const body = readFully(fd, length, position + HEADER_BYTES);
      const hash = view.getBigUint64(8, true);
      if (length === 0 || Deduper.hash(body) !== hash) break;
      visit(decodeBatch(body, view.getUint32(4, true) as Format), hash, view.getFloat64(16, true));
      position += HEADER_BYTES + length;
    }
    return { replayed: position, ignored: fileSize - position };
  } finally {
    closeSync(fd);
  }
}
