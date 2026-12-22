import { HOUR_MS } from "./window.ts";

/** Open-addressing set of 64-bit hashes: 8 bytes a slot, kept at most half full. */
class HashSet {
  count = 0;
  constructor(private slots = new BigUint64Array(1024)) {}

  private slotFor(hash: bigint): number {
    const mask = this.slots.length - 1;
    let i = Number(hash & BigInt(mask));
    while (this.slots[i] !== 0n && this.slots[i] !== hash) i = (i + 1) & mask;
    return i;
  }

  has(hash: bigint): boolean {
    return this.slots[this.slotFor(hash)] !== 0n;
  }

  add(hash: bigint): void {
    if (this.count * 2 >= this.slots.length) {
      const old = this.slots;
      this.slots = new BigUint64Array(old.length * 2);
      for (const h of old) if (h !== 0n) this.slots[this.slotFor(h)] = h;
    }
    const i = this.slotFor(hash);
    if (this.slots[i] === 0n) {
      this.slots[i] = hash;
      this.count++;
    }
  }

  values(): BigUint64Array {
    return this.slots.filter((h) => h !== 0n);
  }
}

/**
 * Remembers payload hashes so a retried batch isn't counted twice.
 * Two generations rotate hourly, so each hash is kept for one to two hours with steady
 * traffic, up to about three when traffic is sparse,
 * and expiry means dropping a whole set.
 */
export class Deduper {
  private previous = new HashSet();
  private current = new HashSet();
  private currentSince = 0;

  static hash(body: Uint8Array): bigint {
    return Bun.hash.xxHash3(body) || 1n; // 0 marks an empty slot.
  }

  has(hash: bigint, now: number): boolean {
    this.rotate(now);
    return this.current.has(hash) || this.previous.has(hash);
  }

  add(hash: bigint, now: number): void {
    this.rotate(now);
    this.current.add(hash);
  }

  private rotate(now: number): void {
    const age = now - this.currentSince;
    if (age < HOUR_MS) return;
    this.previous = age < 2 * HOUR_MS ? this.current : new HashSet();
    this.current = new HashSet();
    this.currentSince = now;
  }

  serialize(): Uint8Array {
    const previous = this.previous.values();
    const current = this.current.values();
    const out = new BigUint64Array(2 + previous.length + current.length);
    out[0] = BigInt(this.currentSince);
    out[1] = BigInt(previous.length);
    out.set(previous, 2);
    out.set(current, 2 + previous.length);
    return new Uint8Array(out.buffer);
  }

  static deserialize(bytes: Uint8Array): Deduper {
    const data = new BigUint64Array(bytes.slice().buffer);
    const deduper = new Deduper();
    deduper.currentSince = Number(data[0]);
    const split = 2 + Number(data[1]);
    for (const h of data.subarray(2, split)) deduper.previous.add(h);
    for (const h of data.subarray(split)) deduper.current.add(h);
    return deduper;
  }
}
