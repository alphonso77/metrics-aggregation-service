import { HOUR_MS } from "./window.ts";

const INITIAL_SLOTS = 1024;

/** About 128 MB for both sets: each grows to 2^23 slots of 8 bytes. */
const DEFAULT_MAX_HASHES = 2 ** 22;
/** A set this full has a 2 GiB slot array. One more doubling would hit Bun's 4 GiB cap on a typed array. */
export const MAX_HASHES_LIMIT = 2 ** 27;

/** Open-addressing set of 64-bit hashes: 8 bytes a slot, kept at most half full. */
class HashSet {
  count = 0;
  constructor(private slots = new BigUint64Array(INITIAL_SLOTS)) {}

  /** Sized once for the hashes it is given, so loading a snapshot doesn't regrow step by step. */
  static of(hashes: BigUint64Array): HashSet {
    let size = INITIAL_SLOTS;
    while (size < hashes.length * 2) size *= 2;
    const set = new HashSet(new BigUint64Array(size));
    for (const h of hashes) set.add(h);
    return set;
  }

  private slotFor(hash: bigint): number {
    const mask = this.slots.length - 1;
    let i = Number(hash & BigInt(mask));
    while (this.slots[i] !== 0n && this.slots[i] !== hash) i = (i + 1) & mask;
    return i;
  }

  has(hash: bigint): boolean {
    return this.slots[this.slotFor(hash)] !== 0n;
  }

  /** Grows the slot array if one more hash would overfill it. The only step that can run out of memory. */
  reserve(): void {
    if (this.count * 2 < this.slots.length) return;
    const old = this.slots;
    this.slots = new BigUint64Array(old.length * 2);
    for (const h of old) if (h !== 0n) this.slots[this.slotFor(h)] = h;
  }

  /** Never grows, so it can't fail. Needs a free slot: `reserve` before each new hash. */
  add(hash: bigint): void {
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
 * A generation that reaches `maxHashes` rotates early: under heavy load the retry window
 * shrinks instead of memory growing without bound.
 */
export class Deduper {
  private previous = new HashSet();
  private current = new HashSet();
  private currentSince = 0;

  constructor(private readonly maxHashes = DEFAULT_MAX_HASHES) {
    if (!Number.isInteger(maxHashes) || maxHashes < 1 || maxHashes > MAX_HASHES_LIMIT) {
      throw new RangeError(
        `MAX_DEDUPE_HASHES (maxDedupeHashes) must be a whole number from 1 to ${MAX_HASHES_LIMIT}, not ${maxHashes}`,
      );
    }
  }

  static hash(body: Uint8Array): bigint {
    return Bun.hash.xxHash3(body) || 1n; // 0 marks an empty slot.
  }

  has(hash: bigint, now: number): boolean {
    this.rotate(now);
    return this.current.has(hash) || this.previous.has(hash);
  }

  /**
   * Call before logging a batch. Everything about remembering its hash that can fail happens here
   * (rotating, growing the slot array), so that `add` can't. Returns true if the set was full and
   * rotated early.
   */
  makeRoom(now: number): boolean {
    this.rotate(now);
    const full = this.current.count >= this.maxHashes;
    if (full) {
      console.warn(
        `retry check: the hash set filled up (${this.current.count} batches in `
        + `${Math.round((now - this.currentSince) / 1000)} s) and rotated early, so retries of older batches will be `
        + `counted again; MAX_DEDUPE_HASHES (now ${this.maxHashes}) sets the limit`,
      );
      this.previous = this.current;
      this.current = new HashSet();
      this.currentSince = now; // Otherwise the hourly rotation could drop `previous` minutes from now.
    }
    this.current.reserve();
    return full;
  }

  /** Remembers a logged batch. Only probes and stores, so it can't fail, given `makeRoom` since the last call. */
  add(hash: bigint): void {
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

  /** A snapshot written under a larger limit loads whole; the limit applies from the next `makeRoom`. */
  static deserialize(bytes: Uint8Array, maxHashes?: number): Deduper {
    const data = new BigUint64Array(bytes.slice().buffer);
    const deduper = new Deduper(maxHashes);
    deduper.currentSince = Number(data[0]);
    const split = 2 + Number(data[1]);
    deduper.previous = HashSet.of(data.subarray(2, split));
    deduper.current = HashSet.of(data.subarray(split));
    return deduper;
  }
}
