import { afterEach, describe, expect, mock, spyOn, test } from "bun:test";
import { METRIC } from "../src/aggregate.ts";
import { Deduper, MAX_HASHES_LIMIT } from "../src/dedupe.ts";
import { createHandler } from "../src/http.ts";
import type { Store } from "../src/store.ts";
import { windowStart } from "../src/window.ts";
import { ingest, openStore, tempDir, toJson, type Sample } from "./helpers.ts";

const T = Date.parse("2026-03-10T14:20:00Z");
const DAY = windowStart("day", T);
const now = () => T;
const MINUTE_MS = 60_000;

/** Batch number i: one sample, and different bytes for each i. */
const batch = (i: number): Sample[] => [{ name: "a/b", value: 1, timestamp: T + i }];
const counted = (store: Store) => store.aggregate("a/b", METRIC, "day", DAY).count;
const isRetry = (store: Store, i: number) => ingest(store, batch(i)).duplicate;

/**
 * Runs with typed arrays capped at `slots` elements, the way Bun caps them at 4 GiB. A hash set
 * that grows without limit then fails after a few hundred hashes instead of 2^28.
 */
async function withArrayLimit(slots: number, run: () => void | Promise<void>): Promise<void> {
  const real = globalThis.BigUint64Array;
  globalThis.BigUint64Array = new Proxy(real, {
    construct(target, args) {
      if (typeof args[0] === "number" && args[0] > slots) throw new RangeError("Out of memory");
      return Reflect.construct(target, args);
    },
  });
  try {
    await run();
  } finally {
    globalThis.BigUint64Array = real;
  }
}

afterEach(() => mock.restore());

describe("a full retry-check hash set", () => {
  test("no longer fails ingest: every batch is accepted, and totals survive a restart and a checkpoint", async () => {
    spyOn(console, "warn").mockImplementation(() => {});
    await withArrayLimit(1024, async () => {
      const options = { dir: tempDir(), now, maxDedupeHashes: 8 };
      let store = openStore(options);
      for (let i = 0; i < 600; i++) expect(ingest(store, batch(i))).toEqual({ accepted: 1, duplicate: false });
      expect(counted(store)).toBe(600);
      store = openStore(options); // Replays all 600 from the WAL.
      expect(counted(store)).toBe(600);
      await store.checkpoint();
      expect(counted(store)).toBe(600);
      expect(counted(openStore(options))).toBe(600);
    });
  });

  test("rotates early when one batch more than the cap arrives, and counts and logs it", () => {
    const warn = spyOn(console, "warn").mockImplementation(() => {});
    const store = openStore({ now, maxDedupeHashes: 4 });
    for (let i = 0; i < 4; i++) ingest(store, batch(i));
    expect(isRetry(store, 0)).toBe(true); // A retry needs no room, so it doesn't rotate.
    expect(store.status().earlyRotations).toBe(0);
    expect(warn).not.toHaveBeenCalled();
    ingest(store, batch(4));
    expect(store.status().earlyRotations).toBe(1);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0][0]).toContain("rotated early");
    expect(warn.mock.calls[0][0]).toContain("MAX_DEDUPE_HASHES");
    for (let i = 5; i < 8; i++) ingest(store, batch(i));
    expect(store.status().earlyRotations).toBe(1);
    ingest(store, batch(8));
    expect(store.status().earlyRotations).toBe(2);
  });

  test("still recognizes a retry of a recent batch, and counts one that was rotated out again", () => {
    spyOn(console, "warn").mockImplementation(() => {});
    const store = openStore({ now, maxDedupeHashes: 4 });
    for (let i = 0; i <= 4; i++) ingest(store, batch(i)); // Batch 4 rotates: 0-3 are now the previous set.
    expect(isRetry(store, 0)).toBe(true);
    expect(isRetry(store, 4)).toBe(true);
    for (let i = 5; i <= 8; i++) ingest(store, batch(i)); // Batch 8 rotates again, dropping 0-3.
    expect(isRetry(store, 4)).toBe(true);
    expect(counted(store)).toBe(9);
    expect(ingest(store, batch(0))).toEqual({ accepted: 1, duplicate: false }); // The price of the cap.
    expect(counted(store)).toBe(10);
  });

  test("an early rotation restarts the hour, so the set it kept isn't dropped minutes later", () => {
    spyOn(console, "warn").mockImplementation(() => {});
    let clock = T;
    const store = openStore({ now: () => clock, maxDedupeHashes: 4 });
    ingest(store, batch(0));
    clock = T + 54 * MINUTE_MS;
    for (let i = 1; i <= 4; i++) ingest(store, batch(i)); // Batch 4 rotates early.
    clock = T + 66 * MINUTE_MS;
    expect(isRetry(store, 3)).toBe(true);
    clock = T + 120 * MINUTE_MS;
    expect(isRetry(store, 3)).toBe(false);
  });

  test("a batch answered with an error is not counted, and its retry is counted once", async () => {
    spyOn(console, "error").mockImplementation(() => {});
    const dir = tempDir();
    let store = openStore({ dir, now });
    const post = async (target: Store) => {
      const request = new Request("http://x/samples", { method: "POST", body: toJson(batch(0)) });
      const response = await createHandler(target)(request);
      return { status: response.status, body: await response.json() };
    };
    const makeRoom = spyOn(Deduper.prototype, "makeRoom").mockImplementation(() => {
      throw new RangeError("Out of memory");
    });
    for (let attempt = 0; attempt < 3; attempt++) expect((await post(store)).status).toBe(500);
    makeRoom.mockRestore();
    expect(counted(store)).toBe(0);
    store = openStore({ dir, now }); // Replays whatever was logged.
    expect(counted(store)).toBe(0);
    ingest(store, [{ name: "a/c", value: 1, timestamp: T }]); // Something to checkpoint.
    await store.checkpoint();
    expect(counted(store)).toBe(0);
    store = openStore({ dir, now });
    expect(counted(store)).toBe(0);

    expect(await post(store)).toEqual({ status: 200, body: { accepted: 1, duplicate: false } });
    expect(await post(store)).toEqual({ status: 200, body: { accepted: 0, duplicate: true } });
    await store.checkpoint();
    expect(counted(store)).toBe(1);
  });

  test("a restart with more logged batches than the cap starts cleanly and recognizes the latest ones", async () => {
    spyOn(console, "warn").mockImplementation(() => {});
    const dir = tempDir();
    const writer = openStore({ dir, now }); // Default cap, so nothing rotates while these are logged.
    for (let i = 0; i < 600; i++) ingest(writer, batch(i));
    await withArrayLimit(1024, () => {
      const store = openStore({ dir, now, maxDedupeHashes: 8 });
      expect(counted(store)).toBe(600);
      expect(store.status().earlyRotations).toBe(74); // One for every 8 batches after the first 8.
      expect(isRetry(store, 599)).toBe(true);
      expect(isRetry(store, 584)).toBe(true); // The oldest in the previous set.
      expect(isRetry(store, 583)).toBe(false);
    });
  });

  test("both sets survive a snapshot, and rotate at the cap afterwards", async () => {
    spyOn(console, "warn").mockImplementation(() => {});
    const options = { dir: tempDir(), now, maxDedupeHashes: 4 };
    let store = openStore(options);
    for (let i = 0; i < 6; i++) ingest(store, batch(i)); // 0-3 in the previous set, 4 and 5 in the current one.
    await store.checkpoint();
    store = openStore(options);
    for (let i = 0; i < 6; i++) expect(isRetry(store, i)).toBe(true);
    ingest(store, batch(6));
    ingest(store, batch(7));
    expect(store.status().earlyRotations).toBe(0);
    ingest(store, batch(8)); // The current set came back holding 4 and 5, so it's full now.
    expect(store.status().earlyRotations).toBe(1);
    expect(isRetry(store, 4)).toBe(true);
    expect(isRetry(store, 3)).toBe(false);
  });

  test("a snapshot written under a larger cap loads whole, and the smaller cap applies from the next batch", async () => {
    spyOn(console, "warn").mockImplementation(() => {});
    const dir = tempDir();
    let store = openStore({ dir, now, maxDedupeHashes: 64 });
    for (let i = 0; i < 20; i++) ingest(store, batch(i));
    await store.checkpoint();
    store = openStore({ dir, now, maxDedupeHashes: 4 });
    for (let i = 0; i < 20; i++) expect(isRetry(store, i)).toBe(true);
    expect(store.status().earlyRotations).toBe(0);
    ingest(store, batch(20)); // Rotates: the 20 loaded hashes become the previous set.
    expect(store.status().earlyRotations).toBe(1);
    expect(isRetry(store, 0)).toBe(true);
    for (let i = 21; i <= 24; i++) ingest(store, batch(i)); // Batch 24 rotates them out.
    expect(isRetry(store, 20)).toBe(true);
    expect(isRetry(store, 0)).toBe(false);
  });
});

describe("the hash sets", () => {
  test("remembering a hash allocates nothing once room is made, even when the slot array has to grow", async () => {
    const deduper = new Deduper();
    for (let h = 1n; h <= 3000n; h++) { // Far enough to double the 1024 slots twice.
      deduper.makeRoom(T);
      await withArrayLimit(0, () => deduper.add(h));
    }
    for (let h = 1n; h <= 3000n; h++) expect(deduper.has(h, T)).toBe(true);
  });

  test("never need a slot array longer than twice the cap", async () => {
    spyOn(console, "warn").mockImplementation(() => {});
    await withArrayLimit(1024, () => {
      const deduper = new Deduper(512);
      for (let h = 1n; h <= 5000n; h++) {
        deduper.makeRoom(T);
        deduper.add(h);
      }
      expect(deduper.has(5000n, T)).toBe(true);
    });
  });

  test("refuse a cap below 1, a fractional one, and one whose slot array would pass 2 GiB", () => {
    expect(MAX_HASHES_LIMIT * 2 * 8).toBe(2 ** 31); // Twice the cap in slots, 8 bytes each.
    for (const cap of [0, -1, 1.5, NaN, MAX_HASHES_LIMIT + 1]) {
      expect(() => new Deduper(cap)).toThrow("MAX_DEDUPE_HASHES");
      expect(() => openStore({ maxDedupeHashes: cap })).toThrow("MAX_DEDUPE_HASHES");
    }
    new Deduper(1);
    new Deduper(MAX_HASHES_LIMIT);
  });
});
