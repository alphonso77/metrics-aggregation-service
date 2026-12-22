import { describe, expect, test } from "bun:test";
import { FOLDER, METRIC } from "../src/aggregate.ts";
import { BINARY_FORMAT } from "../src/batch.ts";
import { windowEnd, windowStart } from "../src/window.ts";
import { ingest, openStore, toBinary, type Sample } from "./helpers.ts";

const at = (iso: string) => Date.parse(iso);
const T = at("2026-03-10T14:20:00Z");
const HOUR = windowStart("hour", T);

/** Known dataset. Sums: api 165 (checkout 150, search-ms 15), warehouse 55, batch 100. */
const DATASET: Sample[] = [
  { name: "api/checkout/latency-ms", value: 20, timestamp: T },
  { name: "api/checkout/latency-ms", value: 100, timestamp: T + 1 },
  { name: "api/checkout/errors", value: 30, timestamp: T },
  { name: "api/search-ms", value: 15, timestamp: T },
  { name: "warehouse/zone-3/temperature", value: -5, timestamp: T },
  { name: "warehouse/zone-4/temperature", value: 60, timestamp: T },
  { name: "batch/rows", value: 100, timestamp: T },
];

describe("aggregation math", () => {
  test("min, max, sum and count for a metric; average is sum / count", () => {
    const store = openStore();
    ingest(store, [1, 2, 6].map((value, i) => ({ name: "a/b", value, timestamp: T + i })));
    ingest(store, [{ name: "a/b", value: -4, timestamp: T + 9 }]);
    const a = store.aggregate("a/b", METRIC, "hour", HOUR);
    expect(a).toEqual({ min: -4, max: 6, sum: 5, count: 4 });
    expect(a.sum / a.count).toBe(1.25);
  });

  test("a folder's average weights samples, not metrics", () => {
    const store = openStore();
    ingest(store, [
      ...[10, 10, 10].map((value, i) => ({ name: "f/x", value, timestamp: T + i })),
      { name: "f/y", value: 50, timestamp: T },
    ]);
    const a = store.aggregate("f", FOLDER, "hour", HOUR);
    expect(a.sum / a.count).toBe(20); // The average of the two averages would be 30.
  });
});

describe("folder rollups", () => {
  test("every level equals its descendants combined", () => {
    const store = openStore();
    ingest(store, DATASET);
    expect(store.aggregate("api/checkout", FOLDER, "hour", HOUR)).toEqual({ min: 20, max: 100, sum: 150, count: 3 });
    expect(store.aggregate("api", FOLDER, "hour", HOUR)).toEqual({ min: 15, max: 100, sum: 165, count: 4 });
    expect(store.aggregate("warehouse", FOLDER, "hour", HOUR)).toEqual({ min: -5, max: 60, sum: 55, count: 2 });
  });

  test("a path can be both a metric and a folder, kept separate", async () => {
    const store = openStore();
    ingest(store, [{ name: "a/b", value: 7, timestamp: T }, { name: "a/b/c", value: 5, timestamp: T }]);
    for (let pass = 0; pass < 2; pass++) { // From memory, then from disk.
      expect(store.aggregate("a/b", METRIC, "hour", HOUR).sum).toBe(7);
      expect(store.aggregate("a/b", FOLDER, "hour", HOUR).sum).toBe(5);
      expect(store.aggregate("a", FOLDER, "hour", HOUR).sum).toBe(12);
      expect(await store.top("a", "hour", HOUR, 5)).toEqual([
        { name: "b", path: "a/b", type: "metric", sum: 7 },
        { name: "b", path: "a/b", type: "folder", sum: 5 },
      ]);
      await store.checkpoint();
    }
  });

  test("a folder doesn't include siblings that share its prefix", () => {
    const store = openStore();
    ingest(store, [{ name: "api/x", value: 1, timestamp: T }, { name: "api-v2/x", value: 9, timestamp: T }]);
    expect(store.aggregate("api", FOLDER, "hour", HOUR).sum).toBe(1);
  });
});

describe("top-N", () => {
  for (const source of ["memory", "disk"]) {
    test(`known dataset at namespace and folder scope, from ${source}`, async () => {
      const store = openStore();
      ingest(store, DATASET);
      if (source === "disk") await store.checkpoint();
      const top = async (folder: string, n: number) =>
        (await store.top(folder, "hour", HOUR, n)).map((e) => [e.path, e.type, e.sum]);
      expect(await top("", 2)).toEqual([["api", "folder", 165], ["batch", "folder", 100]]);
      expect(await top("", 10)).toEqual([["api", "folder", 165], ["batch", "folder", 100], ["warehouse", "folder", 55]]);
      expect(await top("api", 10)).toEqual([["api/checkout", "folder", 150], ["api/search-ms", "metric", 15]]);
      expect(await top("api/checkout", 1)).toEqual([["api/checkout/latency-ms", "metric", 120]]);
      expect(await top("missing", 5)).toEqual([]);
    });
  }

  test("sums across files before ranking", async () => {
    const store = openStore();
    ingest(store, [{ name: "f/a", value: 10, timestamp: T }, { name: "f/c", value: 9, timestamp: T }]);
    await store.checkpoint();
    ingest(store, [{ name: "f/b", value: 10, timestamp: T }, { name: "f/c", value: 9, timestamp: T }]);
    expect(await store.top("f", "hour", HOUR, 1)).toEqual([{ name: "c", path: "f/c", type: "metric", sum: 18 }]);
  });
});

describe("windows", () => {
  test("are aligned to UTC calendar boundaries, including leap years", () => {
    const t = at("2028-02-29T23:59:59.999Z");
    expect(windowStart("hour", t)).toBe(at("2028-02-29T23:00Z"));
    expect(windowStart("day", t)).toBe(at("2028-02-29T00:00Z"));
    expect(windowStart("month", t)).toBe(at("2028-02-01T00:00Z"));
    expect(windowEnd("month", windowStart("month", t))).toBe(at("2028-03-01T00:00Z"));
    expect(windowEnd("month", at("2026-12-01T00:00Z"))).toBe(at("2027-01-01T00:00Z"));
  });

  test("a boundary sample belongs only to the window it starts", () => {
    const store = openStore();
    const midnight = at("2026-04-01T00:00:00Z");
    ingest(store, [{ name: "a/b", value: 1, timestamp: midnight - 1 }, { name: "a/b", value: 2, timestamp: midnight }]);
    for (const level of ["hour", "day", "month"] as const) {
      expect(store.aggregate("a/b", METRIC, level, windowStart(level, midnight - 1)).sum).toBe(1);
      expect(store.aggregate("a/b", METRIC, level, midnight).sum).toBe(2);
    }
  });

  test("binary and JSON batches give the same result", () => {
    const [a, b] = [openStore(), openStore()];
    ingest(a, DATASET);
    b.ingest(toBinary(DATASET as { name: string; value: number; timestamp: number }[]), BINARY_FORMAT);
    for (const f of ["api", "api/checkout", "warehouse", "batch"]) {
      expect(b.aggregate(f, FOLDER, "day", windowStart("day", T))).toEqual(a.aggregate(f, FOLDER, "day", windowStart("day", T)));
    }
  });
});
