import { expect, spyOn, test } from "bun:test";
import { FOLDER } from "../src/aggregate.ts";
import { HotWindows } from "../src/hot-windows.ts";
import { DAY_MS, windowStart } from "../src/window.ts";
import { ingest, openStore } from "./helpers.ts";

const T = Date.parse("2026-03-10T14:20:00Z");
const MONTH = windowStart("month", T);

test("a window that compaction leaves over the limit is reported hot once, not on every round of queries", async () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  let clock = T;
  const store = openStore({ now: () => clock, hotFiles: 1, hotQueries: 3 });
  ingest(store, Array.from({ length: 5000 }, (_, i) => ({ name: `a/m${i}`, value: 1, timestamp: T })));
  clock += 40 * DAY_MS;
  await store.checkpoint();
  await store.maintain();
  for (let late = 1; late <= 3; late++) { // Three small files the planner won't merge into the big one.
    ingest(store, [{ name: "a/m0", value: 1, timestamp: T + late }]);
    await store.checkpoint();
    await store.maintain();
  }
  const files = store.status().segments.month.files;
  expect(files).toBeGreaterThan(1);
  for (let round = 0; round < 5; round++) {
    for (let q = 0; q < 3; q++) expect(store.aggregate("a", FOLDER, "month", MONTH).sum).toBe(5003);
    await store.maintain();
  }
  expect(store.status().segments.month.files).toBe(files); // Nothing could be merged...
  expect(warn).toHaveBeenCalledTimes(1); // ...so saying "compacting" again would be false.
  expect(store.stats.hotCompactions).toBe(1);
  warn.mockRestore();
});

test("a compacted window can become hot again once its files change", () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  const hot = new HotWindows(2, 2);
  const slow = (files: number) => [hot.record("day", 0, files, 0), hot.record("day", 0, files, 0)];
  expect(slow(5)).toEqual([false, true]);
  hot.clearHot(() => 4); // Compaction ran and left 4 files.
  expect(slow(4)).toEqual([false, false]);
  expect(slow(4)).toEqual([false, false]);
  expect(slow(6)).toEqual([false, true]); // Two new files arrived.
  hot.clearHot(() => 3);
  expect(hot.record("day", 0, 2, 0)).toBe(false); // Back under the limit, so the next rise counts afresh.
  expect(slow(3)).toEqual([false, true]);
  warn.mockRestore();
});
