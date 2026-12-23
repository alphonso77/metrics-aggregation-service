import { windowEnd, windowKey, type Level } from "./window.ts";

const PERIOD_MS = 60_000;

/** Finds windows worth compacting early: those with many queries in a minute that each read many files. */
export class HotWindows {
  private readonly slowQueries = new Map<string, number>();
  private slowSince = 0;
  private readonly hot = new Map<string, { level: Level; start: number }>();
  /** Windows compaction has already done all it will for, with the file count it left. */
  private readonly compacted = new Map<string, number>();

  constructor(private readonly maxFiles: number, private readonly maxQueries: number) {}

  /** Counts a query that read this many files. Returns true if that made the window hot. */
  record(level: Level, start: number, files: number, now: number): boolean {
    const key = windowKey(level, start);
    if (files <= this.maxFiles) {
      this.compacted.delete(key);
      return false;
    }
    // The planner keeps some files apart on purpose, so a window can stay over the limit after
    // compaction. Flagging it again would only repeat the warning; wait until its files change.
    if (this.compacted.get(key) === files) return false;
    this.compacted.delete(key);
    if (now - this.slowSince >= PERIOD_MS) {
      this.slowQueries.clear();
      this.slowSince = now;
    }
    const count = (this.slowQueries.get(key) ?? 0) + 1;
    this.slowQueries.set(key, count);
    if (count < this.maxQueries || this.hot.has(key)) return false;
    this.hot.set(key, { level, start });
    console.warn(
      `hot window: ${count} queries in a minute each read over ${this.maxFiles} files for the ${level} of `
      + `${new Date(start).toISOString()}; compacting in the background`,
    );
    return true;
  }

  /** Whether a window is hot or lies inside one that is. */
  contains(level: Level, start: number): boolean {
    const end = windowEnd(level, start);
    for (const h of this.hot.values()) {
      if (start >= h.start && end <= windowEnd(h.level, h.start)) return true;
    }
    return false;
  }

  /**
   * Call once hot windows are compacted, with how many files a query of each now reads.
   * Other windows keep their counts, which are per minute.
   */
  clearHot(filesLeft: (level: Level, start: number) => number): void {
    for (const [key, { level, start }] of this.hot) {
      this.slowQueries.delete(key);
      this.compacted.set(key, filesLeft(level, start));
    }
    this.hot.clear();
  }
}
