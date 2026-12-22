import { windowEnd, windowKey, type Level } from "./window.ts";

const PERIOD_MS = 60_000;

/** Finds windows worth compacting early: those with many queries in a minute that each read many files. */
export class HotWindows {
  private readonly slowQueries = new Map<string, number>();
  private slowSince = 0;
  private readonly hot = new Map<string, { level: Level; start: number }>();

  constructor(private readonly maxFiles: number, private readonly maxQueries: number) {}

  /** Counts a query that read this many files. Returns true if that made the window hot. */
  record(level: Level, start: number, files: number, now: number): boolean {
    if (files <= this.maxFiles) return false;
    if (now - this.slowSince >= PERIOD_MS) {
      this.slowQueries.clear();
      this.slowSince = now;
    }
    const key = windowKey(level, start);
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

  /** Call once hot windows are compacted. Other windows keep their counts, which are per minute. */
  clearHot(): void {
    for (const key of this.hot.keys()) this.slowQueries.delete(key);
    this.hot.clear();
  }
}
