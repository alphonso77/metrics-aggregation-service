import type { Segment } from "./manifest.ts";
import { LEVELS, windowEnd, windowStart, type Level } from "./window.ts";

/** Decides which files to merge and what a finished merge changes. Pure: no I/O and no clock. */

const MERGE_FAN_IN = 8;
const MIN_MERGE_RATIO = 1 / 4;
const CLOSE_GRACE_MS = 5 * 60_000; // Lets ordinary stragglers arrive before a window is rolled up.

/** Compaction if `level` is the inputs' own level, or a rollup if it's the next one up. */
export interface Merge {
  inputs: Segment[];
  level: Level;
  start: number;
}

type IsSettled = (level: Level, start: number) => boolean;

export const isClosed = (level: Level, start: number, now: number) => windowEnd(level, start) + CLOSE_GRACE_MS <= now;

/** The next merge worth doing, or undefined. A settled window is one unlikely to get more data soon. */
export function planMerge(
  windows: ReadonlyMap<string, readonly Segment[]>, isSettled: IsSettled,
): Merge | undefined {
  return planCompaction(windows, isSettled) ?? planRollup(windows, isSettled);
}

function planCompaction(windows: ReadonlyMap<string, readonly Segment[]>, isSettled: IsSettled): Merge | undefined {
  for (const segments of windows.values()) {
    const { level, start } = segments[0];
    for (const rolledUp of [false, true]) { // Never mixed, or a query would count some data twice.
      const group = segments.filter((s) => s.rolledUp === rolledUp);
      const inputs = chooseInputs(group, !rolledUp && isSettled(level, start));
      if (inputs) return { inputs, level, start };
    }
  }
  return undefined;
}

/** Rolls settled windows up one level: hours into days first, then days into months. */
function planRollup(windows: ReadonlyMap<string, readonly Segment[]>, isSettled: IsSettled): Merge | undefined {
  for (let i = 0; i + 1 < LEVELS.length; i++) {
    const [from, to] = [LEVELS[i], LEVELS[i + 1]];
    const groups = new Map<number, Segment[]>();
    for (const segments of windows.values()) {
      if (segments[0].level !== from) continue;
      const pending = segments.filter((s) => !s.rolledUp);
      if (pending.length === 0) continue;
      const start = windowStart(to, segments[0].start);
      if (!isSettled(to, start)) continue;
      const group = groups.get(start);
      if (group) group.push(...pending);
      else groups.set(start, pending);
    }
    for (const [start, inputs] of groups) return { inputs, level: to, start };
  }
  return undefined;
}

/**
 * Settled windows merge into one file and others merge the smallest once there are enough. Either
 * way a big file is left out while the rest are small, so late samples don't keep rewriting it.
 */
function chooseInputs(group: Segment[], settled: boolean): Segment[] | undefined {
  if (group.length < 2) return undefined;
  const sorted = group.sort((a, b) => a.bytes - b.bytes);
  const worthRewritingLast = (files: Segment[]) => {
    const rest = files.slice(0, -1).reduce((total, s) => total + s.bytes, 0);
    return rest >= files[files.length - 1].bytes * MIN_MERGE_RATIO;
  };
  if (settled && worthRewritingLast(sorted)) return sorted;
  if (sorted.length < MERGE_FAN_IN) return undefined;
  const smallest = sorted.slice(0, MERGE_FAN_IN);
  return worthRewritingLast(smallest) ? smallest : smallest.slice(0, -1);
}

/**
 * The live segments once `output` is written, and the files that are no longer needed. `current`
 * must be read after the merge ran, because a checkpoint may have added segments meanwhile.
 */
export function applyMerge(
  current: readonly Segment[], { inputs, level }: Merge, output: Segment,
): { segments: Segment[]; obsolete: string[] } {
  const files = new Set(inputs.map((s) => s.file));
  if (level === inputs[0].level) {
    const others = current.filter((s) => !files.has(s.file));
    return { segments: [...others, { ...output, rolledUp: inputs[0].rolledUp }], obsolete: [...files] };
  }
  // A rollup keeps its inputs: they are still the only files at their own level.
  return { segments: [...current.map((s) => (files.has(s.file) ? { ...s, rolledUp: true } : s)), output], obsolete: [] };
}
