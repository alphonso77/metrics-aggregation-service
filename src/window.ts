/**
 * Calendar-aligned UTC windows. A window is identified by its level and start time.
 *
 * Finest first. Each level's windows must fit exactly inside the next level's, because files roll
 * up along this list. So a year can be added here and in BOUNDS, but a week (which crosses month
 * boundaries) would need its own rollup path.
 */
export const LEVELS = ["hour", "day", "month"] as const;
export type Level = (typeof LEVELS)[number];

export const HOUR_MS = 3_600_000;
export const DAY_MS = 24 * HOUR_MS;

const BOUNDS: Record<Level, { start(ts: number): number; end(start: number): number }> = {
  hour: {
    start: (ts) => Math.floor(ts / HOUR_MS) * HOUR_MS,
    end: (start) => start + HOUR_MS,
  },
  day: {
    start: (ts) => Math.floor(ts / DAY_MS) * DAY_MS,
    end: (start) => start + DAY_MS,
  },
  month: {
    start: (ts) => monthsFrom(ts, 0),
    end: (start) => monthsFrom(start, 1),
  },
};

function monthsFrom(ts: number, months: number): number {
  const d = new Date(ts);
  return Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + months, 1);
}

export const windowStart = (level: Level, ts: number): number => BOUNDS[level].start(ts);
export const windowEnd = (level: Level, start: number): number => BOUNDS[level].end(start);

/** Identifies a window in a Map. */
export const windowKey = (level: Level, start: number) => `${level}:${start}`;

export const isLevel = (text: string | null): text is Level => (LEVELS as readonly (string | null)[]).includes(text);

/** The levels whose files roll up into this one, coarsest first. */
export const levelsBelow = (level: Level): Level[] => LEVELS.slice(0, LEVELS.indexOf(level)).reverse();

const ISO_TIME = /^(\d{4})-(\d{2})-(\d{2})(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2}))?$/;
export const MIN_TIMESTAMP = 1e11; // 1973 in ms. Anything lower is almost certainly epoch seconds.
export const MAX_TIMESTAMP = Date.UTC(10000, 0, 1);

/**
 * Strict ISO 8601: a time needs Z or an offset, and a bare date means midnight UTC.
 * Date.parse alone would read zoneless times as server-local and turn Feb 30 into Mar 2.
 * Returns NaN if invalid.
 */
export function parseIsoTime(text: string): number {
  const match = ISO_TIME.exec(text);
  if (!match) return NaN;
  const daysInMonth = new Date(Date.UTC(Number(match[1]), Number(match[2]), 0)).getUTCDate();
  return Number(match[3]) <= daysInMonth ? Date.parse(text) : NaN;
}
