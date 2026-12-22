/** Calendar-aligned UTC windows. A window is identified by its level and start time. */
export type Level = "hour" | "day" | "month";
export const HOUR_MS = 3_600_000;
export const DAY_MS = 24 * HOUR_MS;

const ISO_TIME = /^(\d{4})-(\d{2})-(\d{2})(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2}))?$/;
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

export function windowStart(level: Level, ts: number): number {
  if (level === "hour") return Math.floor(ts / HOUR_MS) * HOUR_MS;
  if (level === "day") return Math.floor(ts / DAY_MS) * DAY_MS;
  const d = new Date(ts);
  return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1);
}

export function windowEnd(level: Level, start: number): number {
  if (level === "hour") return start + HOUR_MS;
  if (level === "day") return start + DAY_MS;
  const d = new Date(start);
  return Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1);
}
