import { LEVELS, type Level } from "./window.ts";

/** Names of the files in the data directory. `seq` makes each one unique, so none is ever reused. */
export const MANIFEST_NAME = "manifest.json";
export const walName = (seq: number) => `wal-${seq}.log`;
export const dedupeName = (seq: number) => `dedupe-${seq}.bin`;
export const segmentName = (level: Level, start: number, seq: number) => `${level}-${start}-${seq}.seg`;

const WAL = /^wal-(\d+)\.log$/;
const SEGMENT = new RegExp(`^(?:${LEVELS.join("|")})-\\d+-\\d+\\.seg$`);
const DEDUPE = /^dedupe-\d+\.bin$/;
const TEMPORARY = /^(?:manifest\.json|dedupe-\d+\.bin)\.tmp$/;

export const isSegmentName = (file: string) => SEGMENT.test(file);

/** A file the manifest must mention to be live. Strict, so cleanup never deletes someone else's file. */
export const isManagedName = (file: string) => SEGMENT.test(file) || DEDUPE.test(file) || TEMPORARY.test(file);

export function walSeq(file: string): number | undefined {
  const match = WAL.exec(file);
  return match ? Number(match[1]) : undefined;
}
