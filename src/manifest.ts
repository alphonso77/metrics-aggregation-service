import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { writeFileAtomic } from "./files.ts";
import type { Segment } from "./jobs.ts";

/**
 * The single source of truth for which files are live. Replacing it atomically is the
 * commit point: files it doesn't mention are leftovers from a crash and get deleted.
 */
export interface Manifest {
  nextSeq: number;
  /** WAL files numbered below this are already in segments. */
  walFloor: number;
  dedupeFile: string | null;
  segments: Segment[];
}

const FILE = "manifest.json";

export function loadManifest(dir: string): Manifest {
  const path = join(dir, FILE);
  if (!existsSync(path)) return { nextSeq: 1, walFloor: 0, dedupeFile: null, segments: [] };
  return JSON.parse(readFileSync(path, "utf8"));
}

export function saveManifest(dir: string, manifest: Manifest): void {
  writeFileAtomic(join(dir, FILE), new TextEncoder().encode(JSON.stringify(manifest)));
}
