import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { writeFileAtomic } from "./files.ts";
import { isSegmentName, MANIFEST_NAME } from "./layout.ts";
import type { Level } from "./window.ts";

/** One immutable sorted file, holding one window's rows. */
export interface Segment {
  file: string;
  level: Level;
  start: number;
  rows: number;
  bytes: number;
  /** True once this data is also in a file of the next level up. */
  rolledUp: boolean;
}

/**
 * The single source of truth for which files are live. Replacing it atomically is the
 * commit point: files it doesn't mention are leftovers from a crash and get deleted.
 */
export interface Manifest {
  /** The newest code that has written the directory. Manifests without one are version 1. */
  version: number;
  nextSeq: number;
  /** WAL files numbered below this are already in segments. */
  walFloor: number;
  dedupeFile: string | null;
  segments: Segment[];
}

/** Raise when older code could misread the data directory. */
export const VERSION = 1;

/** Also creates the manifest of a new directory, so that a missing one always means it was lost. */
export function loadManifest(dir: string): Manifest {
  const path = join(dir, MANIFEST_NAME);
  if (existsSync(path)) {
    const manifest: Manifest = { version: 1, ...JSON.parse(readFileSync(path, "utf8")) };
    if (manifest.version > VERSION) {
      throw new Error(`${path} has version ${manifest.version}, but this server only supports up to ${VERSION}`);
    }
    return manifest;
  }
  if (readdirSync(dir).some(isSegmentName)) {
    // Carrying on would treat every segment as a crash leftover and delete it.
    throw new Error(
      `${path} is missing but ${dir} has .seg files; restore it from a backup. `
      + "(Only if wal-1.log is still there, the first checkpoint never finished and the .seg files can be deleted.)",
    );
  }
  const manifest: Manifest = { version: VERSION, nextSeq: 1, walFloor: 0, dedupeFile: null, segments: [] };
  saveManifest(dir, manifest);
  return manifest;
}

export function saveManifest(dir: string, manifest: Manifest): void {
  writeFileAtomic(join(dir, MANIFEST_NAME), new TextEncoder().encode(JSON.stringify(manifest)));
}
