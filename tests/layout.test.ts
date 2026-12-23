import { describe, expect, spyOn, test } from "bun:test";
import * as fs from "node:fs";
import { basename } from "node:path";
import { METRIC } from "../src/aggregate.ts";
import {
  dedupeName, isManagedName, isSegmentName, MANIFEST_NAME, segmentName, walName, walSeq,
} from "../src/layout.ts";
import { LEVELS, windowStart } from "../src/window.ts";
import { ingest, openStore, tempDir } from "./helpers.ts";

const T = Date.parse("2026-03-10T14:20:00Z");
const SEQS = [0, 1, 42, 1_234_567_890];

// Each name is built in one place and recognized in another. If the two drift apart, startup
// silently skips unreplayed WAL files or never deletes crash leftovers.
describe("every file name the service builds is one it recognizes", () => {
  test("a WAL name gives back its sequence number", () => {
    for (const seq of SEQS) expect(walSeq(walName(seq))).toBe(seq);
  });

  test("a dedupe snapshot name is managed", () => {
    for (const seq of SEQS) expect(isManagedName(dedupeName(seq))).toBe(true);
  });

  test("a segment name of every level is a segment and is managed", () => {
    for (const level of LEVELS) {
      for (const seq of SEQS) {
        const name = segmentName(level, windowStart(level, T), seq);
        expect(isSegmentName(name)).toBe(true);
        expect(isManagedName(name)).toBe(true);
      }
    }
  });

  test("names that only look similar are not the service's", () => {
    for (const name of ["firmware.bin", "notes.tmp", "video.seg", "wal-x.log"]) {
      expect(isManagedName(name)).toBe(false);
      expect(isSegmentName(name)).toBe(false);
      expect(walSeq(name)).toBeUndefined();
    }
  });
});

describe("a write interrupted before its rename", () => {
  const cases: [string, (target: string) => boolean][] = [
    ["the manifest", (target) => target === MANIFEST_NAME],
    ["a dedupe snapshot", (target) => target !== MANIFEST_NAME],
  ];
  for (const [what, isTarget] of cases) {
    test(`leaves a temporary file for ${what} that the next start deletes`, async () => {
      const dir = tempDir();
      const store = openStore({ dir });
      ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
      const rename = fs.renameSync;
      let leftover: string | undefined;
      // files.ts imports renameSync by name; under Bun, spying on the module object still intercepts it.
      const spy = spyOn(fs, "renameSync").mockImplementation((from, to) => {
        if (!isTarget(basename(String(to)))) return rename(from, to);
        leftover = basename(String(from)); // Whatever writeFileAtomic really calls its temporary file.
        throw new Error("EIO");
      });
      await expect(store.checkpoint()).rejects.toThrow("EIO");
      spy.mockRestore();
      expect(fs.readdirSync(dir)).toContain(leftover!);

      const reopened = openStore({ dir });
      expect(fs.readdirSync(dir)).not.toContain(leftover!);
      expect(reopened.aggregate("a/b", METRIC, "hour", windowStart("hour", T)).sum).toBe(5);
    });
  }
});
