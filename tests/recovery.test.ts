import { describe, expect, spyOn, test } from "bun:test";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { METRIC } from "../src/aggregate.ts";
import { VERSION, type Manifest } from "../src/manifest.ts";
import { windowStart } from "../src/window.ts";
import { ingest, openStore, tempDir } from "./helpers.ts";

const T = Date.parse("2026-03-10T14:20:00Z");
const DAY = windowStart("day", T);

const readManifest = (dir: string): Manifest => JSON.parse(readFileSync(join(dir, "manifest.json"), "utf8"));
const filesIn = (dir: string, pattern: RegExp) => readdirSync(dir).filter((f) => pattern.test(f)).sort();
const count = (store: ReturnType<typeof openStore>, name = "a/b") => store.aggregate(name, METRIC, "day", DAY).count;

describe("the manifest's version", () => {
  for (const version of [0, undefined]) {
    test(`is raised to this server's by the first commit (found: ${version ?? "none"})`, async () => {
      const dir = tempDir();
      writeFileSync(join(dir, "manifest.json"), JSON.stringify({ version, nextSeq: 1, walFloor: 0, dedupeFile: null, segments: [] }));
      const store = openStore({ dir });
      ingest(store, [{ name: "a/b", value: 5, timestamp: T }]);
      await store.checkpoint();
      expect(readManifest(dir).version).toBe(VERSION);
      expect(count(openStore({ dir }))).toBe(1);
    });
  }
});
