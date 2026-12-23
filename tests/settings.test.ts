import { describe, expect, test } from "bun:test";
import { existsSync } from "node:fs";
import { readSettings } from "../src/settings.ts";
import { tempDir } from "./helpers.ts";

const LIMITS = ["MAX_WAL_BYTES", "MAX_NODES", "MAX_DEDUPE_HASHES", "HOT_FILES", "HOT_QUERIES"];
const NUMBERS = ["PORT", "WAL_SYNC_MS", ...LIMITS];

describe("settings", () => {
  test("defaults apply when nothing is set, and the limits are left to the store", () => {
    expect(readSettings({})).toEqual({
      port: 3000, host: "127.0.0.1", dataDir: "data", walSyncMs: 1000, wal: true,
      maxWalBytes: undefined, maxNodes: undefined, maxDedupeHashes: undefined, hotFiles: undefined, hotQueries: undefined,
    });
  });

  test("each variable sets its own setting", () => {
    expect(readSettings({
      PORT: "8080", HOST: "0.0.0.0", DATA_DIR: "/var/metrics", WAL_SYNC_MS: "250", MAX_WAL_BYTES: "1048576",
      MAX_NODES: "300", MAX_DEDUPE_HASHES: "5000", HOT_FILES: "4", HOT_QUERIES: "7", WAL: "off",
    })).toEqual({
      port: 8080, host: "0.0.0.0", dataDir: "/var/metrics", walSyncMs: 250, maxWalBytes: 1_048_576,
      maxNodes: 300, maxDedupeHashes: 5000, hotFiles: 4, hotQueries: 7, wal: false,
    });
  });

  test("the ends of each range are accepted", () => {
    expect(readSettings({ PORT: "0" }).port).toBe(0);
    expect(readSettings({ PORT: "65535" }).port).toBe(65_535);
    expect(readSettings({ WAL_SYNC_MS: "1" }).walSyncMs).toBe(1);
    expect(readSettings({ WAL_SYNC_MS: "2147483647" }).walSyncMs).toBe(2 ** 31 - 1);
    expect(readSettings({ MAX_NODES: "1" }).maxNodes).toBe(1);
  });

  test("an empty or blank value means unset, so the default applies", () => {
    const names = [...NUMBERS, "HOST", "DATA_DIR", "WAL"];
    for (const blank of ["", "  "]) {
      expect(readSettings(Object.fromEntries(names.map((name) => [name, blank])))).toEqual(readSettings({}));
    }
  });

  test("the WAL stays on unless it is set to off", () => {
    expect(readSettings({ WAL: "on" }).wal).toBe(true);
    expect(readSettings({ WAL: "off" }).wal).toBe(false);
  });

  const invalid: [string, string[], string][] = [
    ["a negative number", NUMBERS, "-1"],
    ["a fraction", NUMBERS, "1.5"],
    ["text", NUMBERS, "many"],
    ["a number with a unit", NUMBERS, "10s"],
    ["a number too large to be exact", NUMBERS, "1e300"],
    ["infinity", NUMBERS, "Infinity"],
    ["zero where at least 1 is needed", ["WAL_SYNC_MS", ...LIMITS], "0"],
    ["a port above 65535", ["PORT"], "65536"],
    ["a sync interval that would overflow the timer", ["WAL_SYNC_MS"], "2147483648"],
  ];
  for (const [label, names, value] of invalid) {
    test(`rejects ${label}, naming the variable`, () => {
      for (const name of names) expect(() => readSettings({ [name]: value })).toThrow(`${name} must be a whole number from `);
    });
  }

  test("the message gives the allowed range and the value", () => {
    expect(() => readSettings({ PORT: "70000" })).toThrow('PORT must be a whole number from 0 to 65535, not "70000"');
    expect(() => readSettings({ WAL_SYNC_MS: "1e12" })).toThrow("WAL_SYNC_MS must be a whole number from 1 to 2147483647");
  });
});

test("the server refuses to start on an invalid setting, before it touches the data directory", async () => {
  const dir = `${tempDir()}/data`;
  const proc = Bun.spawn(["bun", "src/server.ts"], {
    env: { ...process.env, DATA_DIR: dir, PORT: "0", MAX_NODES: "0" }, stdout: "pipe", stderr: "pipe",
  });
  const timer = setTimeout(() => proc.kill("SIGKILL"), 3000); // A server that did start must not outlive the test.
  const [code, errors] = await Promise.all([proc.exited, new Response(proc.stderr).text()]);
  clearTimeout(timer);
  expect(code).not.toBe(0);
  expect(errors).toContain("MAX_NODES must be a whole number from 1 to ");
  expect(existsSync(dir)).toBe(false);
});

test("MAX_DEDUPE_HASHES reaches the retry check of the real server", async () => {
  const proc = Bun.spawn(["bun", "src/server.ts"], {
    env: { ...process.env, DATA_DIR: tempDir(), PORT: "0", MAX_DEDUPE_HASHES: "2" }, stdout: "pipe", stderr: "pipe",
  });
  try {
    const { value } = await proc.stdout.getReader().read();
    const url = /http\S+/.exec(new TextDecoder().decode(value))![0];
    for (let i = 0; i < 5; i++) {
      const body = JSON.stringify({ name: "a/b", value: i, timestamp: "2026-03-10T14:20:00Z" });
      expect((await fetch(`${url}samples`, { method: "POST", body })).status).toBe(200);
    }
    const status = await (await fetch(`${url}status`)).json() as { earlyRotations: number };
    expect(status.earlyRotations).toBe(2); // Sets of two: the third and the fifth batch each found a full one.
  } finally {
    proc.kill();
    await proc.exited;
  }
});
