import { describe, expect, test } from "bun:test";
import { createHandler } from "../src/http.ts";
import { BINARY_CONTENT_TYPE } from "../src/batch.ts";
import { openStore, tempDir, toBinary } from "./helpers.ts";

const T = "2026-03-10T14:20:00Z";

function client() {
  const handle = createHandler(openStore());
  return {
    get: async (path: string) => {
      const res = await handle(new Request(`http://x${path}`));
      return { status: res.status, body: await res.json() as any };
    },
    post: async (body: string | Uint8Array<ArrayBuffer>, type = "application/json") => {
      const res = await handle(new Request("http://x/samples", { method: "POST", body, headers: { "content-type": type } }));
      return { status: res.status, body: await res.json() as any };
    },
  };
}

describe("ingest validation", () => {
  const sample = (over: object) => JSON.stringify([{ name: "a/b", value: 1, timestamp: T, ...over }]);
  const cases: [string, string, string][] = [
    ["name without a slash", sample({ name: "latency" }), "at least one slash"],
    ["leading slash", sample({ name: "/a/b" }), "must not be empty"],
    ["trailing slash", sample({ name: "a/" }), "must not be empty"],
    ["empty segment", sample({ name: "a//b" }), "must not be empty"],
    ["control character", sample({ name: "a/b\n" }), "control characters"],
    ["non-string name", sample({ name: 5 }), "must be a string"],
    ["overlong name", sample({ name: "a/" + "b".repeat(2000) }), "longer than"],
    ["string value", sample({ value: "1" }), "finite number"],
    ["infinite value", '[{"name":"a/b","value":1e999,"timestamp":1773152400000}]', "finite number"],
    ["timestamp in seconds", sample({ timestamp: 1773152400 }), "epoch milliseconds"],
    ["unparseable timestamp", sample({ timestamp: "yesterday" }), "epoch milliseconds"],
    ["timestamp without a timezone", sample({ timestamp: "2026-03-10T14:20:00" }), "with Z or an offset"],
    ["impossible date", sample({ timestamp: "2026-02-30T00:00:00Z" }), "epoch milliseconds"],
    ["value that could overflow a sum", sample({ value: 1e308 }), "finite number"],
    ["too many distinct hours", JSON.stringify(Array.from({ length: 10_001 }, (_, i) => (
      { name: "a/b", value: 1, timestamp: 1e12 + i * 3_600_000 }))), "distinct hours"],
    ["missing timestamp", sample({ timestamp: undefined }), "epoch milliseconds"],
    ["empty batch", "[]", "empty"],
    ["malformed JSON", "{", "not valid JSON"],
    ["null sample", "[null]", "must be an object"],
  ];
  for (const [label, body, message] of cases) {
    test(`rejects ${label}`, async () => {
      const res = await client().post(body);
      expect(res.status).toBe(400);
      expect(res.body.error).toContain(message);
    });
  }

  test("rejects malformed binary batches", async () => {
    const good = toBinary([{ name: "a/b", value: 1, timestamp: Date.parse(T) }]);
    const badIndex = good.slice();
    badIndex[16 + 16] = 7;
    for (const body of [good.slice(0, 10), good.slice(0, -1), new Uint8Array(64), badIndex]) {
      expect((await client().post(body, BINARY_CONTENT_TYPE)).status).toBe(400);
    }
  });
});

describe("query endpoints", () => {
  test("stats and top over HTTP", async () => {
    const c = client();
    expect((await c.post(JSON.stringify({ name: "api/x/ms", value: 10, timestamp: T }))).body.accepted).toBe(1);
    await c.post(toBinary([{ name: "api/x/ms", value: 20, timestamp: Date.parse(T) }]), BINARY_CONTENT_TYPE);
    expect((await c.get(`/stats?metric=api/x/ms&window=month&at=${T}`)).body).toEqual({
      metric: "api/x/ms", window: "month", start: "2026-03-01T00:00:00.000Z", end: "2026-04-01T00:00:00.000Z",
      count: 2, min: 10, max: 20, sum: 30, avg: 15,
    });
    expect((await c.get(`/stats?folder=api&window=hour&at=${T}`)).body.sum).toBe(30);
    expect((await c.get(`/top?window=day&at=${T}`)).body.entries).toEqual([{ name: "api", path: "api", type: "folder", sum: 30 }]);
    expect((await c.get(`/top?folder=api&window=day&at=${T}&n=1`)).body.entries[0].path).toBe("api/x");
  });

  test("a metric's average is sum / count, not the midpoint of min and max", async () => {
    const c = client();
    await c.post(JSON.stringify([1, 2, 6].map((value) => ({ name: "a/b", value, timestamp: T }))));
    const { body } = await c.get(`/stats?metric=a/b&window=hour&at=${T}`);
    expect([body.count, body.min, body.max, body.sum]).toEqual([3, 1, 6, 9]);
    expect(body.avg).toBe(3); // The midpoint would be 3.5.
  });

  test("a folder's average weights samples, not metrics", async () => {
    const c = client();
    await c.post(JSON.stringify([
      ...[10, 10, 10].map((value) => ({ name: "f/x", value, timestamp: T })),
      { name: "f/y", value: 50, timestamp: T },
    ]));
    const { body } = await c.get(`/stats?folder=f&window=hour&at=${T}`);
    expect([body.count, body.sum]).toEqual([4, 80]);
    expect(body.avg).toBe(20); // The average of the two metrics' averages, and the midpoint, would be 30.
  });

  test("an empty window returns count 0 and nulls", async () => {
    const { body } = await client().get(`/stats?folder=api&window=day&at=${T}`);
    expect([body.count, body.min, body.avg]).toEqual([0, null, null]);
  });

  test("rejects bad parameters", async () => {
    for (const path of [
      "/stats?window=day", "/stats?metric=a/b&folder=a&window=day", "/stats?metric=ab&window=day",
      "/stats?metric=a/b&window=week", "/stats?metric=a/b&window=day&at=nope", "/stats?metric=a/b&window=day&at=1773152400", "/stats?metric=a/b&window=day&at=8640000000000000", "/top?window=day&n=0", "/top?window=day&n=x",
    ]) expect((await client().get(path)).status).toBe(400);
    expect((await client().get("/nope")).status).toBe(404);
  });
});

test("the real server keeps every acknowledged batch through kill -9", async () => {
  const dir = tempDir();
  const start = async () => {
    const proc = Bun.spawn(["bun", "src/server.ts"], {
      env: { ...process.env, DATA_DIR: dir, PORT: "0", MAX_NODES: "300" }, // Low limit forces real worker checkpoints.
      stdout: "pipe", stderr: "inherit",
    });
    const { value } = await proc.stdout.getReader().read();
    const url = /http\S+/.exec(new TextDecoder().decode(value))![0];
    return { proc, url };
  };
  let { proc, url } = await start();
  let acked = 0;
  let sent = 0;
  const timer = setTimeout(() => proc.kill("SIGKILL"), 3500);
  try {
    for (;; sent++) {
      const body = JSON.stringify([{ name: `a/m${sent % 1000}`, value: 1, timestamp: Date.parse(T) + sent }]);
      if ((await fetch(`${url}samples`, { method: "POST", body })).ok) acked++;
    }
  } catch { /* The server was killed. */ }
  clearTimeout(timer);
  await proc.exited;
  ({ proc, url } = await start());
  try {
    const { count } = await (await fetch(`${url}stats?folder=a&window=day&at=${T}`)).json() as { count: number };
    const status = await (await fetch(`${url}status`)).json() as { segments: { hour: { files: number } } };
    expect(acked).toBeGreaterThan(100);
    expect(status.segments.hour.files).toBeGreaterThan(0);
    // The request in flight at the kill may or may not have been written.
    expect(count).toBeGreaterThanOrEqual(acked);
    expect(count).toBeLessThanOrEqual(acked + 1);
  } finally {
    proc.kill();
    await proc.exited;
  }
}, 20_000);
