import { describe, expect, test } from "bun:test";
import { join } from "node:path";
import { BINARY_CONTENT_TYPE, JSON_FORMAT } from "../src/batch.ts";
import { Deduper } from "../src/dedupe.ts";
import { createHandler } from "../src/http.ts";
import { MAX_NAME_DEPTH } from "../src/names.ts";
import { WalWriter } from "../src/wal.ts";
import { openStore, tempDir, toBinary, toJson } from "./helpers.ts";

const T = "2026-03-10T14:20:00Z";
const TS = Date.parse(T);

function client(dir = tempDir()) {
  const handle = createHandler(openStore({ dir }));
  const send = async (request: Request) => {
    const res = await handle(request);
    const text = await res.text();
    return { status: res.status, bytes: text.length, body: JSON.parse(text) };
  };
  return {
    get: (path: string) => send(new Request(`http://x${path}`)),
    post: (body: string | Uint8Array<ArrayBuffer>, type = "application/json") =>
      send(new Request("http://x/samples", { method: "POST", body, headers: { "content-type": type } })),
  };
}

const json = (name: string) => JSON.stringify([{ name, value: 1, timestamp: T }]);
const binary = (name: string) => toBinary([{ name, value: 1, timestamp: TS }]);

describe("rejected names in error messages", () => {
  test("an overlong name without a slash is rejected for its length and not echoed", async () => {
    const res = await client().post(json("x".repeat(2000)));
    expect(res.status).toBe(400);
    expect(res.body.error).toContain("longer than");
    expect(res.bytes).toBeLessThan(1024);
  });

  test("a long invalid name is echoed only in part", async () => {
    // 1,024 NUL bytes pass the length check, and escaping would make each one six characters.
    const res = await client().post(binary("a/" + "\0".repeat(1022)), BINARY_CONTENT_TYPE);
    expect(res.status).toBe(400);
    expect(res.body.error).toContain("control characters");
    expect(res.bytes).toBeLessThan(1024);
  });

  test("a short invalid name is echoed in full", async () => {
    const c = client();
    expect((await c.post(json("latency"))).body.error).toContain('invalid metric name "latency"');
    expect((await c.post(json("a//b"))).body.error).toContain('invalid name "a//b"');
  });
});

describe("name depth", () => {
  const deep = (segments: number) => Array.from({ length: segments }, (_, i) => `s${i}`).join("/");

  test("a name with exactly the most path segments is accepted in both formats and reads back", async () => {
    const c = client();
    const name = deep(MAX_NAME_DEPTH);
    expect(MAX_NAME_DEPTH).toBe(32);
    expect((await c.post(json(name))).body).toEqual({ accepted: 1, duplicate: false });
    expect((await c.post(binary(name), BINARY_CONTENT_TYPE)).body).toEqual({ accepted: 1, duplicate: false });
    expect((await c.get(`/stats?metric=${name}&window=hour&at=${T}`)).body.count).toBe(2);
    expect((await c.get(`/stats?folder=${deep(MAX_NAME_DEPTH - 1)}&window=hour&at=${T}`)).body.count).toBe(2);
  });

  test("one segment more is rejected in both formats and changes no state", async () => {
    const c = client();
    await c.post(json("a/b"));
    const before = (await c.get("/status")).body;
    const name = deep(MAX_NAME_DEPTH + 1);
    for (const res of [await c.post(json(name)), await c.post(binary(name), BINARY_CONTENT_TYPE)]) {
      expect(res.status).toBe(400);
      expect(res.body.error).toContain("has 33 path segments");
      expect(res.body.error).toContain("the limit is 32");
    }
    // One good name beside the deep one: the batch is still all-or-nothing.
    expect((await c.post(JSON.stringify([
      { name: "a/c", value: 1, timestamp: T }, { name, value: 1, timestamp: T },
    ]))).status).toBe(400);
    const after = (await c.get("/status")).body;
    expect(after.memoryNodes).toBe(before.memoryNodes);
    expect([after.batches, after.samples, after.walBytes]).toEqual([before.batches, before.samples, before.walBytes]);
    expect((await c.get(`/stats?folder=s0&window=hour&at=${T}`)).body.count).toBe(0);
  });

  test("queries accept deeper paths, so anything already stored stays readable", async () => {
    const c = client();
    const name = deep(MAX_NAME_DEPTH + 8);
    expect((await c.get(`/stats?folder=${name}&window=hour&at=${T}`)).status).toBe(200);
    expect((await c.get(`/stats?metric=${name}&window=hour&at=${T}`)).status).toBe(200);
    expect((await c.get(`/top?folder=${name}&window=hour&at=${T}`)).status).toBe(200);
  });

  test("a deeper name logged before the limit existed is replayed and reads back", async () => {
    const dir = tempDir();
    const name = deep(MAX_NAME_DEPTH + 8);
    const body = toJson([{ name, value: 5, timestamp: TS }]);
    const wal = new WalWriter(join(dir, "wal-1.log"));
    wal.append(body, JSON_FORMAT, Deduper.hash(body), TS);
    await wal.close();
    const c = client(dir);
    expect((await c.get(`/stats?metric=${name}&window=hour&at=${T}`)).body.sum).toBe(5);
    expect((await c.get(`/stats?folder=${deep(MAX_NAME_DEPTH + 7)}&window=hour&at=${T}`)).body.sum).toBe(5);
  });
});

describe("binary content type", () => {
  for (const type of ["Application/X-Metrics-Batch", "application/x-metrics-batch; charset=binary", " application/x-metrics-batch ;v=1"]) {
    test(`a binary batch sent as "${type}" is accepted`, async () => {
      const c = client();
      expect(await c.post(binary("a/b"), type)).toMatchObject({ status: 200, body: { accepted: 1, duplicate: false } });
      expect((await c.get(`/stats?metric=a/b&window=hour&at=${T}`)).body.count).toBe(1);
    });
  }

  test("a binary batch sent without the binary content type is told which one to send", async () => {
    for (const type of ["application/json", "application/octet-stream", "application/x-metrics-batch-v2"]) {
      const res = await client().post(binary("a/b"), type);
      expect(res.status).toBe(400);
      expect(res.body.error).toContain(`send it with Content-Type: ${BINARY_CONTENT_TYPE}`);
    }
  });

  test("JSON is still read as JSON whatever its content type says", async () => {
    const c = client();
    expect((await c.post(json("a/b"), "text/plain; charset=utf-8")).body.accepted).toBe(1);
    expect((await c.post(json("a/c"), "")).body.accepted).toBe(1);
  });
});

describe("the at parameter", () => {
  test("an offset whose + was not encoded means the same as the encoded one", async () => {
    const c = client();
    await c.post(json("a/b"));
    for (const time of ["2026-03-10T14:20:00+00:00", "2026-03-10T16:20:00+02:00", "2026-03-10T16:20+02:00"]) {
      const encoded = await c.get(`/stats?metric=a/b&window=hour&at=${time.replace("+", "%2B")}`);
      expect(encoded.body).toMatchObject({ start: "2026-03-10T14:00:00.000Z", end: "2026-03-10T15:00:00.000Z", count: 1 });
      expect(await c.get(`/stats?metric=a/b&window=hour&at=${time}`)).toEqual(encoded);
    }
  });

  test("a space anywhere else is still rejected", async () => {
    for (const at of ["2026-03-10 14:20", "2026-03-10T14:20:00 ", "2026-03-10T14:20:00  02:00", "2026-03-10 02:00", " 02:00"]) {
      expect((await client().get(`/stats?metric=a/b&window=hour&at=${at}`)).status).toBe(400);
    }
  });
});

describe("the n parameter", () => {
  test("must be plain decimal digits", async () => {
    const c = client();
    for (const n of ["0x10", "0b11", "1e2", "%205%20", "+5", "5.0", "1_0", "%0A2", "", "-1", "Infinity"]) {
      const res = await c.get(`/top?window=hour&n=${n}`);
      expect([n, res.status]).toEqual([n, 400]);
      expect(res.body.error).toContain("n must be an integer from 1 to 1000");
    }
    for (const n of ["0", "1001", "99999999999999999999999"]) {
      expect([n, (await c.get(`/top?window=hour&n=${n}`)).status]).toEqual([n, 400]);
    }
  });

  test("ordinary values are still accepted", async () => {
    const c = client();
    await c.post(JSON.stringify(Array.from({ length: 7 }, (_, i) => ({ name: `f/m${i}`, value: i, timestamp: T }))));
    expect((await c.get(`/top?folder=f&window=hour&at=${T}&n=5`)).body.entries).toHaveLength(5);
    expect((await c.get(`/top?folder=f&window=hour&at=${T}&n=1000`)).body.entries).toHaveLength(7);
    expect((await c.get(`/top?folder=f&window=hour&at=${T}&n=1`)).body.entries).toHaveLength(1);
    expect((await c.get(`/top?folder=f&window=hour&at=${T}`)).body.entries).toHaveLength(7);
  });
});

describe("repeated query parameters", () => {
  const cases: [string, string][] = [
    ["window", "/stats?metric=a/b&window=hour&window=day"],
    ["at", `/stats?metric=a/b&window=hour&at=${T}&at=2026-03-11`],
    ["metric", "/stats?metric=a/b&metric=a/c&window=hour"],
    ["folder", "/stats?folder=a&folder=b&window=hour"],
    ["folder", "/top?folder=a&folder=b&window=hour"],
    ["window", "/top?window=hour&window=hour"],
    ["n", "/top?window=hour&n=1&n=x"],
    ["n", "/top?window=hour&n=1&n=1"],
  ];
  for (const [name, path] of cases) {
    test(`${path} is rejected, naming ${name}`, async () => {
      const res = await client().get(path);
      expect(res.status).toBe(400);
      expect(res.body.error).toBe(`${name} was given more than once`);
    });
  }
});
