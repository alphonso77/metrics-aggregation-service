import { describe, expect, test } from "bun:test";
import { BINARY_CONTENT_TYPE } from "../src/batch.ts";
import { createHandler } from "../src/http.ts";
import { openStore, toBinary } from "./helpers.ts";

const T = "2026-03-10T14:20:00Z";
const TS = Date.parse(T);

function client() {
  const handle = createHandler(openStore());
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
