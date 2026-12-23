import { FOLDER, METRIC } from "./aggregate.ts";
import { BINARY_CONTENT_TYPE, BINARY_FORMAT, JSON_FORMAT } from "./batch.ts";
import { InputError, validateMetricName, validatePath } from "./names.ts";
import { InconsistentStateError, OverloadedError, type Store } from "./store.ts";
import {
  isLevel, LEVELS, MAX_TIMESTAMP, MIN_TIMESTAMP, parseIsoTime, windowEnd, windowStart, type Level,
} from "./window.ts";

const DEFAULT_TOP_N = 10;
const MAX_TOP_N = 1000;

interface Context {
  store: Store;
  request: Request;
  params: URLSearchParams;
  now: number;
}

/** Each returns the JSON body of a 200 response, or throws. */
const ROUTES: Record<string, (context: Context) => object | Promise<object>> = {
  "POST /samples": postSamples,
  "GET /stats": getStats,
  "GET /top": getTop,
  "GET /status": ({ store }) => ({ ...store.status(), rssBytes: process.memoryUsage.rss() }),
};

export function createHandler(store: Store, now: () => number = Date.now) {
  return async (request: Request): Promise<Response> => {
    try {
      const url = new URL(request.url);
      const route = ROUTES[`${request.method} ${url.pathname}`];
      if (!route) return Response.json({ error: "not found" }, { status: 404 });
      return Response.json(await route({ store, request, params: url.searchParams, now: now() }));
    } catch (err) {
      return errorResponse(err);
    }
  };
}

function errorResponse(err: unknown): Response {
  if (err instanceof InputError) return Response.json({ error: err.message }, { status: 400 });
  if (err instanceof OverloadedError) {
    return Response.json({ error: err.message }, { status: 503, headers: { "retry-after": "1" } });
  }
  console.error(err);
  if (err instanceof InconsistentStateError) process.exit(1); // Restarting replays the WAL correctly.
  return Response.json({ error: "internal error" }, { status: 500 });
}

async function postSamples({ store, request }: Context) {
  const binary = mediaType(request.headers.get("content-type")) === BINARY_CONTENT_TYPE;
  const body = new Uint8Array(await request.arrayBuffer());
  return store.ingest(body, binary ? BINARY_FORMAT : JSON_FORMAT);
}

/** "Text/Plain; charset=utf-8" -> "text/plain". Case and parameters don't change what the body is. */
const mediaType = (contentType: string | null) => contentType?.split(";", 1)[0].trim().toLowerCase();

function getStats({ store, params, now }: Context) {
  const metric = params.get("metric");
  const folder = params.get("folder");
  if ((metric === null) === (folder === null)) throw new InputError("pass exactly one of metric or folder");
  const { level, start } = parseWindow(params, now);
  if (metric !== null) validateMetricName(metric);
  else validatePath(folder!);
  const { min, max, sum, count } = store.aggregate((metric ?? folder)!, metric !== null ? METRIC : FOLDER, level, start);
  return {
    ...(metric !== null ? { metric } : { folder }),
    ...describeWindow(level, start),
    count,
    min: count ? min : null,
    max: count ? max : null,
    sum: count ? sum : null,
    avg: count ? sum / count : null,
  };
}

async function getTop({ store, params, now }: Context) {
  const folder = params.get("folder");
  if (folder !== null) validatePath(folder);
  const { level, start } = parseWindow(params, now);
  const n = Number(params.get("n") ?? DEFAULT_TOP_N);
  if (!Number.isInteger(n) || n < 1 || n > MAX_TOP_N) throw new InputError(`n must be an integer from 1 to ${MAX_TOP_N}`);
  return { folder, ...describeWindow(level, start), entries: await store.top(folder ?? "", level, start, n) };
}

function parseWindow(params: URLSearchParams, now: number): { level: Level; start: number } {
  const level = params.get("window");
  if (!isLevel(level)) {
    throw new InputError(`window must be ${LEVELS.slice(0, -1).join(", ")} or ${LEVELS[LEVELS.length - 1]}`);
  }
  const at = params.get("at");
  return { level, start: windowStart(level, at === null ? now : parseAt(at)) };
}

function parseAt(at: string): number {
  const isEpoch = /^\d+$/.test(at);
  // A "+" typed into a URL without encoding arrives as a space, and no time has a space before its offset.
  const ts = isEpoch ? Number(at) : parseIsoTime(at.replace(/ (\d{2}:\d{2})$/, "+$1"));
  if (!(ts >= (isEpoch ? MIN_TIMESTAMP : 0) && ts < MAX_TIMESTAMP)) {
    throw new InputError("at must be epoch milliseconds or an ISO 8601 (a date, or a time with Z or an offset)");
  }
  return ts;
}

const describeWindow = (level: Level, start: number) => ({
  window: level,
  start: new Date(start).toISOString(),
  end: new Date(windowEnd(level, start)).toISOString(),
});
