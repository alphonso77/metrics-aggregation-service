import { InputError, validateIngestName } from "./names.ts";
import { HOUR_MS, MAX_TIMESTAMP, MIN_TIMESTAMP, parseIsoTime, windowStart } from "./window.ts";

/** A decoded request. Each distinct name appears once; samples refer to it by index. */
export interface Batch {
  names: string[];
  nameIndex: Uint32Array;
  timestamps: Float64Array;
  values: Float64Array;
}

export const JSON_FORMAT = 0;
export const BINARY_FORMAT = 1;
export type Format = typeof JSON_FORMAT | typeof BINARY_FORMAT;
export const BINARY_CONTENT_TYPE = "application/x-metrics-batch";

const MAGIC = 0x3147414d; // "MAG1", little-endian
const HEADER_BYTES = 16;
const MAX_VALUE = 1e280; // Leaves room to sum any realistic number of samples without overflow.
const MAX_HOURS = 10_000; // Each hour costs a table and a file. This still fits a year per batch.

const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function decodeText(bytes: Uint8Array): string {
  try {
    return utf8.decode(bytes);
  } catch {
    throw new InputError("body is not valid UTF-8");
  }
}

/** Only checks the layout. Batches from callers must also pass validateBatch. */
export function decodeBatch(body: Uint8Array, format: Format): Batch {
  return format === BINARY_FORMAT ? decodeBinary(body) : decodeJson(body);
}

/**
 * Throws InputError if any sample is bad. Separate from decoding because WAL replay must skip it:
 * those batches were already accepted, and a rule added since then must not block a restart.
 */
export function validateBatch(batch: Batch): void {
  for (const name of batch.names) validateIngestName(name);
  const { nameIndex, timestamps, values } = batch;
  const hours = new Set<number>();
  let hour = NaN;
  for (let i = 0; i < values.length; i++) {
    if (!(Math.abs(values[i]) <= MAX_VALUE)) {
      throw new InputError(`sample ${i}: value must be a finite number within +/-${MAX_VALUE}`);
    }
    const ts = timestamps[i];
    if (!(ts >= MIN_TIMESTAMP && ts < MAX_TIMESTAMP)) {
      throw new InputError(`sample ${i}: timestamp must be epoch milliseconds or an ISO 8601 string with Z or an offset`);
    }
    if (!(ts >= hour && ts < hour + HOUR_MS)) {
      hour = windowStart("hour", ts);
      if (hours.add(hour).size > MAX_HOURS) throw new InputError(`a batch may span at most ${MAX_HOURS} distinct hours`);
    }
    if (nameIndex[i] >= batch.names.length) throw new InputError(`sample ${i}: name index out of range`);
  }
}

/** Accepts one sample object or an array: {"name", "value", "timestamp"}. */
function decodeJson(body: Uint8Array): Batch {
  let parsed: unknown;
  // No JSON starts with these bytes, and "not valid UTF-8" wouldn't say what to change.
  if (body.length >= 4 && new DataView(body.buffer, body.byteOffset).getUint32(0, true) === MAGIC) {
    throw new InputError(`body is a binary batch: send it with Content-Type: ${BINARY_CONTENT_TYPE}`);
  }
  const text = decodeText(body);
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new InputError("body is not valid JSON");
  }
  const samples = Array.isArray(parsed) ? parsed : [parsed];
  const n = samples.length;
  if (n === 0) throw new InputError("batch is empty");

  const names: string[] = [];
  const indexOf = new Map<string, number>();
  const nameIndex = new Uint32Array(n);
  const timestamps = new Float64Array(n);
  const values = new Float64Array(n);
  for (let i = 0; i < n; i++) {
    const s = samples[i];
    if (s === null || typeof s !== "object") throw new InputError(`sample ${i}: must be an object`);
    if (typeof s.value !== "number") throw new InputError(`sample ${i}: value must be a finite number`);
    let index = indexOf.get(s.name);
    if (index === undefined) {
      index = names.length;
      names.push(s.name);
      indexOf.set(s.name, index);
    }
    nameIndex[i] = index;
    values[i] = s.value;
    timestamps[i] = typeof s.timestamp === "string" ? parseIsoTime(s.timestamp)
      : typeof s.timestamp === "number" ? s.timestamp : NaN;
  }
  return { names, nameIndex, timestamps, values };
}

/**
 * Binary layout, little-endian:
 *   u32 magic, u32 sample count, u32 name count, u32 byte length of names
 *   f64 timestamps[], f64 values[], u32 nameIndex[], then the names joined by "\n"
 * Columns are read in place as typed arrays, so there is no per-sample parsing.
 */
function decodeBinary(body: Uint8Array): Batch {
  if (body.byteLength < HEADER_BYTES) throw new InputError("binary batch is truncated");
  if (body.byteOffset % 8 !== 0) body = body.slice(); // Typed arrays need 8-byte alignment.
  const [magic, n, nameCount, nameBytes] = new Uint32Array(body.buffer, body.byteOffset, 4);
  if (magic !== MAGIC) throw new InputError("not a binary metrics batch");
  if (n === 0) throw new InputError("batch is empty");
  const namesAt = HEADER_BYTES + n * 20;
  if (body.byteLength !== namesAt + nameBytes) throw new InputError("binary batch has the wrong length");

  const at = body.byteOffset + HEADER_BYTES;
  const names = decodeText(body.subarray(namesAt)).split("\n");
  if (names.length !== nameCount) throw new InputError("binary batch has the wrong name count");
  return {
    names,
    timestamps: new Float64Array(body.buffer, at, n),
    values: new Float64Array(body.buffer, at + n * 8, n),
    nameIndex: new Uint32Array(body.buffer, at + n * 16, n),
  };
}

export function encodeBinary(batch: Batch): Uint8Array<ArrayBuffer> {
  const n = batch.values.length;
  const names = new TextEncoder().encode(batch.names.join("\n"));
  const body = new Uint8Array(HEADER_BYTES + n * 20 + names.length);
  new Uint32Array(body.buffer, 0, 4).set([MAGIC, n, batch.names.length, names.length]);
  new Float64Array(body.buffer, HEADER_BYTES, n).set(batch.timestamps);
  new Float64Array(body.buffer, HEADER_BYTES + n * 8, n).set(batch.values);
  new Uint32Array(body.buffer, HEADER_BYTES + n * 16, n).set(batch.nameIndex);
  body.set(names, HEADER_BYTES + n * 20);
  return body;
}
