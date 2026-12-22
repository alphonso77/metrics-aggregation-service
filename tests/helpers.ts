import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { encodeBinary, JSON_FORMAT } from "../src/batch.ts";
import { runJob } from "../src/jobs.ts";
import { Store, type StoreOptions } from "../src/store.ts";

export interface Sample {
  name: string;
  value: number;
  timestamp: number | string;
}

export const tempDir = () => mkdtempSync(join(tmpdir(), "metrics-"));

/** Runs jobs inline, so tests don't depend on worker timing. */
export const openStore = (options: Partial<StoreOptions> = {}) =>
  new Store({ dir: tempDir(), runJob: async (job) => runJob(job), ...options });

export const toJson = (samples: unknown) => new TextEncoder().encode(JSON.stringify(samples));
export const ingest = (store: Store, samples: Sample[]) => store.ingest(toJson(samples), JSON_FORMAT);

export function toBinary(samples: { name: string; value: number; timestamp: number }[]): Uint8Array<ArrayBuffer> {
  const names = [...new Set(samples.map((s) => s.name))];
  return encodeBinary({
    names,
    nameIndex: Uint32Array.from(samples, (s) => names.indexOf(s.name)),
    timestamps: Float64Array.from(samples, (s) => s.timestamp),
    values: Float64Array.from(samples, (s) => s.value),
  });
}
