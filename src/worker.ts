import { runJob, type Job } from "./jobs.ts";

declare const self: Worker;

self.onmessage = (event: MessageEvent<Job>) => {
  try {
    self.postMessage({ segments: runJob(event.data) });
  } catch (err) {
    self.postMessage({ error: err instanceof Error ? err.stack ?? err.message : String(err) });
  }
};
