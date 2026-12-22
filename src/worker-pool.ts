import type { Job, JobRunner } from "./jobs.ts";
import type { Segment } from "./manifest.ts";

/** One thread per job type, so a long merge can't delay checkpoints. Each runs one job at a time. */
export function createWorkerRunner(): JobRunner {
  const threads = new Map<Job["type"], Worker>();
  return (job) => new Promise<Segment[]>((resolve, reject) => {
    let worker = threads.get(job.type);
    if (!worker) {
      worker = new Worker(new URL("./worker.ts", import.meta.url));
      worker.unref();
      threads.set(job.type, worker);
    }
    worker.onmessage = ({ data }) => (data.error ? reject(new Error(data.error)) : resolve(data.segments));
    worker.onerror = (event) => {
      threads.delete(job.type); // Start a fresh thread next time.
      reject(new Error(`worker failed: ${event.message}`));
    };
    worker.postMessage(job);
  });
}
