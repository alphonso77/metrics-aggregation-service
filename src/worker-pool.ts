import type { Job, JobRunner } from "./jobs.ts";

type Result = Awaited<ReturnType<JobRunner>>;
interface Waiting {
  resolve: (result: Result) => void;
  reject: (err: Error) => void;
}

const startWorker = () => new Worker(new URL("./worker.ts", import.meta.url));

/** One thread per job type, so a long merge can't delay checkpoints. Each runs one job at a time. */
export function createWorkerRunner(start: () => Worker = startWorker): JobRunner {
  const threads = new Map<Job["type"], { worker: Worker; waiting: Waiting[] }>();

  function threadFor(type: Job["type"]) {
    const running = threads.get(type);
    if (running) return running;
    // Handlers belong to the thread, not to a job: answers come back in the order jobs were sent.
    const thread = { worker: start(), waiting: [] as Waiting[] };
    /** However the thread ends, its jobs must settle: a checkpoint that never does blocks ingest for good. */
    const fail = (reason: string) => {
      if (threads.get(type) === thread) threads.delete(type); // Start a fresh thread next time.
      thread.worker.terminate();
      for (const job of thread.waiting.splice(0)) job.reject(new Error(reason));
    };
    thread.worker.unref();
    thread.worker.onmessage = ({ data }) => {
      const job = thread.waiting.shift();
      if (job) data.error ? job.reject(new Error(data.error)) : job.resolve(data.segments);
    };
    thread.worker.onerror = (event) => fail(`worker failed: ${event.message}`);
    thread.worker.addEventListener("close", () => fail("worker exited before finishing its job"));
    threads.set(type, thread);
    return thread;
  }

  return (job) => new Promise<Result>((resolve, reject) => {
    const thread = threadFor(job.type);
    thread.waiting.push({ resolve, reject });
    thread.worker.postMessage(job);
  });
}
