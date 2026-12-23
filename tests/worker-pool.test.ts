import { expect, test } from "bun:test";
import type { Job } from "../src/jobs.ts";
import { createWorkerRunner } from "../src/worker-pool.ts";
import { tempDir } from "./helpers.ts";

const realWorker = () => new Worker(new URL("../src/worker.ts", import.meta.url));
const brokenWorker = (source: string) => () =>
  new Worker(URL.createObjectURL(new Blob([source], { type: "application/typescript" })));

/** A runner whose threads come from `starts` in turn, then are real ones. Also returns the threads it made. */
function runnerWith(...starts: (() => Worker)[]) {
  const workers: Worker[] = [];
  const runJob = createWorkerRunner(() => {
    const worker = (starts.shift() ?? realWorker)();
    workers.push(worker);
    return worker;
  });
  return { runJob, workers };
}

const emptyCheckpoint = (): Job => ({ type: "checkpoint", dir: tempDir(), seq: 1, walFiles: [] });
const failingCheckpoint = (): Job => ({ type: "checkpoint", dir: tempDir(), seq: 1, walFiles: ["wal-404.log"] });

/** How a job ended. A job that never settles is the bug, so it must not hang the test instead. */
const outcome = (job: Promise<unknown>) => Promise.race([
  job.then(() => "resolved", (err) => `rejected: ${(err as Error).message}`),
  Bun.sleep(2000).then(() => "never settled"),
]);

test("a job whose thread is terminated midway is rejected, and the next job runs on a new thread", async () => {
  const { runJob, workers } = runnerWith();
  const job = runJob(emptyCheckpoint());
  workers[0]!.terminate();
  expect(await outcome(job)).toBe("rejected: worker exited before finishing its job");
  expect(await outcome(runJob(emptyCheckpoint()))).toBe("resolved");
  expect(workers).toHaveLength(2);
});

test("a job whose thread exits on its own is rejected, and the next job runs on a new thread", async () => {
  const { runJob, workers } = runnerWith(brokenWorker("self.onmessage = () => process.exit(0);"));
  expect(await outcome(runJob(emptyCheckpoint()))).toBe("rejected: worker exited before finishing its job");
  expect(await outcome(runJob(emptyCheckpoint()))).toBe("resolved");
  expect(workers).toHaveLength(2);
});

test("a thread that exits between jobs is replaced before the next job", async () => {
  const { runJob, workers } = runnerWith();
  expect(await outcome(runJob(emptyCheckpoint()))).toBe("resolved");
  const closed = new Promise((resolve) => workers[0]!.addEventListener("close", resolve));
  workers[0]!.terminate();
  await closed;
  expect(await outcome(runJob(emptyCheckpoint()))).toBe("resolved");
  expect(workers).toHaveLength(2);
});

test("a thread that fails is stopped, its job rejected, and the next job runs on a new thread", async () => {
  let stopped = 0;
  const { runJob, workers } = runnerWith(() => {
    const worker = brokenWorker("throw new Error('cannot start');")();
    const terminate = worker.terminate.bind(worker);
    worker.terminate = () => {
      stopped++;
      terminate();
    };
    return worker;
  });
  expect(await outcome(runJob(emptyCheckpoint()))).toContain("rejected: worker failed");
  expect(stopped).toBeGreaterThan(0);
  expect(await outcome(runJob(emptyCheckpoint()))).toBe("resolved");
  expect(workers).toHaveLength(2);
});

test("jobs sent while the thread is busy each get their own answer", async () => {
  const { runJob, workers } = runnerWith();
  const jobs = [runJob(failingCheckpoint()), runJob(emptyCheckpoint()), runJob(failingCheckpoint())];
  const outcomes = await Promise.all(jobs.map(outcome));
  expect(outcomes.map((o) => o.split(":")[0])).toEqual(["rejected", "resolved", "rejected"]);
  expect(outcomes[0]).toContain("wal-404.log");
  expect(workers).toHaveLength(1); // A job that fails is not a thread that fails.
});
