import { existsSync, mkdirSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";

/** Two servers writing one directory would corrupt it. Returns the function that unlocks it. */
export function lockDirectory(dir: string): () => void {
  mkdirSync(dir, { recursive: true });
  const path = join(dir, "LOCK");
  if (existsSync(path)) {
    const pid = Number(readFileSync(path, "utf8"));
    if (pid !== process.pid && isRunning(pid)) {
      throw new Error(`${dir} is in use by process ${pid} (delete ${path} if that's wrong)`);
    }
  }
  writeFileSync(path, String(process.pid));
  return () => unlinkSync(path);
}

function isRunning(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false; // An empty or garbled file is a crash leftover.
  try {
    process.kill(pid, 0); // Signal 0 only checks that the process exists.
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException).code !== "ESRCH"; // EPERM means it's someone else's.
  }
}
