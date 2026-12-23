import { Database } from "bun:sqlite";
import { mkdirSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";

const LOCK_NAME = "directory.lock";
/** Servers before this lock wrote their pid to a file of this name. */
const OLD_LOCK_NAME = "LOCK";

/** A handle that is garbage-collected is closed, which would drop its lock while the server runs. */
const held = new Set<Database>();

/**
 * Two servers writing one directory would corrupt it. Returns the function that unlocks it.
 *
 * The lock is a write transaction left open on an empty SQLite database, because that is a file
 * lock the kernel holds for this process: of several servers starting at once exactly one gets
 * it, and it ends when the process does, however it dies. The file stays empty and is never
 * deleted, so there is nothing stale to interpret. The server must never open that file itself:
 * on Linux, closing any other descriptor for it drops the lock.
 */
export function lockDirectory(dir: string): () => void {
  mkdirSync(dir, { recursive: true });
  const lock = acquire(dir);
  try {
    retireOldLock(dir);
  } catch (err) {
    lock.close();
    throw err;
  }
  held.add(lock);
  return () => {
    if (held.delete(lock)) lock.close();
  };
}

function acquire(dir: string): Database {
  const path = join(dir, LOCK_NAME);
  let db: Database | undefined;
  try {
    db = new Database(path);
    db.exec("PRAGMA journal_mode = MEMORY"); // No journal file appears beside the lock.
    // Not EXCLUSIVE: servers starting together would block each other, and all of them would fail.
    db.exec("BEGIN IMMEDIATE");
    return db;
  } catch (err) {
    db?.close();
    if ((err as { code?: string }).code === "SQLITE_BUSY") {
      throw new Error(`${dir} is in use by a running server, which holds the lock on ${path}`);
    }
    throw new Error(`${dir} could not be locked: ${(err as Error).message}`, { cause: err });
  }
}

/** An older server may still be running, so its claim stands for as long as its process does. */
function retireOldLock(dir: string): void {
  const path = join(dir, OLD_LOCK_NAME);
  let text: string;
  try {
    text = readFileSync(path, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return;
    throw err;
  }
  const pid = Number(text);
  if (pid !== process.pid && isRunning(pid)) {
    throw new Error(`${dir} is in use by process ${pid}, an older server (delete ${path} if that's wrong)`);
  }
  rmSync(path, { force: true });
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
