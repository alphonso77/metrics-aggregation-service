import { Database } from "bun:sqlite";
import { closeSync, mkdirSync, openSync, readFileSync, realpathSync, rmSync } from "node:fs";
import { dirname, join, resolve } from "node:path";

const LOCK_NAME = "directory.lock";
/** Servers before this lock wrote their pid to a file of this name. */
const OLD_LOCK_NAME = "LOCK";

/** The longest lock-file path that Bun's SQLite opens on Linux, measured on Bun 1.5 (see pathTooLong). */
const LINUX_LOCK_PATH_BYTES = 504;

/** A handle that is garbage-collected is closed, which would drop its lock while the server runs. */
const held = new Set<Database>();

/** What a second process was told when it tried to take a lock that this process holds. */
export type Rival = "refused" | "locked" | "unknown";

/** Takes the lock as a second server would. Runs in a process of its own: see tryFromAnotherProcess. */
const RIVAL = `
  const { Database } = require("bun:sqlite");
  try {
    new Database(process.env.LOCK_PATH).exec("BEGIN IMMEDIATE");
    console.log("locked");
  } catch (err) {
    console.log(err.code === "SQLITE_BUSY" ? "refused" : "unknown");
  }
  process.exit(0); // Whatever else was loaded into this process must not keep it open.`;

/**
 * Asks the kernel the only way that counts. A file lock never refuses the process that holds it,
 * so the attempt has to come from another process. It takes about as long as starting Bun does.
 *
 * It must not run what the server was started with a second time. So it starts in the root
 * directory, away from a bunfig.toml beside the server and any preload it names, and without
 * BUN_OPTIONS, which can name a preload too. Only its last line counts, whatever else prints.
 */
export function tryFromAnotherProcess(path: string): Rival {
  try {
    const { BUN_OPTIONS: _, ...env } = process.env;
    const { stdout } = Bun.spawnSync([process.execPath, "-e", RIVAL], {
      env: { ...env, BUN_BE_BUN: "1", LOCK_PATH: resolve(path) }, // BUN_BE_BUN: for a compiled server.
      cwd: "/", stdout: "pipe", stderr: "ignore", timeout: 10_000,
    });
    const said = stdout.toString().trim().split("\n").at(-1);
    return said === "refused" || said === "locked" ? said : "unknown";
  } catch {
    return "unknown";
  }
}

/**
 * Two servers writing one directory would corrupt it. Returns the function that unlocks it.
 *
 * The lock is a write transaction left open on an empty SQLite database, because that is a file
 * lock the kernel holds for this process: of several servers starting at once exactly one gets
 * it, and it ends when the process does, however it dies. The file stays empty and is never
 * deleted, so there is nothing stale to interpret. The server must never open that file itself:
 * on Linux, closing any other descriptor for it drops the lock.
 *
 * Some file systems grant such a lock to everyone who asks (Docker Desktop's shared folders do),
 * and nothing in this process can tell. So `rival` tries from outside, and if it gets the lock too
 * the server says so and starts anyway: one server on such a directory is still safe.
 */
export function lockDirectory(dir: string, rival: (path: string) => Rival = tryFromAnotherProcess): () => void {
  mkdirSync(dir, { recursive: true });
  const lock = acquire(dir);
  try {
    retireOldLock(dir);
    if (rival(join(dir, LOCK_NAME)) === "locked") {
      console.warn(`Nothing stops a second server from using ${dir}: its file system grants the lock on `
        + `${LOCK_NAME} to more than one process at a time (Docker Desktop's shared folders do this). `
        + "Make sure only one server runs on it");
    }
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
    createLockFile(path);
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
    throw new Error(`${dir} could not be locked: ${(err as Error).message}${pathTooLong(path, err)}`, { cause: err });
  }
}

/**
 * The lock file must exist before the lock is taken on it. Docker Desktop's shared folders enforce
 * a lock only then: one taken through the descriptor that created the file is granted to every
 * other process as well (measured on Docker Desktop 29.8, where creating it first is enough).
 *
 * An existing file is not opened at all, because closing a descriptor for it would drop a lock
 * that this process already holds on it.
 */
function createLockFile(path: string): void {
  try {
    closeSync(openSync(path, "wx"));
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== "EEXIST") throw err;
  }
}

/**
 * SQLite, which holds the lock, takes a shorter path than the file system does on Linux, and past
 * it only says that it can't open the file. So say why. SQLite follows symbolic links itself, one
 * at a time in the same small buffer, so both the path as written and the path they lead to count.
 */
function pathTooLong(path: string, err: unknown): string {
  if (process.platform !== "linux" || (err as { code?: string }).code !== "SQLITE_CANTOPEN") return "";
  let real: string;
  try {
    real = realpathSync(path); // createLockFile made the file, so a failure here is the real reason.
  } catch {
    return "";
  }
  const extra = Buffer.byteLength(LOCK_NAME) + 1;
  const limit = `the lock on it works up to ${LINUX_LOCK_PATH_BYTES - extra} bytes: use a shorter path`;
  const resolved = Buffer.byteLength(real);
  if (resolved > LINUX_LOCK_PATH_BYTES) {
    return `. The data directory's resolved path is ${resolved - extra} bytes long (${dirname(real)}), and ${limit}`;
  }
  const written = Buffer.byteLength(resolve(path));
  if (written > LINUX_LOCK_PATH_BYTES) {
    return `. The data directory's path as written is ${written - extra} bytes long (${dirname(resolve(path))}), `
      + `too long for the lock to follow its symbolic links, and ${limit}`;
  }
  return "";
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
