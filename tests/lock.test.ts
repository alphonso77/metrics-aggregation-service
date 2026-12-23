import { Database } from "bun:sqlite";
import { afterEach, expect, spyOn, test } from "bun:test";
import { existsSync, mkdirSync, readdirSync, realpathSync, symlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { lockDirectory, tryFromAnotherProcess } from "../src/lock.ts";
import { tempDir } from "./helpers.ts";

// These use the temporary directory's file system. To check another one, such as a folder shared
// into a container, run them with TMPDIR set to a directory on it.

interface Child {
  proc: Bun.Subprocess;
  /** "locked", or "refused: " and the reason. */
  outcome: Promise<string>;
}
const children: Child[] = [];

/** Another process that tries to lock `dir` at time `at` and then stays alive. */
function spawnLocker(dir: string, at = 0): Child {
  const script = join(import.meta.dir, "lock-child.ts");
  const proc = Bun.spawn(["bun", script, dir, String(at)], { stdout: "pipe", stderr: "inherit" });
  const outcome = proc.stdout.getReader().read().then(({ value }) => new TextDecoder().decode(value).trim());
  const child = { proc, outcome };
  children.push(child);
  return child;
}

async function kill(child: Child): Promise<void> {
  child.proc.kill("SIGKILL");
  await child.proc.exited;
}

afterEach(async () => {
  await Promise.all(children.splice(0).map(kill));
});

test("exactly one of several servers started at the same instant gets the directory", async () => {
  for (let round = 0; round < 5; round++) {
    const dir = tempDir();
    const at = Date.now() + 250;
    const outcomes = await Promise.all(Array.from({ length: 4 }, () => spawnLocker(dir, at).outcome));
    expect(outcomes.filter((o) => o === "locked")).toHaveLength(1);
    for (const o of outcomes) if (o !== "locked") expect(o).toContain(`refused: ${dir} is in use`);
    await Promise.all(children.splice(0).map(kill));
  }
}, 20_000); // About 25 processes are started; on a busy machine that has taken over 5 s.

test("a rival that is part-way through its own attempt does not make the winner fail", async () => {
  // Every server reads the lock file before it locks it. If locking needed the readers gone, two
  // servers starting together would each refuse because of the other, and neither would run.
  const dir = tempDir();
  const rival = new Database(join(dir, "directory.lock"));
  rival.exec("BEGIN");
  rival.query("SELECT * FROM sqlite_master").all();
  const unlock = lockDirectory(dir);
  rival.close();
  expect(await spawnLocker(dir).outcome).toContain("refused"); // The rival leaving took nothing with it.
  unlock();
});

test("the directory is free the moment its holder is killed with SIGKILL", async () => {
  const dir = tempDir();
  const holder = spawnLocker(dir);
  expect(await holder.outcome).toBe("locked");
  expect(() => lockDirectory(dir)).toThrow(`${dir} is in use`);
  await kill(holder);
  lockDirectory(dir)(); // No waiting, and nothing to clean up first.
});

test("a second lock on the same directory from the same process is refused", () => {
  const dir = tempDir();
  const unlock = lockDirectory(dir);
  expect(() => lockDirectory(dir)).toThrow(`${dir} is in use`);
  unlock();
  lockDirectory(dir)();
});

test("unlocking again does not release the next holder's lock", async () => {
  const dir = tempDir();
  const unlock = lockDirectory(dir);
  unlock();
  expect(await spawnLocker(dir).outcome).toBe("locked");
  unlock();
  expect(() => lockDirectory(dir)).toThrow(`${dir} is in use`);
});

test("the lock is kept when its caller drops the unlock function and memory is collected", async () => {
  const dir = tempDir();
  lockDirectory(dir);
  for (let i = 0; i < 3; i++) {
    Bun.gc(true);
    await Bun.sleep(10);
  }
  expect(await spawnLocker(dir).outcome).toContain("refused");
});

test("only the lock file is added to the directory", () => {
  const dir = tempDir();
  const unlock = lockDirectory(dir);
  expect(readdirSync(dir)).toEqual(["directory.lock"]);
  unlock();
});

test("an old pid file whose process is gone is removed and the directory locked", async () => {
  const gone = Bun.spawn(["bun", "-e", ""]);
  await gone.exited;
  for (const content of [String(gone.pid), String(process.pid), "", "garbage"]) {
    const dir = tempDir();
    writeFileSync(join(dir, "LOCK"), content);
    const unlock = lockDirectory(dir);
    expect(existsSync(join(dir, "LOCK"))).toBe(false);
    expect(() => lockDirectory(dir)).toThrow("is in use");
    unlock();
  }
});

test("an old pid file whose process is still running refuses, and holds nothing once it is gone", async () => {
  const dir = tempDir();
  const older = spawnLocker(tempDir()); // Any live process that isn't this one.
  await older.outcome;
  writeFileSync(join(dir, "LOCK"), String(older.proc.pid));
  expect(() => lockDirectory(dir)).toThrow(`${dir} is in use by process ${older.proc.pid}`);
  expect(existsSync(join(dir, "LOCK"))).toBe(true);
  await kill(older);
  lockDirectory(dir)();
});

test("a try from another process is refused while the lock is held, and gets it otherwise", () => {
  const dir = tempDir();
  const path = join(dir, "directory.lock");
  const unlock = lockDirectory(dir);
  expect(tryFromAnotherProcess(path)).toBe("refused");
  unlock();
  // To the other process, this is also what a file system that doesn't enforce the lock looks like.
  expect(tryFromAnotherProcess(path)).toBe("locked");
  lockDirectory(dir)(); // And it left nothing held.
});

test("a refused second attempt from the same process leaves the first lock held against other processes", () => {
  const dir = tempDir();
  const unlock = lockDirectory(dir);
  expect(() => lockDirectory(dir)).toThrow(`${dir} is in use`);
  // Had the attempt opened and closed the lock file itself, the kernel would have dropped the lock.
  expect(tryFromAnotherProcess(join(dir, "directory.lock"))).toBe("refused");
  unlock();
});

test("a file system that grants the lock twice gets a warning at startup, and the server still starts", () => {
  const warn = spyOn(console, "warn").mockImplementation(() => {});
  try {
    const dir = tempDir();
    const asked: string[] = [];
    lockDirectory(dir, (path) => (asked.push(path), "locked"))();
    expect(asked).toEqual([join(dir, "directory.lock")]);
    expect(warn.mock.calls.map(([message]) => message)).toEqual([expect.stringContaining(
      `Nothing stops a second server from using ${dir}`,
    )]);
    warn.mockClear();
    lockDirectory(dir)(); // The real file system here does enforce it.
    lockDirectory(dir, () => "unknown")(); // No answer isn't evidence.
    expect(warn).not.toHaveBeenCalled();
  } finally {
    warn.mockRestore();
  }
});

test("the try from another process ignores a bunfig.toml and its preload beside the server", () => {
  const home = tempDir();
  writeFileSync(join(home, "bunfig.toml"), 'preload = ["./pre.ts"]\n');
  // Prints, and would keep the process alive, as a metrics flusher does.
  writeFileSync(join(home, "pre.ts"), 'console.log("preloaded"); setInterval(() => {}, 1000);\n');
  const from = process.cwd();
  process.chdir(home);
  try {
    let said = "";
    const started = performance.now();
    lockDirectory("data", (path) => (said = tryFromAnotherProcess(path)))(); // A relative path, as the default is.
    expect(said).toBe("refused");
    expect(performance.now() - started).toBeLessThan(5000); // Not the 10 s timeout.
  } finally {
    process.chdir(from);
  }
});

test("the try from another process leaves out a preload named in BUN_OPTIONS", () => {
  const home = tempDir();
  // Keeps printing, and would keep the process alive.
  writeFileSync(join(home, "pre.ts"), 'setInterval(() => console.log("tick"), 50);\n');
  const dir = tempDir();
  const unlock = lockDirectory(dir);
  const before = process.env.BUN_OPTIONS;
  try {
    // A relative one can't even be found from where the other process starts.
    for (const preload of [join(home, "pre.ts"), "./no-such-preload.ts"]) {
      process.env.BUN_OPTIONS = `--preload ${preload}`;
      const started = performance.now();
      expect([preload, tryFromAnotherProcess(join(dir, "directory.lock"))]).toEqual([preload, "refused"]);
      expect(performance.now() - started).toBeLessThan(5000); // Not the 10 s timeout.
    }
  } finally {
    if (before === undefined) delete process.env.BUN_OPTIONS;
    else process.env.BUN_OPTIONS = before;
    unlock();
  }
});

/** A directory whose path is exactly `bytes` long, with no symbolic link in it. */
function dirWithPathOf(bytes: number): string {
  let dir = realpathSync(tempDir());
  while (dir.length < bytes) {
    const left = bytes - dir.length - 1;
    dir += "/" + "x".repeat(left <= 200 ? left : left === 201 ? 199 : 200); // Never leaves a bare "/" for last.
  }
  if (dir.length !== bytes || dir.endsWith("/")) throw new Error(`can't make a path of ${bytes} bytes from here`);
  mkdirSync(dir, { recursive: true });
  return dir;
}

// SQLite's own path limit is below the file system's only on Linux (macOS took 990 bytes).
test.skipIf(process.platform !== "linux")("on Linux, a data directory path too long for the lock is named as the reason", () => {
  lockDirectory(dirWithPathOf(489))();
  const dir = dirWithPathOf(490);
  const explained = (target: string) =>
    `The data directory's resolved path is 490 bytes long (${target}), and the lock on it works up to 489 bytes: use a shorter path`;
  expect(() => lockDirectory(dir)).toThrow(explained(dir));

  // The limit applies to the path with its symbolic links followed, in both directions.
  const links = tempDir();
  symlinkSync(dir, join(links, "short-name"));
  expect(() => lockDirectory(join(links, "short-name"))).toThrow(explained(dir));
  const long = dirWithPathOf(480);
  symlinkSync(tempDir(), join(long, "to-short"));
  lockDirectory(join(long, "to-short", "x".repeat(40)))(); // 529 bytes as written.

  // But a link that itself lies past the limit can't be followed, however short the path it leads to.
  const deep = dirWithPathOf(510);
  symlinkSync(tempDir(), join(deep, "l"));
  expect(() => lockDirectory(join(deep, "l", "data"))).toThrow(
    `The data directory's path as written is 517 bytes long (${join(deep, "l", "data")}), too long for the lock to `
      + "follow its symbolic links, and the lock on it works up to 489 bytes: use a shorter path",
  );
});
