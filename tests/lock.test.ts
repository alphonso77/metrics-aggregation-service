import { Database } from "bun:sqlite";
import { afterEach, expect, test } from "bun:test";
import { existsSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { lockDirectory } from "../src/lock.ts";
import { tempDir } from "./helpers.ts";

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
});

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
