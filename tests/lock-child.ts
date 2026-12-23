/** Stands in for a server: locks the directory at the given moment, says how it went, then holds on. */
import { lockDirectory } from "../src/lock.ts";

const [dir, at] = process.argv.slice(2);
while (Date.now() < Number(at)) { /* Spin, so every child tries at the same instant. */ }
try {
  lockDirectory(dir!);
  console.log("locked");
} catch (err) {
  console.log(`refused: ${(err as Error).message}`);
}
await Bun.sleep(60_000); // The test kills it long before this.
