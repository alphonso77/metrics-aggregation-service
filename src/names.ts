/** Metric names are paths: one or more folders, then the metric. */
const MAX_NAME_LENGTH = 1024;
const MAX_ECHO_LENGTH = 64;
/** Folders plus the metric. Each level is a node per hour table and a row per file, so depth multiplies a batch's cost. */
export const MAX_NAME_DEPTH = 32;
const VALID_PATH = /^[^\/\x00-\x1f\x7f]+(?:\/[^\/\x00-\x1f\x7f]+)*$/;

/** Bad input from the caller. The server turns this into HTTP 400. */
export class InputError extends Error {}

export function validateMetricName(name: unknown): asserts name is string {
  if (typeof name !== "string") throw new InputError("metric name must be a string");
  checkLength(name); // First, so no message below can echo a name of any length.
  if (!name.includes("/")) {
    throw new InputError(`invalid metric name ${quote(name)}: must contain at least one slash (folder/metric-name)`);
  }
  validatePath(name);
}

/**
 * For new samples only. Queries and WAL replay skip the depth limit, so names stored before it
 * existed stay readable.
 */
export function validateIngestName(name: unknown): asserts name is string {
  validateMetricName(name);
  let depth = 1;
  for (let slash = name.indexOf("/"); slash >= 0; slash = name.indexOf("/", slash + 1)) depth++;
  if (depth > MAX_NAME_DEPTH) {
    throw new InputError(
      `invalid metric name ${quote(name)}: has ${depth} path segments (folders plus the metric), and the limit is ${MAX_NAME_DEPTH}`,
    );
  }
}

/** Folder paths follow the same rules, but don't need a slash. */
export function validatePath(path: string): void {
  checkLength(path);
  // Lone surrogates would change when encoded as UTF-8, so two names could collide on disk.
  if (!VALID_PATH.test(path) || !path.isWellFormed()) {
    throw new InputError(`invalid name ${quote(path)}: path segments must not be empty or contain control characters`);
  }
}

function checkLength(name: string): void {
  if (name.length > MAX_NAME_LENGTH) throw new InputError(`name is longer than ${MAX_NAME_LENGTH} characters`);
}

/** For error messages. Shortened, because escaping can make a name six times its length. */
function quote(name: string): string {
  return name.length <= MAX_ECHO_LENGTH ? JSON.stringify(name) : `${JSON.stringify(name.slice(0, MAX_ECHO_LENGTH))}...`;
}

/** "a/b/c" -> ["a/b", "c"]; "a" -> ["", "a"]. "" is the root of the namespace. */
export function splitPath(path: string): [parent: string, name: string] {
  const slash = path.lastIndexOf("/");
  return slash < 0 ? ["", path] : [path.slice(0, slash), path.slice(slash + 1)];
}
