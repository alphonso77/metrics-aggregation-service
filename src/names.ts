/** Metric names are paths: one or more folders, then the metric. */
const MAX_NAME_LENGTH = 1024;
const VALID_PATH = /^[^\/\x00-\x1f\x7f]+(?:\/[^\/\x00-\x1f\x7f]+)*$/;

/** Bad input from the caller. The server turns this into HTTP 400. */
export class InputError extends Error {}

export function validateMetricName(name: unknown): asserts name is string {
  if (typeof name !== "string") throw new InputError("metric name must be a string");
  if (!name.includes("/")) {
    throw new InputError(`invalid metric name ${JSON.stringify(name)}: must contain at least one slash (folder/metric-name)`);
  }
  validatePath(name);
}

/** Folder paths follow the same rules, but don't need a slash. */
export function validatePath(path: string): void {
  if (path.length > MAX_NAME_LENGTH) throw new InputError(`name is longer than ${MAX_NAME_LENGTH} characters`);
  // Lone surrogates would change when encoded as UTF-8, so two names could collide on disk.
  if (!VALID_PATH.test(path) || !path.isWellFormed()) {
    throw new InputError(
      `invalid name ${JSON.stringify(path)}: path segments must not be empty or contain control characters`,
    );
  }
}

/** "a/b/c" -> ["a/b", "c"]; "a" -> ["", "a"]. "" is the root of the namespace. */
export function splitPath(path: string): [parent: string, name: string] {
  const slash = path.lastIndexOf("/");
  return slash < 0 ? ["", path] : [path.slice(0, slash), path.slice(slash + 1)];
}
