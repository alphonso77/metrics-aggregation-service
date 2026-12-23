/** The settings, read from environment variables. No side effects, so tests can call it without a server. */
export interface Settings {
  port: number;
  host: string;
  dataDir: string;
  walSyncMs: number;
  /** The store has the defaults for the limits, so an unset one stays undefined. */
  maxWalBytes?: number;
  maxNodes?: number;
  maxDedupeHashes?: number;
  hotFiles?: number;
  hotQueries?: number;
  wal: boolean;
}

export type Env = Record<string, string | undefined>;

const MAX_PORT = 65_535;
/** Timer delays are 32-bit: a longer one overflows and the timer fires every millisecond. */
const MAX_TIMER_MS = 2 ** 31 - 1;

/** Empty counts as unset: that is what a compose file passes for a variable it has no value for. */
function text(env: Env, name: string): string | undefined {
  const value = env[name];
  return value === undefined || value.trim() === "" ? undefined : value;
}

function integer(env: Env, name: string, min: number, max = Number.MAX_SAFE_INTEGER): number | undefined {
  const value = text(env, name);
  if (value === undefined) return undefined;
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < min || number > max) {
    throw new Error(`${name} must be a whole number from ${min} to ${max}, not "${value}"`);
  }
  return number;
}

/** Throws, naming the variable and its range, rather than start a server on a setting it had to guess. */
export function readSettings(env: Env): Settings {
  return {
    port: integer(env, "PORT", 0, MAX_PORT) ?? 3000,
    host: text(env, "HOST") ?? "127.0.0.1",
    dataDir: text(env, "DATA_DIR") ?? "data",
    walSyncMs: integer(env, "WAL_SYNC_MS", 1, MAX_TIMER_MS) ?? 1000,
    // Zero would mean a checkpoint every second and a 503 for any write that arrives during one.
    maxWalBytes: integer(env, "MAX_WAL_BYTES", 1),
    maxNodes: integer(env, "MAX_NODES", 1),
    maxDedupeHashes: integer(env, "MAX_DEDUPE_HASHES", 1),
    hotFiles: integer(env, "HOT_FILES", 1),
    hotQueries: integer(env, "HOT_QUERIES", 1),
    wal: text(env, "WAL") !== "off",
  };
}
