import { FOLDER, type Kind } from "./aggregate.ts";

export interface TopEntry {
  name: string;
  path: string;
  type: "metric" | "folder";
  sum: number;
}

/** Adds up each child of one folder across sources. Rank only after every source has been added. */
export class ChildSums {
  private readonly sums = new Map<string, number>(); // Key: kind digit + name.

  constructor(private readonly folder: string) {}

  add(name: string, kind: Kind, sum: number): void {
    const key = kind + name;
    this.sums.set(key, (this.sums.get(key) ?? 0) + sum);
  }

  top(n: number): TopEntry[] {
    return selectTop(this.sums, n).map(([key, sum]) => {
      const name = key.slice(1);
      const type = Number(key[0]) === FOLDER ? "folder" : "metric";
      return { name, path: this.folder === "" ? name : `${this.folder}/${name}`, type, sum };
    });
  }
}

type Entry = [key: string, sum: number];

/** Highest sum first, then by name so results are stable, then metrics before folders. */
function ranksBefore(a: Entry, b: Entry): boolean {
  if (a[1] !== b[1]) return a[1] > b[1];
  const aName = a[0].slice(1);
  const bName = b[0].slice(1);
  return aName !== bName ? aName < bName : a[0] < b[0];
}

/** Keeps a sorted list of the best n, so most entries cost one comparison. */
function selectTop(sums: Map<string, number>, n: number): Entry[] {
  const top: Entry[] = [];
  for (const entry of sums) {
    if (top.length === n && !ranksBefore(entry, top[n - 1])) continue;
    let low = 0;
    let high = top.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (ranksBefore(entry, top[mid])) high = mid;
      else low = mid + 1;
    }
    top.splice(low, 0, entry);
    if (top.length > n) top.pop();
  }
  return top;
}
