/** The only thing we store. Merging is order-independent; average is derived on read. */
export interface Aggregate {
  min: number;
  max: number;
  sum: number;
  count: number;
}

export const emptyAggregate = (): Aggregate => ({ min: Infinity, max: -Infinity, sum: 0, count: 0 });

export function mergeInto(target: Aggregate, other: Aggregate): void {
  if (other.min < target.min) target.min = other.min;
  if (other.max > target.max) target.max = other.max;
  target.sum += other.sum;
  target.count += other.count;
}

export type Kind = 0 | 1;
export const METRIC: Kind = 0;
export const FOLDER: Kind = 1;

/** One aggregate for one child of one folder. `kind` separates metric a/b from folder a/b. */
export interface Row extends Aggregate {
  parent: string;
  name: string;
  kind: Kind;
}

/** Sort order used by every file: all children of a folder are contiguous. */
export function compareKeys(
  aParent: string, aName: string, aKind: number,
  bParent: string, bName: string, bKind: number,
): number {
  if (aParent !== bParent) return aParent < bParent ? -1 : 1;
  if (aName !== bName) return aName < bName ? -1 : 1;
  return aKind - bKind;
}
