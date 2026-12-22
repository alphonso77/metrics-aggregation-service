import { rmSync } from "node:fs";
import { join } from "node:path";
import type { Row } from "./aggregate.ts";
import { HourTables } from "./memtable.ts";
import { mergeSorted, SegmentReader, SegmentWriter } from "./segment.ts";
import { replayWal } from "./wal.ts";
import type { Level } from "./window.ts";

export interface Segment {
  file: string;
  level: Level;
  start: number;
  rows: number;
  bytes: number;
  /** True once this data is also in a file of the next level up. */
  rolledUp: boolean;
}

/** Turns WAL files into one sorted segment per hour. */
export interface CheckpointJob {
  type: "checkpoint";
  dir: string;
  seq: number;
  walFiles: string[];
}

/** Merges segments into one: compaction at the same level, or a rollup to the next. */
export interface MergeJob {
  type: "merge";
  dir: string;
  seq: number;
  inputs: string[];
  level: Level;
  start: number;
}

export type Job = CheckpointJob | MergeJob;
export type JobRunner = (job: Job) => Promise<Segment[]>;

function writeSegment(dir: string, level: Level, start: number, seq: number, rows: Iterable<Row>): Segment {
  const file = `${level}-${start}-${seq}.seg`;
  const path = join(dir, file);
  const writer = new SegmentWriter(path);
  let finished = false;
  try {
    for (const row of rows) writer.add(row);
    writer.finish();
    finished = true;
  } finally {
    writer.close();
    if (!finished) rmSync(path, { force: true });
  }
  return { file, level, start, rows: writer.rows, bytes: writer.bytes, rolledUp: false };
}

/** Synchronous on purpose: it runs in a worker thread, away from ingest. */
export function runJob(job: Job): Segment[] {
  if (job.type === "checkpoint") {
    const tables = new HourTables();
    for (const file of job.walFiles) replayWal(join(job.dir, file), (batch) => tables.apply(batch));
    const segments: Segment[] = [];
    try {
      for (const [hour, table] of tables.byHour) {
        segments.push(writeSegment(job.dir, "hour", hour, job.seq, table.sortedRows()));
      }
    } catch (err) {
      // Retries write new files, so leaving these behind would fill the disk.
      for (const s of segments) rmSync(join(job.dir, s.file), { force: true });
      throw err;
    }
    return segments;
  }
  const readers: SegmentReader[] = [];
  try {
    for (const file of job.inputs) readers.push(new SegmentReader(join(job.dir, file)));
    return [writeSegment(job.dir, job.level, job.start, job.seq, mergeSorted(readers.map((r) => r.rows())))];
  } finally {
    for (const reader of readers) reader.release();
  }
}
