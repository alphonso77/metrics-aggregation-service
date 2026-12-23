import { rmSync } from "node:fs";
import { join } from "node:path";
import type { Row } from "./aggregate.ts";
import { segmentName } from "./layout.ts";
import type { Segment } from "./manifest.ts";
import { HourTables } from "./memtable.ts";
import { mergeSorted, SegmentReader, SegmentWriter } from "./segment.ts";
import { replayWal } from "./wal.ts";
import type { Level } from "./window.ts";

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

export interface JobResult {
  /** The files written: one per hour for a checkpoint, one for a merge. */
  segments: Segment[];
  /** For a checkpoint, the bytes of intact records replayed from each of `walFiles`, in order. */
  replayedBytes: number[];
}

export type JobRunner = (job: Job) => Promise<JobResult>;

function writeSegment(dir: string, level: Level, start: number, seq: number, rows: Iterable<Row>): Segment {
  const file = segmentName(level, start, seq);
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

/** One sorted segment per hour. */
export function writeHourSegments(dir: string, seq: number, tables: HourTables): Segment[] {
  const segments: Segment[] = [];
  try {
    for (const [hour, table] of tables.byHour) {
      segments.push(writeSegment(dir, "hour", hour, seq, table.sortedRows()));
    }
  } catch (err) {
    // Retries write new files, so leaving these behind would fill the disk.
    for (const s of segments) rmSync(join(dir, s.file), { force: true });
    throw err;
  }
  return segments;
}

/** Synchronous on purpose: it runs in a worker thread, away from ingest. */
export function runJob(job: Job): JobResult {
  if (job.type === "checkpoint") {
    const tables = new HourTables();
    const replayedBytes = job.walFiles.map(
      (file) => replayWal(join(job.dir, file), (batch) => tables.apply(batch)).replayed,
    );
    return { segments: writeHourSegments(job.dir, job.seq, tables), replayedBytes };
  }
  const readers: SegmentReader[] = [];
  try {
    for (const file of job.inputs) readers.push(new SegmentReader(join(job.dir, file)));
    const rows = mergeSorted(readers.map((r) => r.rows()));
    return { segments: [writeSegment(job.dir, job.level, job.start, job.seq, rows)], replayedBytes: [] };
  } finally {
    for (const reader of readers) reader.release();
  }
}
