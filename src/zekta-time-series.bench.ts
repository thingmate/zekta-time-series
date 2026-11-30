import type { TimeSeriesEntry } from '@thingmate/time-series';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { test } from 'vitest';
import { ZektaTimeSeries } from './zekta-time-series.ts';

/*
Benchmark of "ZektaTimeSeries" against "node:sqlite" on the three typical
time-series workloads: sequential ingestion by increasing time, backfill in
one batch, and range reads.

Comparison setup, kept symmetric:
- both sides persist to a real file (no in-memory database);
- "node:sqlite" runs with the standard fast-durable configuration:
  "journal_mode = WAL" and "synchronous = NORMAL", prepared statements, and
  all inserts grouped in a single transaction (its best realistic
  configuration for bulk writes);
- both sides pay their own storage creation inside the measured section
  (temporary directory, configuration file / database file), and the write
  durability point is measured on both sides ("flush()" vs "COMMIT");
- 1000 entries of 16 bytes each, sequential integer times.

Each "test" runs its two benches through "bench.compare()", which interleaves
their iterations to reduce environmental bias, and prints a ranked table.
*/

const ENTRY_COUNT: number = 1000;
const VALUE_BYTE_LENGTH: number = 16;
const BUCKET_TIME_RANGE: number = 10000;

function createValue(time: number): Uint8Array {
  const value: Uint8Array = new Uint8Array(VALUE_BYTE_LENGTH);
  for (let i: number = 0; i < VALUE_BYTE_LENGTH; i += 1) {
    value[i] = (time + i) & 255;
  }
  return value;
}

function createEntries(): TimeSeriesEntry<Uint8Array>[] {
  return Array.from({ length: ENTRY_COUNT }, (_, time: number): TimeSeriesEntry<Uint8Array> => {
    return { time, value: createValue(time) };
  });
}

async function createSeries(directory: string): Promise<ZektaTimeSeries> {
  return ZektaTimeSeries.open({
    dirPath: directory,
    bucketTimeRange: BUCKET_TIME_RANGE,
    valueByteLength: VALUE_BYTE_LENGTH,
    create: true,
  });
}

function createSqliteDatabase(databaseFilePath: string): DatabaseSync {
  const database: DatabaseSync = new DatabaseSync(databaseFilePath);
  database.exec('PRAGMA journal_mode = WAL');
  database.exec('PRAGMA synchronous = NORMAL');
  database.exec('CREATE TABLE entries (time INTEGER PRIMARY KEY, value BLOB NOT NULL)');
  return database;
}

function createSqliteInsertStatement(database: DatabaseSync): StatementSync {
  return database.prepare('INSERT INTO entries (time, value) VALUES (?, ?)');
}

async function removeDirectories(directories: readonly string[]): Promise<void> {
  await Promise.all(
    directories.map((directory: string): Promise<void> => {
      return rm(directory, { recursive: true, force: true });
    }),
  );
}

test('ingestion: 1000 sequential pushes vs 1000 INSERTs (single transaction)', async ({
  bench,
}): Promise<void> => {
  const directories: string[] = [];

  await bench.compare(
    bench('zekta: push ×1000 + flush', async (): Promise<void> => {
      const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bench-push-'));
      directories.push(directory);
      const series: ZektaTimeSeries = await createSeries(directory);
      for (let time: number = 0; time < ENTRY_COUNT; time += 1) {
        await series.push(time, createValue(time));
      }
      await series.flush({ unload: true });
    }),
    bench('sqlite: INSERT ×1000 in one transaction', async (): Promise<void> => {
      const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bench-sqlite-push-'));
      directories.push(directory);
      const database: DatabaseSync = createSqliteDatabase(join(directory, 'database.sqlite'));
      const insert: StatementSync = createSqliteInsertStatement(database);
      database.exec('BEGIN');
      for (let time: number = 0; time < ENTRY_COUNT; time += 1) {
        insert.run(time, createValue(time));
      }
      database.exec('COMMIT');
      database.close();
    }),
    { time: 1000 },
  );

  await removeDirectories(directories);
});

test('backfill: one 1000-entry batch vs 1000 INSERTs (single transaction)', async ({
  bench,
}): Promise<void> => {
  const directories: string[] = [];

  await bench.compare(
    bench('zekta: insert ×1000 (one batch) + flush', async (): Promise<void> => {
      const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bench-insert-'));
      directories.push(directory);
      const series: ZektaTimeSeries = await createSeries(directory);
      await series.insert(createEntries());
      await series.flush({ unload: true });
    }),
    bench('sqlite: INSERT ×1000 in one transaction', async (): Promise<void> => {
      const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bench-sqlite-insert-'));
      directories.push(directory);
      const database: DatabaseSync = createSqliteDatabase(join(directory, 'database.sqlite'));
      const insert: StatementSync = createSqliteInsertStatement(database);
      database.exec('BEGIN');
      for (let time: number = 0; time < ENTRY_COUNT; time += 1) {
        insert.run(time, createValue(time));
      }
      database.exec('COMMIT');
      database.close();
    }),
    { time: 1000 },
  );

  await removeDirectories(directories);
});

test('read: range select of 1000 entries vs SELECT', async ({ bench }): Promise<void> => {
  const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bench-read-'));

  const series: ZektaTimeSeries = await createSeries(join(directory, 'series'));
  await series.insert(createEntries());
  await series.flush();

  const database: DatabaseSync = createSqliteDatabase(join(directory, 'database.sqlite'));
  const insert: StatementSync = createSqliteInsertStatement(database);
  database.exec('BEGIN');
  for (let time: number = 0; time < ENTRY_COUNT; time += 1) {
    insert.run(time, createValue(time));
  }
  database.exec('COMMIT');
  const select: StatementSync = database.prepare(
    'SELECT time, value FROM entries WHERE time BETWEEN 0 AND ? ORDER BY time',
  );

  await bench.compare(
    bench('zekta: select ×1000 by range', async (): Promise<void> => {
      const entries: readonly TimeSeriesEntry<Uint8Array>[] = await series.select({
        from: 0,
        to: ENTRY_COUNT - 1,
      });
      if (entries.length !== ENTRY_COUNT) {
        throw new Error(`unexpected entry count: ${entries.length}`);
      }
    }),
    bench('sqlite: SELECT ×1000 rows', async (): Promise<void> => {
      const rows: unknown[] = select.all(ENTRY_COUNT - 1);
      if (rows.length !== ENTRY_COUNT) {
        throw new Error(`unexpected row count: ${rows.length}`);
      }
    }),
    { time: 1000 },
  );

  await series.flush({ unload: true });
  database.close();
  await rm(directory, { recursive: true, force: true });
});
