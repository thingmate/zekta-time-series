import type { TimeSeriesEntry } from '@thingmate/time-series';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { ZektaTimeSeries } from './zekta-time-series.ts';

describe('ZektaTimeSeries', () => {
  it('should push and select entries in buckets addressed by time', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
        create: true,
      });

      await series.push(600, new Uint8Array([6, 0, 0, 0]));

      await expect(series.select({ from: 0, to: 1000 })).resolves.toEqual([
        { time: 600, value: new Uint8Array([6, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should reject non-finite times without corrupting bucket resolution', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
        create: true,
      });

      await series.push(10, new Uint8Array([1, 0, 0, 0]));

      await expect(series.push(Number.NaN, new Uint8Array([2, 0, 0, 0]))).rejects.toThrow(
        RangeError,
      );
      await expect(
        series.push(Number.POSITIVE_INFINITY, new Uint8Array([2, 0, 0, 0])),
      ).rejects.toThrow(RangeError);

      await series.push(600, new Uint8Array([3, 0, 0, 0]));

      /* both valid entries must remain reachable: a rejected push must not
      leave a "NaN bucket" in the sorted bucket list */
      await expect(series.select({ from: 0, to: 1000 })).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 600, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should not mutate the entries array passed by the caller', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
        create: true,
      });

      const entries: TimeSeriesEntry<Uint8Array>[] = [
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
      ];
      const snapshot: readonly unknown[] = [...entries];

      await series.insert(entries);

      expect(entries).toEqual(snapshot);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should not partially apply an insert batch when one entry is invalid', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
        create: true,
      });

      const entries: TimeSeriesEntry<Uint8Array>[] = [
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) } /* valid, bucket [0, 512[ */,
        { time: 600, value: new Uint8Array([2, 0, 0]) } /* invalid value length */,
      ];

      await expect(series.insert(entries)).rejects.toThrow();

      /* the failed insert must be a no-op: nothing applied, anywhere */
      await expect(series.select({ from: 0, to: 1000 })).resolves.toEqual([]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should reject invalid open-time configuration values instead of persisting them', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      await expect(
        ZektaTimeSeries.open({ dirPath: directory, valueByteLength: -1 }),
      ).rejects.toThrow();

      /* the invalid configuration must not have been persisted: the directory
      stays openable with a valid configuration */
      await expect(
        ZektaTimeSeries.open({ dirPath: directory, valueByteLength: 4 }),
      ).resolves.toBeTruthy();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should ignore stray files and reject misaligned bucket files when opening', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
        create: true,
      });
      await series.push(600, new Uint8Array([6, 0, 0, 0]));
      await series.flush();

      await writeFile(join(directory, 'buckets', 'notes.txt'), 'stray');

      /* a stray file must not prevent the series from opening */
      const reopened: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
      });
      await expect(reopened.select({ from: 0, to: 1000 })).resolves.toEqual([
        { time: 600, value: new Uint8Array([6, 0, 0, 0]) },
      ]);

      /* a bucket-looking file which is not aligned on the bucket time range
      indicates a corruption or a configuration change: opening must fail */
      await writeFile(join(directory, 'buckets', '700.bucket'), '');
      await expect(
        ZektaTimeSeries.open({ dirPath: directory, valueByteLength: 4, bucketTimeRange: 512 }),
      ).rejects.toThrow(/isaligned|multiple/i);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should reject non-canonical bucket file names when opening', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
        create: true,
      });
      await mkdir(join(directory, 'buckets'), { recursive: true });

      await writeFile(join(directory, 'buckets', '512.bucket'), '');
      await writeFile(join(directory, 'buckets', '0512.bucket'), '');

      /* non-canonical names would allow several files to resolve to the same
      bucket start time: they indicate a corruption, opening must fail */
      await expect(
        ZektaTimeSeries.open({ dirPath: directory, valueByteLength: 4, bucketTimeRange: 512 }),
      ).rejects.toThrow(/Invalid bucket file name/);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should clean up leftover bucket temp files when opening', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
        create: true,
      });
      await series.push(600, new Uint8Array([6, 0, 0, 0]));
      await series.flush();

      /* leftovers from a process which died in the middle of a flush */
      await writeFile(join(directory, '.zekta-bucket-123e4567-e89b.tmp'), 'leftover');
      await writeFile(join(directory, 'keep-me.txt'), 'keep');

      await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
      });

      /* the leftover temp file must be gone... */
      await expect(readFile(join(directory, '.zekta-bucket-123e4567-e89b.tmp'))).rejects.toThrow();

      /* ...and unrelated files must be untouched */
      await expect(readFile(join(directory, 'keep-me.txt'), { encoding: 'utf8' })).resolves.toBe(
        'keep',
      );
      await expect(
        readFile(join(directory, 'zekta.config.json'), { encoding: 'utf8' }),
      ).resolves.toBeTruthy();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should delete entries across buckets and keep the delete after a reload', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 100,
        create: true,
      });

      await series.push(10, new Uint8Array([1, 0, 0, 0]));
      await series.push(110, new Uint8Array([2, 0, 0, 0]));
      await series.push(210, new Uint8Array([3, 0, 0, 0]));

      /* the range [100, 220] spans the empty bucket [100, 200[ and part of
      [200, 300[: the empty bucket must be skipped without any error */
      await series.delete({ from: 100, to: 220 });

      await expect(series.select({ from: 0, to: 300 })).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
      ]);

      await series.flush({ unload: true });

      const reloaded: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 100,
      });
      await expect(reloaded.select({ from: 0, to: 300 })).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should select entries in descending order across buckets', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 100,
        create: true,
      });

      await series.push(10, new Uint8Array([1, 0, 0, 0]));
      await series.push(110, new Uint8Array([2, 0, 0, 0]));
      await series.push(210, new Uint8Array([3, 0, 0, 0]));

      await expect(series.select({ asc: false })).resolves.toEqual([
        { time: 210, value: new Uint8Array([3, 0, 0, 0]) },
        { time: 110, value: new Uint8Array([2, 0, 0, 0]) },
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should keep dropping as a no-op when the series is already empty', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-series-'));
    try {
      const series: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
        create: true,
      });

      await series.push(10, new Uint8Array([1, 0, 0, 0]));

      await series.drop();
      await series.drop(); /* already empty: must not throw */

      await expect(series.select()).resolves.toEqual([]);

      await series.flush({ unload: true });

      const reloaded: ZektaTimeSeries = await ZektaTimeSeries.open({
        dirPath: directory,
        valueByteLength: 4,
        bucketTimeRange: 512,
      });
      await expect(reloaded.select()).resolves.toEqual([]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
});
