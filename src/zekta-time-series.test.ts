import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import type { TimeSeriesEntry } from '@thingmate/time-series';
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

      await expect(series.push(Number.NaN, new Uint8Array([2, 0, 0, 0]))).rejects.toThrow(RangeError);
      await expect(series.push(Number.POSITIVE_INFINITY, new Uint8Array([2, 0, 0, 0]))).rejects.toThrow(
        RangeError,
      );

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
});
