import type { TimeSeriesEntry } from '@thingmate/time-series';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { ZektaNumberTimeSeries } from './zekta-number-time-series.ts';

describe('ZektaNumberTimeSeries', () => {
  it('should preserve distinct values for pushes issued back-to-back', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-number-time-series-'));
    try {
      const series: ZektaNumberTimeSeries = await ZektaNumberTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        type: 'f64',
        create: true,
      });

      const push1: Promise<void> = series.push(1, 10);
      const push2: Promise<void> = series.push(2, 20);
      await Promise.all([push1, push2]);

      await expect(series.select()).resolves.toEqual([
        { time: 1, value: 10 },
        { time: 2, value: 20 },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should preserve distinct values within an insert batch', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-number-time-series-'));
    try {
      const series: ZektaNumberTimeSeries = await ZektaNumberTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        type: 'f64',
        create: true,
      });

      await series.insert([
        { time: 3, value: 30 },
        { time: 4, value: 40 },
        { time: 5, value: 50 },
      ]);

      await expect(series.select({ from: 3, to: 5 })).resolves.toEqual([
        { time: 3, value: 30 },
        { time: 4, value: 40 },
        { time: 5, value: 50 },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should accept readonly entry arrays like the base contract', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-number-time-series-'));
    try {
      const series: ZektaNumberTimeSeries = await ZektaNumberTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        type: 'f64',
        create: true,
      });

      const entries: readonly TimeSeriesEntry<number>[] = [
        { time: 10, value: 10 },
        { time: 20, value: 20 },
      ];
      await series.insert(entries);

      await expect(series.select({ from: 10, to: 20 })).resolves.toEqual([
        { time: 10, value: 10 },
        { time: 20, value: 20 },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
});
