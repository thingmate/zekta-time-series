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

  it.each([
    { type: 'u8' as const, values: [0, 1, 127, 128, 254, 255] },
    { type: 'i8' as const, values: [-128, -1, 0, 1, 127] },
    { type: 'u16' as const, values: [0, 32767, 32768, 65534, 65535] },
    { type: 'i16' as const, values: [-32768, -1, 0, 1, 32767] },
    { type: 'u32' as const, values: [0, 2147483647, 2147483648, 4294967294, 4294967295] },
    { type: 'i32' as const, values: [-2147483648, -1, 0, 1, 2147483647] },
    { type: 'f16' as const, values: [0, -0.5, 0.5, 1, 2, 2048, 65504, -65504] },
    {
      type: 'f32' as const,
      values: [0, -1.5, Math.fround(0.1), Math.fround(1e38), -Math.fround(1e38)],
    },
  ])(
    'should round-trip $type boundary values through the disk',
    async ({ type, values }): Promise<void> => {
      const directory: string = await mkdtemp(join(tmpdir(), 'zekta-number-time-series-'));
      try {
        const series: ZektaNumberTimeSeries = await ZektaNumberTimeSeries.open({
          dirPath: directory,
          bucketTimeRange: 512,
          type,
          create: true,
        });

        for (let i: number = 0; i < values.length; i += 1) {
          await series.push(i, values[i]);
        }
        await series.flush({ unload: true });

        /* the values must survive the disk round-trip: the decoded numbers are
        exactly the stored ones ("f32" values are the float32-rounded inputs) */
        const reloaded: ZektaNumberTimeSeries = await ZektaNumberTimeSeries.open({
          dirPath: directory,
          bucketTimeRange: 512,
          type,
        });
        await expect(reloaded.select()).resolves.toEqual(
          values.map((value: number, time: number): TimeSeriesEntry<number> => {
            return { time, value };
          }),
        );
      } finally {
        await rm(directory, { recursive: true, force: true });
      }
    },
  );
});
