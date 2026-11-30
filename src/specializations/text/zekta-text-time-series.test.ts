import type { TimeSeriesEntry } from '@thingmate/time-series';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { ZektaTextTimeSeries } from './zekta-text-time-series.ts';

describe('ZektaTextTimeSeries', () => {
  it('should round-trip well-formed strings, including multibyte and empty ones', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-text-time-series-'));
    try {
      const series: ZektaTextTimeSeries = await ZektaTextTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      const values: readonly string[] = ['', 'plain', 'héllo wörld', '日本語テキスト', '🚀🎉'];
      for (let i: number = 0; i < values.length; i += 1) {
        await series.push(i, values[i]);
      }

      await expect(series.select()).resolves.toEqual(
        values.map((value: string, time: number): TimeSeriesEntry<string> => {
          return { time, value };
        }),
      );
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should insert readonly batches of entries', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-text-time-series-'));
    try {
      const series: ZektaTextTimeSeries = await ZektaTextTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      const entries: readonly TimeSeriesEntry<string>[] = [
        { time: 30, value: 'three' },
        { time: 10, value: 'one' },
        { time: 20, value: 'two' },
      ];
      await series.insert(entries);

      await expect(series.select()).resolves.toEqual([
        { time: 10, value: 'one' },
        { time: 20, value: 'two' },
        { time: 30, value: 'three' },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should store lone surrogates as U+FFFD replacement characters, as documented', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-text-time-series-'));
    try {
      const series: ZektaTextTimeSeries = await ZektaTextTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      await series.push(1, '\uD800');

      await expect(series.select({ from: 1, to: 2 })).resolves.toEqual([
        { time: 1, value: '\uFFFD' },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should remove the stored files when dropping the series', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-text-time-series-'));
    try {
      const series: ZektaTextTimeSeries = await ZektaTextTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      await series.push(1, 'data');
      await series.flush();
      await expect(stat(join(directory, 'files'))).resolves.toBeTruthy();

      await series.drop();

      await expect(stat(join(directory, 'files'))).rejects.toThrow();
      await expect(series.select()).resolves.toEqual([]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should flush and keep entries after a reload', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-text-time-series-'));
    try {
      const series: ZektaTextTimeSeries = await ZektaTextTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      await series.push(1, 'data');
      await series.flush({ unload: true });

      const reloaded: ZektaTextTimeSeries = await ZektaTextTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
      });
      await expect(reloaded.select({ from: 1, to: 1 })).resolves.toEqual([
        { time: 1, value: 'data' },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
});
