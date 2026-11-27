import { mkdtemp, rm } from 'node:fs/promises';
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
});
