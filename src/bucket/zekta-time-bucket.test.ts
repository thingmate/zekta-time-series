import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import type { TimeSeriesEntry } from '@thingmate/time-series';
import { ZektaTimeBucket } from './zekta-time-bucket.ts';

describe('ZektaTimeBucket', () => {
  it('should not crash the process when the auto-flush timer reports a flush failure', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const uncaughtErrors: unknown[] = [];
      const onUncaughtException = (error: unknown): void => {
        uncaughtErrors.push(error);
      };
      process.on('uncaughtException', onUncaughtException);
      try {
        const bucket: ZektaTimeBucket = new ZektaTimeBucket({
          bucketsPath: directory,
          from: 0,
          to: 100,
          valueByteLength: 4,
        });

        await bucket.push(1, new Uint8Array([1, 2, 3, 4]));

        /* The auto-flush timer fires ~1s after the last operation. Its error
        reporting runs inside a timer callback, outside of any try/catch: it must
        never throw, even when nothing fails. */
        await new Promise<void>((resolve): void => {
          setTimeout(resolve, 1500);
        });

        expect(uncaughtErrors).toEqual([]);
      } finally {
        process.off('uncaughtException', onUncaughtException);
      }
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should not partially insert entries when one of them is invalid', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      const entries: TimeSeriesEntry<Uint8Array>[] = [
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 200, value: new Uint8Array([2, 0, 0, 0]) } /* time out-of-range */,
      ];

      await expect(bucket.insert(entries)).rejects.toThrow();

      /* The failed insert must be a no-op: nothing in memory... */
      await expect(bucket.select()).resolves.toEqual([]);

      /* ...and nothing persisted, even after flush + unload + reload. */
      await bucket.flush({ unload: true });
      await expect(bucket.select()).resolves.toEqual([]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should not mutate the entries array passed by the caller', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      const entries: TimeSeriesEntry<Uint8Array>[] = [
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
      ];
      const snapshot: readonly unknown[] = [...entries];

      await bucket.insert(entries);

      expect(entries).toEqual(snapshot);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should throw a descriptive error when the bucket file size is not a multiple of the entry size', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      /* 2 complete entries (float64 time + 4-byte value = 12 bytes each) + a truncated 3-byte tail */
      const corruptedBytes: Uint8Array = new Uint8Array(27);
      const view: DataView = new DataView(corruptedBytes.buffer);
      view.setFloat64(0, 10, true);
      view.setFloat64(12, 20, true);

      await writeFile(join(directory, '0.bucket'), corruptedBytes);

      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      /* currently: opaque RangeError from misaligned reads ("Invalid array length") */
      await expect(bucket.select()).rejects.toThrow(/corrupted/i);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
});
