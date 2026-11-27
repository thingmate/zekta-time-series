import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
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
});
