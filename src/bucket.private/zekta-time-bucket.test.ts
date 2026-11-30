import type { TimeSeriesEntry } from '@thingmate/time-series';
import { execFile } from 'node:child_process';
import type { Stats } from 'node:fs';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { describe, expect, it, vi, type MockInstance } from 'vitest';
import { ZektaTimeBucket } from './zekta-time-bucket.ts';

const execFileAsync: (
  file: string,
  args: readonly string[],
  options: { timeout: number },
) => Promise<void> = promisify(execFile) as unknown as (
  file: string,
  args: readonly string[],
  options: { timeout: number },
) => Promise<void>;

/* pass-through mock of node:fs/promises, so individual tests can fault-inject
on writeFile (e.g. simulate a crash in the middle of a flush) */
vi.mock('node:fs/promises', async (importOriginal): Promise<typeof import('node:fs/promises')> => {
  const actual: typeof import('node:fs/promises') =
    await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...actual,
    writeFile: vi.fn(actual.writeFile) as typeof writeFile,
  };
});

describe('ZektaTimeBucket', () => {
  it('should not schedule an auto-flush after a read-only operation', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    try {
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: '/tmp/zekta-read-only-bucket',
        from: 0,
        to: 512,
        valueByteLength: 4,
      });
      const flushSpy: MockInstance = vi.spyOn(bucket, 'flush');

      await bucket.select(); /* read-only: no pending change */

      await vi.advanceTimersByTimeAsync(2000);

      /* a read must not arm the 1s auto-flush timer: nothing is pending, and
      the useless timer keeps the event loop alive for nothing */
      expect(flushSpy).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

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

  it('should repair a bucket file with a torn tail by trimming it to complete entries', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      /* 2 complete entries (float64 time + 4-byte value = 12 bytes each) + a 3-byte torn tail */
      const tornBytes: Uint8Array = new Uint8Array(27);
      const view: DataView = new DataView(tornBytes.buffer);
      view.setFloat64(0, 10, true);
      view.setFloat64(12, 20, true);

      await writeFile(join(directory, '0.bucket'), tornBytes);

      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      /* the complete entries are readable... */
      await expect(bucket.select()).resolves.toEqual([
        { time: 10, value: new Uint8Array([0, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([0, 0, 0, 0]) },
      ]);

      /* ...and the file itself is repaired on disk: exactly the 2 complete entries */
      const bucketFileStat: Stats = await stat(join(directory, '0.bucket'));
      expect(bucketFileStat.size).toBe(24);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should append in place to the bucket file when pushing at the end', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucketFilePath: string = join(directory, '0.bucket');
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      await bucket.insert([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
      ]);
      await bucket.flush();
      const before: Stats = await stat(bucketFilePath);

      await bucket.push(30, new Uint8Array([3, 0, 0, 0]));
      await bucket.flush();
      const after: Stats = await stat(bucketFilePath);

      /* the tail push must be an in-place append: same file identity, one more entry */
      expect(after.ino).toBe(before.ino);
      expect(after.size).toBe(before.size + 12);

      await expect(
        new ZektaTimeBucket({
          bucketsPath: directory,
          from: 0,
          to: 100,
          valueByteLength: 4,
        }).select(),
      ).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should append in place when an insert batch lands entirely after the existing entries', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucketFilePath: string = join(directory, '0.bucket');
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      await bucket.insert([{ time: 10, value: new Uint8Array([1, 0, 0, 0]) }]);
      await bucket.flush();
      const before: Stats = await stat(bucketFilePath);

      await bucket.insert([
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
      await bucket.flush();
      const after: Stats = await stat(bucketFilePath);

      expect(after.ino).toBe(before.ino);
      expect(after.size).toBe(36);

      await expect(
        new ZektaTimeBucket({
          bucketsPath: directory,
          from: 0,
          to: 100,
          valueByteLength: 4,
        }).select(),
      ).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should truncate the bucket file in place when deleting entries at the end', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucketFilePath: string = join(directory, '0.bucket');
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      await bucket.insert([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
      await bucket.flush();
      const before: Stats = await stat(bucketFilePath);

      await bucket.delete({ from: 30 });
      await bucket.flush();
      const after: Stats = await stat(bucketFilePath);

      /* deleting the tail must be an in-place truncate: same file identity, fewer bytes */
      expect(after.ino).toBe(before.ino);
      expect(after.size).toBe(24);

      await expect(
        new ZektaTimeBucket({
          bucketsPath: directory,
          from: 0,
          to: 100,
          valueByteLength: 4,
        }).select(),
      ).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should rewrite the bucket file when inserting in the middle', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucketFilePath: string = join(directory, '0.bucket');
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      await bucket.insert([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
      await bucket.flush();
      const before: Stats = await stat(bucketFilePath);

      await bucket.insert([{ time: 20, value: new Uint8Array([2, 0, 0, 0]) }]);
      await bucket.flush();
      const after: Stats = await stat(bucketFilePath);

      /* a mid-insert cannot be done in place: the atomic rewrite replaces the file */
      expect(after.ino).not.toBe(before.ino);

      await expect(
        new ZektaTimeBucket({
          bucketsPath: directory,
          from: 0,
          to: 100,
          valueByteLength: 4,
        }).select(),
      ).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should append in place after repairing a torn tail', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucketFilePath: string = join(directory, '0.bucket');

      /* 2 complete entries + a 3-byte torn tail, as left by an interrupted append */
      const tornBytes: Uint8Array = new Uint8Array(27);
      const view: DataView = new DataView(tornBytes.buffer);
      view.setFloat64(0, 10, true);
      view.setFloat64(12, 20, true);
      await writeFile(bucketFilePath, tornBytes);
      const raw: Stats = await stat(bucketFilePath);

      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      await bucket.push(30, new Uint8Array([3, 0, 0, 0]));
      await bucket.flush();
      const after: Stats = await stat(bucketFilePath);

      /* the repair and the following append must both happen in place */
      expect(after.ino).toBe(raw.ino);
      expect(after.size).toBe(36);

      await expect(
        new ZektaTimeBucket({
          bucketsPath: directory,
          from: 0,
          to: 100,
          valueByteLength: 4,
        }).select(),
      ).resolves.toEqual([
        { time: 10, value: new Uint8Array([0, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([0, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should leave the previous bucket file intact when a flush is interrupted mid-write', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const actualFs: typeof import('node:fs/promises') = await vi.importActual('node:fs/promises');
      const bucketFilePath: string = join(directory, '0.bucket');

      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      await bucket.insert([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
      ]);
      await bucket.flush();
      const persistedBytes: Uint8Array = new Uint8Array(await readFile(bucketFilePath));

      await bucket.insert([{ time: 15, value: new Uint8Array([4, 0, 0, 0]) }]);

      /* fault injection: the write is interrupted after half the new content */
      vi.mocked(writeFile).mockImplementationOnce(async (file, data, options): Promise<void> => {
        const bytes: Uint8Array = data as Uint8Array;
        await actualFs.writeFile(file, bytes.subarray(0, bytes.length >> 1), options);
        throw new Error('simulated crash mid-write');
      });
      await expect(bucket.flush()).rejects.toThrow('simulated crash mid-write');

      /* the previous complete content must still be on disk, untouched */
      expect(new Uint8Array(await readFile(bucketFilePath))).toEqual(persistedBytes);

      /* and a fresh instance must reload exactly the previous entries */
      const reloadedBucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });
      await expect(reloadedBucket.select()).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should flush periodically while writes continue without pause', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      /* sustained writes for ~1.2s: the pending changes must reach the disk
      within ~1s of the first change, even if the writes never pause */
      for (let i: number = 0; i < 12; i += 1) {
        await bucket.push(i, new Uint8Array([i, 0, 0, 0]));
        await new Promise<void>((resolve): void => {
          setTimeout(resolve, 100);
        });
      }

      /* the bucket file must have been written while the writes were ongoing */
      const persistedEntries: readonly TimeSeriesEntry<Uint8Array>[] = await new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      }).select();

      expect(persistedEntries.length).toBeGreaterThan(0);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should place inserted entries after existing entries with an equal time', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      await bucket.insert([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
      await bucket.insert([
        { time: 15, value: new Uint8Array([4, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([5, 0, 0, 0]) },
      ]);

      await expect(bucket.select()).resolves.toEqual([
        { time: 10, value: new Uint8Array([1, 0, 0, 0]) },
        { time: 15, value: new Uint8Array([4, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([2, 0, 0, 0]) },
        { time: 20, value: new Uint8Array([5, 0, 0, 0]) },
        { time: 30, value: new Uint8Array([3, 0, 0, 0]) },
      ]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should keep entries sorted and stable when inserting random batches', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    try {
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      const reference: TimeSeriesEntry<Uint8Array>[] = [];
      let counter: number = 0;
      for (let batch: number = 0; batch < 20; batch += 1) {
        const entries: TimeSeriesEntry<Uint8Array>[] = Array.from(
          { length: 50 },
          (): TimeSeriesEntry<Uint8Array> => {
            const id: number = counter;
            counter += 1;
            return {
              time: Math.floor(Math.random() * 100),
              value: new Uint8Array([(id >> 8) & 255, id & 255, 0, 0]),
            };
          },
        );
        await bucket.insert(entries);
        reference.push(...entries);
      }

      /* stable sort: entries with an equal time keep their insertion order */
      const expected: readonly TimeSeriesEntry<Uint8Array>[] = [...reference].sort(
        (a: TimeSeriesEntry<Uint8Array>, b: TimeSeriesEntry<Uint8Array>): number => a.time - b.time,
      );

      await expect(bucket.select()).resolves.toEqual(expected);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should report auto-flush failures through the console fallback', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-time-bucket-'));
    const consoleErrorSpy: MockInstance = vi
      .spyOn(console, 'error')
      .mockImplementation((): void => {});
    const previousReportError: unknown = (globalThis as { reportError?: unknown }).reportError;
    delete (globalThis as { reportError?: unknown }).reportError;
    try {
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: directory,
        from: 0,
        to: 100,
        valueByteLength: 4,
      });

      await bucket.push(1, new Uint8Array([1, 0, 0, 0]));

      /* the auto-flush timer fires ~1s after the operation: its write fails
      and the failure reaches the console.error fallback */
      vi.mocked(writeFile).mockImplementationOnce(async (): Promise<void> => {
        throw new Error('simulated flush failure');
      });
      await new Promise<void>((resolve): void => {
        setTimeout(resolve, 1500);
      });

      /* other buckets left over from earlier tests may also report through
      the fallback in the same window: the simulated failure must be among
      the reported errors */
      const flushFailure: unknown = consoleErrorSpy.mock.calls
        .map((call): unknown => call[0])
        .find((error: unknown): boolean => {
          return (error as Error)?.message === 'simulated flush failure';
        });
      expect(flushFailure).toBeDefined();

      /* the fault is consumed: this flush succeeds and the unload releases
      the auto timers before the directory removal */
      await bucket.flush({ unload: true });
    } finally {
      consoleErrorSpy.mockRestore();
      if (previousReportError !== undefined) {
        (globalThis as { reportError?: unknown }).reportError = previousReportError;
      }
      await rm(directory, { recursive: true, force: true });
    }
  });

  it(
    'should not keep the node process alive after an explicit unload flush',
    { timeout: 12000 },
    async (): Promise<void> => {
      const bucketModuleUrl: string = new URL('./zekta-time-bucket.ts', import.meta.url).href;
      const childCode: string = `
      const { ZektaTimeBucket } = await import(${JSON.stringify(bucketModuleUrl)});
      const { mkdtemp, rm } = await import('node:fs/promises');
      const { tmpdir } = await import('node:os');
      const { join } = await import('node:path');
      globalThis.reportError ??= console.error;
      const directory = await mkdtemp(join(tmpdir(), 'zekta-exit-'));
      try {
        const bucket = new ZektaTimeBucket({
          bucketsPath: directory,
          from: 0,
          to: 100,
          valueByteLength: 4,
        });
        await bucket.push(1, new Uint8Array([1, 0, 0, 0]));
        await bucket.flush({ unload: true });
      } finally {
        await rm(directory, { recursive: true, force: true });
      }
      /* the script ends here: an explicit unload flush is the "done" signal,
      the auto timers must not keep the event loop alive afterwards */
    `;

      const start: number = Date.now();
      await execFileAsync(
        process.execPath,
        ['--experimental-strip-types', '--input-type=module', '-e', childCode],
        { timeout: 15000 },
      );
      const duration: number = Date.now() - start;

      /* without unref the child stays alive until the auto-unload timer (~5s) */
      expect(duration).toBeLessThan(2000);
    },
  );
});
