import { uint8ArrayToHex } from '@xstd/hex';
import { sha256 } from '@xstd/sha256';
import { mkdtemp, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { ZektaBytesTimeSeries } from './zekta-bytes-time-series.ts';

/* pass-through mock of node:fs/promises, so individual tests can fault-inject
on writeFile (e.g. simulate a crash in the middle of a blob store) */
vi.mock('node:fs/promises', async (importOriginal): Promise<typeof import('node:fs/promises')> => {
  const actual: typeof import('node:fs/promises') =
    await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...actual,
    writeFile: vi.fn(actual.writeFile) as typeof writeFile,
  };
});

describe('ZektaBytesTimeSeries', () => {
  it('should not leave partial content under a content-addressed file name when a store is interrupted', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bytes-time-series-'));
    try {
      const actualFs: typeof import('node:fs/promises') = await vi.importActual('node:fs/promises');
      const series: ZektaBytesTimeSeries = await ZektaBytesTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      const value: Uint8Array = new Uint8Array(128).map(
        (_: number, index: number): number => index & 255,
      );
      const blobPath: string = join(directory, 'files', uint8ArrayToHex(sha256(value)));

      /* fault injection: the blob write is interrupted after half the content */
      vi.mocked(writeFile).mockImplementationOnce(async (file, data, options): Promise<void> => {
        const bytes: Uint8Array = data as Uint8Array;
        await actualFs.writeFile(file, bytes.subarray(0, bytes.length >> 1), options);
        throw new Error('simulated crash mid-write');
      });
      await expect(series.push(1, value)).rejects.toThrow('simulated crash mid-write');

      /* the content-addressed name must not exist: a file under "sha256(value)"
      promises the full content, a partial one would be read back silently
      corrupted by any later holder of this id */
      await expect(stat(blobPath)).rejects.toThrow();

      /* a retry of the same value stores it completely and reads back intact */
      await series.push(1, value);
      const entries = await series.select({ from: 1, to: 2 });
      expect(entries.length).toBe(1);
      /* readFile yields a Buffer (Uint8Array subclass): compare as plain bytes */
      expect(new Uint8Array(entries[0].value)).toEqual(value);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should remove the stored files when dropping the series', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bytes-time-series-'));
    try {
      const series: ZektaBytesTimeSeries = await ZektaBytesTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      await series.push(1, new Uint8Array([1, 2, 3, 4]));
      await series.flush();
      await expect(stat(join(directory, 'files'))).resolves.toBeTruthy();

      await series.drop();

      /* after a drop no id remains anywhere on disk: the whole files directory
      is unreachable data and must be gone */
      await expect(stat(join(directory, 'files'))).rejects.toThrow();
      await expect(series.select()).resolves.toEqual([]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should delete entries through the bytes wrapper', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bytes-time-series-'));
    try {
      const series: ZektaBytesTimeSeries = await ZektaBytesTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      await series.push(1, new Uint8Array([1, 2, 3]));
      await series.push(2, new Uint8Array([4, 5, 6]));

      await series.delete({ from: 2 });

      /* readFile yields a Buffer (Uint8Array subclass): compare as plain bytes */
      const entries = await series.select();
      expect(entries.length).toBe(1);
      expect(entries[0].time).toBe(1);
      expect(new Uint8Array(entries[0].value)).toEqual(new Uint8Array([1, 2, 3]));
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should remove the stored files that are no longer referenced by any entry', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bytes-time-series-'));
    try {
      const series: ZektaBytesTimeSeries = await ZektaBytesTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      const sharedValue: Uint8Array = new Uint8Array([1, 1, 1]);
      const uniqueValue: Uint8Array = new Uint8Array([2, 2, 2]);
      await series.push(1, sharedValue);
      await series.push(2, uniqueValue);
      await series.push(3, sharedValue); /* same value: shares the same stored file */
      await series.flush();

      const sharedPath: string = join(directory, 'files', uint8ArrayToHex(sha256(sharedValue)));
      const uniquePath: string = join(directory, 'files', uint8ArrayToHex(sha256(uniqueValue)));

      await series.delete({ from: 2, to: 2 });

      /* "delete" does not reclaim: the file is still on disk… */
      await expect(stat(uniquePath)).resolves.toBeTruthy();

      /* …and "compact" removes exactly the unreferenced files: the shared
      file stays (entries 1 and 3 still reference it) */
      await series.compact();

      await expect(stat(sharedPath)).resolves.toBeTruthy();
      await expect(stat(uniquePath)).rejects.toThrow();

      /* readFile yields a Buffer (Uint8Array subclass): compare as plain bytes */
      const entries = await series.select();
      expect(entries.length).toBe(2);
      expect(entries[0].time).toBe(1);
      expect(new Uint8Array(entries[0].value)).toEqual(sharedValue);
      expect(entries[1].time).toBe(3);
      expect(new Uint8Array(entries[1].value)).toEqual(sharedValue);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should clean up leftover temp files in the files directory when opening', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bytes-time-series-'));
    try {
      const series: ZektaBytesTimeSeries = await ZektaBytesTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      const value: Uint8Array = new Uint8Array([1, 2, 3]);
      await series.push(1, value);
      await series.flush({ unload: true });

      /* leftover from a process which died in the middle of a blob store */
      await writeFile(join(directory, 'files', '.zekta-bucket-123e4567-e89b.tmp'), 'leftover');

      await ZektaBytesTimeSeries.open({ dirPath: directory, bucketTimeRange: 512 });

      /* the leftover temp file must be gone, the stored blob untouched */
      await expect(
        stat(join(directory, 'files', '.zekta-bucket-123e4567-e89b.tmp')),
      ).rejects.toThrow();
      await expect(
        stat(join(directory, 'files', uint8ArrayToHex(sha256(value)))),
      ).resolves.toBeTruthy();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should not store any file when an insert batch is rejected', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bytes-time-series-'));
    try {
      const series: ZektaBytesTimeSeries = await ZektaBytesTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      await expect(
        series.insert([
          { time: 1, value: new Uint8Array([1, 2, 3]) },
          { time: Number.NaN, value: new Uint8Array([4, 5, 6]) },
        ]),
      ).rejects.toThrow(RangeError);

      /* the rejected batch must not leave any stored file behind: the files
      directory is not even created */
      await expect(stat(join(directory, 'files'))).rejects.toThrow();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should be a no-op when a fresh series is compacted', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-bytes-time-series-'));
    try {
      const series: ZektaBytesTimeSeries = await ZektaBytesTimeSeries.open({
        dirPath: directory,
        bucketTimeRange: 512,
        create: true,
      });

      await series.compact();

      await expect(series.select()).resolves.toEqual([]);
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
});
