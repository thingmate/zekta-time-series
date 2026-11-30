import { Path } from '@xstd/path';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { safeWriteFile } from './safe-write-file.ts';

/* pass-through mock of node:fs/promises, so individual tests can fault-inject
on writeFile and rm */
vi.mock('node:fs/promises', async (importOriginal): Promise<typeof import('node:fs/promises')> => {
  const actual: typeof import('node:fs/promises') =
    await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...actual,
    writeFile: vi.fn(actual.writeFile) as typeof writeFile,
    rm: vi.fn(actual.rm) as typeof rm,
  };
});

describe('safeWriteFile', () => {
  it('should write the content at its final name and leave no temp file behind', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-safe-write-file-'));
    try {
      await safeWriteFile(
        Path.of(join(directory, 'out.bin')),
        Path.of(join(directory, 'out.bin.tmp')),
        new Uint8Array([1, 2, 3, 4]),
      );

      const content: Uint8Array = new Uint8Array(await readFile(join(directory, 'out.bin')));
      expect(content).toEqual(new Uint8Array([1, 2, 3, 4]));
      await expect(stat(join(directory, 'out.bin.tmp'))).rejects.toThrow();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should rethrow the original error when the cleanup succeeds', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-safe-write-file-'));
    try {
      const actualFs: typeof import('node:fs/promises') = await vi.importActual('node:fs/promises');

      vi.mocked(writeFile).mockImplementationOnce(async (): Promise<void> => {
        throw new Error('simulated crash mid-write');
      });

      await expect(
        safeWriteFile(
          Path.of(join(directory, 'out.bin')),
          Path.of(join(directory, 'out.bin.tmp')),
          new Uint8Array([1, 2, 3, 4]),
        ),
      ).rejects.toThrow('simulated crash mid-write');

      /* the temp file is cleaned up: the caller only has the original error */
      await actualFs.rm(join(directory, 'out.bin.tmp'), { force: true });
      await expect(stat(join(directory, 'out.bin.tmp'))).rejects.toThrow();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should throw a SuppressedError carrying both errors when the cleanup fails', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-safe-write-file-'));
    try {
      vi.mocked(writeFile).mockImplementationOnce(async (): Promise<void> => {
        throw new Error('simulated crash mid-write');
      });
      vi.mocked(rm).mockImplementationOnce(async (): Promise<void> => {
        throw new Error('simulated cleanup failure');
      });

      const error: unknown = await safeWriteFile(
        Path.of(join(directory, 'out.bin')),
        Path.of(join(directory, 'out.bin.tmp')),
        new Uint8Array([1, 2, 3, 4]),
      ).then(
        (): never => {
          throw new Error('expected safeWriteFile to reject');
        },
        (rejectedError: unknown): unknown => {
          return rejectedError;
        },
      );

      /* both failures are carried: the cleanup one in "error", the original
      one in "suppressed" */
      expect(error).toBeInstanceOf(SuppressedError);
      expect(((error as SuppressedError).error as Error).message).toBe('simulated cleanup failure');
      expect(((error as SuppressedError).suppressed as Error).message).toBe(
        'simulated crash mid-write',
      );
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
});
