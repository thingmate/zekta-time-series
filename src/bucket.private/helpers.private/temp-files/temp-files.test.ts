import { mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it, vi } from 'vitest';
import { cleanupBucketTempFiles } from './temp-files.ts';

/* pass-through mock of node:fs/promises, so individual tests can fault-inject
on readdir (e.g. simulate a permission error) */
vi.mock('node:fs/promises', async (importOriginal): Promise<typeof import('node:fs/promises')> => {
  const actual: typeof import('node:fs/promises') =
    await importOriginal<typeof import('node:fs/promises')>();
  return {
    ...actual,
    readdir: vi.fn(actual.readdir) as unknown as typeof readdir,
  };
});

describe('cleanupBucketTempFiles', () => {
  it('should be a no-op when the directory does not exist', async () => {
    const directory: string = join(tmpdir(), `zekta-temp-files-${Date.now()}-does-not-exist`);
    await expect(cleanupBucketTempFiles(directory)).resolves.toBeUndefined();
  });

  it('should only delete the files matching the temp file name pattern', async () => {
    const directory: string = await mkdtemp(join(tmpdir(), 'zekta-temp-files-'));
    try {
      await mkdir(join(directory, '.zekta-bucket-some-directory.tmp'), { recursive: true });
      await writeFile(join(directory, '.zekta-bucket-abc.tmp'), 'leftover');
      await writeFile(join(directory, 'keep-me.txt'), 'keep');
      await writeFile(join(directory, '.zekta-bucket-.tmp'), 'empty-uuid');

      await cleanupBucketTempFiles(directory);

      /* matching files are deleted... */
      await expect(readFile(join(directory, '.zekta-bucket-abc.tmp'))).rejects.toThrow();

      /* ...directories are preserved even when they match the pattern... */
      await expect(stat(join(directory, '.zekta-bucket-some-directory.tmp'))).resolves.toBeTruthy();

      /* ...and unrelated files are untouched */
      await expect(readFile(join(directory, 'keep-me.txt'), { encoding: 'utf8' })).resolves.toBe(
        'keep',
      );
      /* the pattern requires a non-empty uuid between the prefix and the suffix */
      await expect(
        readFile(join(directory, '.zekta-bucket-.tmp'), { encoding: 'utf8' }),
      ).resolves.toBe('empty-uuid');
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });

  it('should propagate errors other than a missing directory', async () => {
    vi.mocked(readdir).mockRejectedValueOnce(
      Object.assign(new Error('simulated permission failure'), { code: 'EACCES' }),
    );

    /* only ENOENT is a no-op: any other readdir failure is real and must
    reach the caller */
    await expect(cleanupBucketTempFiles(join(tmpdir(), 'zekta-temp-files-'))).rejects.toThrow(
      'simulated permission failure',
    );
  });
});
