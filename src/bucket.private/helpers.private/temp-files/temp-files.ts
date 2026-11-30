import { Path, type PathInput } from '@xstd/path';
import { randomUUID } from 'node:crypto';
import type { Dirent } from 'node:fs';
import { readdir, rm } from 'node:fs/promises';

const BUCKET_TEMP_FILE_NAME_PREFIX: string = '.zekta-bucket-';
const BUCKET_TEMP_FILE_NAME_SUFFIX: string = '.tmp';

/**
 * Deletes the temp files left behind in the given directory by flushes which
 * were interrupted (crashed process in the middle of a write). Best placed
 * on the directory which contains the buckets directory: it is where flushes
 * write their temp files. A missing directory is a no-op.
 */
export async function cleanupBucketTempFiles(directoryPath: PathInput): Promise<void> {
  const directory: Path = Path.of(directoryPath);
  let tempFilePaths: Path[];
  try {
    tempFilePaths = (await readdir(directory.toString(), { withFileTypes: true }))
      .filter((entry): boolean => {
        return (
          entry.isFile() &&
          entry.name.startsWith(BUCKET_TEMP_FILE_NAME_PREFIX) &&
          entry.name.endsWith(BUCKET_TEMP_FILE_NAME_SUFFIX) &&
          entry.name.length >
            BUCKET_TEMP_FILE_NAME_PREFIX.length + BUCKET_TEMP_FILE_NAME_SUFFIX.length
        );
      })
      .map((entry: Dirent): Path => {
        return directory.concat(entry.name);
      });
  } catch (error: unknown) {
    if ((error as { code?: string }).code === 'ENOENT') {
      return; /* nothing to clean up */
    }
    throw error;
  }

  await Promise.all(
    tempFilePaths.map((filePath: Path): Promise<void> => {
      return rm(filePath.toString(), { force: true });
    }),
  );
}

/**
 * Returns a unique temporary file name (".zekta-bucket-&lt;uuid&gt;.tmp").
 *
 * Leftover temp files from interrupted writes are removed by
 * {@link cleanupBucketTempFiles}.
 */
export function createBucketTempFileName(): string {
  return `${BUCKET_TEMP_FILE_NAME_PREFIX}${randomUUID()}${BUCKET_TEMP_FILE_NAME_SUFFIX}`;
}
