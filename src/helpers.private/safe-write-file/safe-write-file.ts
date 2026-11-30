import { type Path } from '@xstd/path';
import { rename, rm, writeFile } from 'node:fs/promises';

/**
 * Writes "data" to "filePath" through a temp file: the content is written
 * aside and synced, then atomically renamed onto its final name. An
 * interrupted write leaves either no file or a leftover temp file, never
 * partial content under the final name. The temp file must live in the same
 * directory as "filePath", or in a directory known to share its filesystem,
 * otherwise the rename fails (EXDEV). A failure removes the temp file
 * best-effort and rethrows the original error; if the cleanup itself fails,
 * a "SuppressedError" is thrown instead, carrying the cleanup error in
 * "error" and the original one in "suppressed".
 */
export async function safeWriteFile(
  filePath: Path,
  tempFilePath: Path,
  data: Uint8Array,
): Promise<void> {
  try {
    await writeFile(tempFilePath.toString(), data, { flush: true });
    await rename(tempFilePath.toString(), filePath.toString());
  } catch (error: unknown) {
    try {
      await rm(tempFilePath.toString(), { force: true });
    } catch (cleanupError: unknown) {
      throw new SuppressedError(
        cleanupError,
        error,
        'Failed to remove the temp file after a failed safe write.',
      );
    }
    throw error;
  }
}
