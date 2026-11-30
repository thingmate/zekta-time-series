import {
  TimeSeries,
  type TimeSeriesDeleteOptions,
  type TimeSeriesEntry,
  type TimeSeriesSelectOptions,
} from '@thingmate/time-series';
import { uint8ArrayToHex } from '@xstd/hex';
import { Path, type PathInput } from '@xstd/path';
import { sha256 } from '@xstd/sha256';
import { mkdir, readFile, readdir, rm } from 'node:fs/promises';
import {
  cleanupBucketTempFiles,
  createBucketTempFileName,
} from '../../bucket.private/helpers.private/temp-files/temp-files.ts';
import { type ZektaTimeBucketFlushOptions } from '../../bucket.private/zekta-time-bucket.ts';
import { handlePromiseAllSettledResult } from '../../helpers.private/handle-promise-all-settled-result.ts';
import { safeWriteFile } from '../../helpers.private/safe-write-file/safe-write-file.ts';
import { throwIfTimeIsInvalid } from '../../helpers.private/throw-if-time-is-invalid/throw-if-time-is-invalid.ts';
import { type OpenZektaTimeSeriesOptions, ZektaTimeSeries } from '../../zekta-time-series.ts';

/* OPEN */

/**
 * Options for opening (or creating) a "ZektaBytesTimeSeries": the series
 * options, without "valueByteLength" (the values are content-addressed
 * sha256 identifiers, always 32 bytes).
 */
export interface OpenZektaBytesTimeSeriesOptions extends Omit<
  OpenZektaTimeSeriesOptions,
  'valueByteLength'
> {
  readonly dirPath: PathInput;
}

interface ZektaBytesTimeSeriesOptions {
  readonly timeSeries: ZektaTimeSeries;
  readonly filesPath: Path;
}

/* CLASS */

/**
 * A time series that stores byte-array values of any length. Each value is
 * stored once and referenced by its sha256 hash: identical values share the
 * same storage.
 *
 * "delete" leaves the storage of removed values in place (it may be shared
 * with the remaining entries); "drop" removes it entirely.
 */
export class ZektaBytesTimeSeries extends TimeSeries<Uint8Array> {
  static async open({
    dirPath,
    ...options
  }: OpenZektaBytesTimeSeriesOptions): Promise<ZektaBytesTimeSeries> {
    const timeSeries: ZektaTimeSeries = await ZektaTimeSeries.open({
      ...options,
      dirPath,
      valueByteLength: 32,
    });
    const filesPath: Path = Path.of(dirPath).concat('files');

    /* the blob stores write their temp files in the files directory: leftover
    temp files from interrupted stores are cleaned up like the bucket ones */
    await cleanupBucketTempFiles(filesPath);

    return new ZektaBytesTimeSeries({ timeSeries, filesPath });
  }

  readonly #timeSeries: ZektaTimeSeries;
  readonly #filesPath: Path;

  #queue: Promise<unknown>;

  private constructor({ timeSeries, filesPath }: ZektaBytesTimeSeriesOptions) {
    super();

    this.#timeSeries = timeSeries;
    this.#filesPath = filesPath;

    this.#queue = Promise.resolve();
  }

  #run<GReturn>(task: () => PromiseLike<GReturn> | GReturn): Promise<GReturn> {
    return (this.#queue = this.#queue.then(task, task));
  }

  /* OPERATIONS */

  async #storeFile(data: Uint8Array): Promise<Uint8Array /* id */> {
    const id: Uint8Array = sha256(data);
    const path: Path = this.#filesPath.concat(uint8ArrayToHex(id));
    /* the temp file lives in the same directory (same filesystem), the rename
    inside "safeWriteFile" is atomic */
    const tempFilePath: Path = this.#filesPath.concat(createBucketTempFileName());
    await mkdir(path.dirname().toString(), {
      recursive: true,
    });
    await safeWriteFile(path, tempFilePath, data);
    return id;
  }

  override push(time: number, value: Uint8Array): Promise<void> {
    return this.#run(async (): Promise<void> => {
      /* validated before the store: a rejected push must not store any file */
      throwIfTimeIsInvalid(time);
      return this.#timeSeries.push(time, await this.#storeFile(value));
    });
  }

  override insert(entries: readonly TimeSeriesEntry<Uint8Array>[]): Promise<void> {
    return this.#run(async (): Promise<void> => {
      /* every entry is validated before anything is stored: a rejected batch
      must not leave any stored file behind */
      for (let i: number = 0; i < entries.length; i += 1) {
        throwIfTimeIsInvalid(entries[i].time);
      }

      return this.#timeSeries.insert(
        handlePromiseAllSettledResult(
          await Promise.allSettled(
            entries.map(({ value }: TimeSeriesEntry<Uint8Array>): Promise<Uint8Array> => {
              return this.#storeFile(value);
            }),
          ),
        ).map((id: Uint8Array, index: number): TimeSeriesEntry<Uint8Array> => {
          return {
            time: entries[index].time,
            value: id,
          };
        }),
      );
    });
  }

  override select(
    options?: TimeSeriesSelectOptions,
  ): Promise<readonly TimeSeriesEntry<Uint8Array>[]> {
    return this.#run(async (): Promise<readonly TimeSeriesEntry<Uint8Array>[]> => {
      return handlePromiseAllSettledResult(
        await Promise.allSettled(
          (await this.#timeSeries.select(options)).map(
            async ({
              time,
              value,
            }: TimeSeriesEntry<Uint8Array>): Promise<TimeSeriesEntry<Uint8Array>> => {
              return {
                time,
                value: await readFile(this.#filesPath.concat(uint8ArrayToHex(value)).toString()),
              };
            },
          ),
        ),
      );
    });
  }

  override delete(options?: TimeSeriesDeleteOptions): Promise<void> {
    return this.#run((): Promise<void> => {
      return this.#timeSeries.delete(options);
    });
  }

  override drop(): Promise<void> {
    return this.#run(async (): Promise<void> => {
      /* the files directory is removed only once no id remains on disk:
      removing it earlier would leave the persisted buckets referencing
      missing blobs if a crash happens in between */
      await this.#timeSeries.drop();
      await this.#timeSeries.flush();
      await rm(this.#filesPath.toString(), {
        recursive: true,
        force: true,
      });
    });
  }

  /**
   * Removes the stored files that are no longer referenced by any entry.
   *
   * It reads every entry of the series: call it after deletions, when you
   * want to reclaim their storage.
   */
  async compact(): Promise<void> {
    return this.#run(async (): Promise<void> => {
      /* the referenced identifiers are read after everything is persisted:
      removing a file still referenced on disk would leave a dangling entry
      if a crash happens in between */
      await this.#timeSeries.flush();

      const referencedIds: Set<string> = new Set(
        (await this.#timeSeries.select()).map(({ value }: TimeSeriesEntry<Uint8Array>): string => {
          return uint8ArrayToHex(value);
        }),
      );

      let fileNames: string[];
      try {
        fileNames = await readdir(this.#filesPath.toString());
      } catch (error: unknown) {
        if ((error as { code?: string }).code === 'ENOENT') {
          return; /* nothing stored yet */
        }
        throw error;
      }

      await Promise.all(
        fileNames
          .filter((fileName: string): boolean => {
            return !referencedIds.has(fileName);
          })
          .map((fileName: string): Promise<void> => {
            return rm(this.#filesPath.concat(fileName).toString(), { force: true });
          }),
      );
    });
  }

  /* FLUSH */

  override flush(options?: ZektaTimeBucketFlushOptions): Promise<void> {
    return this.#run((): Promise<void> => {
      return this.#timeSeries.flush(options);
    });
  }
}
