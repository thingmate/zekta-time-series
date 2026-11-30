import {
  normalizeTimeSeriesDeleteOptions,
  normalizeTimeSeriesSelectOptions,
  sortTimeSeriesEntries,
  TimeSeries,
  type TimeSeriesDeleteOptions,
  type TimeSeriesEntry,
  type TimeSeriesSelectOptions,
  type TimeSeriesTimeRange,
} from '@thingmate/time-series';
import { Path, type PathInput } from '@xstd/path';
import { mkdir, readdir, readFile, writeFile } from 'node:fs/promises';
import { cleanupBucketTempFiles } from './bucket.private/helpers.private/temp-files/temp-files.ts';
import {
  ZektaTimeBucket,
  type ZektaTimeBucketFlushOptions,
} from './bucket.private/zekta-time-bucket.ts';
import { ZektaTimeSeriesConfigV1Schema } from './config/v1/zekta-time-series-config-v1-schema.ts';
import type { ZektaTimeSeriesConfigV1 } from './config/v1/zekta-time-series-config-v1.ts';
import { binarySearch } from './helpers.private/binary-search/binary-search.ts';
import { handlePromiseAllSettledResult } from './helpers.private/handle-promise-all-settled-result.ts';

/* CONFIG */

/* OPEN */

/**
 * Options for opening (or creating) a "ZektaTimeSeries".
 *
 * "valueByteLength" and "bucketTimeRange" are persisted in the series
 * configuration file: when the file already exists, omitting them reads them
 * from it, and providing them must match the stored values or the open fails.
 * When the file is missing and "create" is true, "valueByteLength" is
 * required and "bucketTimeRange" defaults to 512.
 */
export interface OpenZektaTimeSeriesOptions
  extends
    Partial<Pick<ZektaTimeSeriesConfigV1, 'valueByteLength' | 'bucketTimeRange'>>,
    Omit<ZektaTimeSeriesConfigV1, 'version' | 'valueByteLength' | 'bucketTimeRange'> {
  /** Directory holding the series: "zekta.config.json" and the "buckets/" sub-directory. */
  readonly dirPath: PathInput;
  /** Creates the series when the configuration file is missing. Defaults to true. */
  readonly create?: boolean;
}

interface ZektaTimeSeriesOptions {
  readonly valueByteLength: number;
  readonly bucketTimeRange: number;
  readonly bucketsPath: Path;
  readonly buckets: ZektaTimeBucket[];
}

/* CLASS */

/**
 * A time series that stores fixed-length byte-array values indexed by time,
 * persisted on the file system.
 *
 * Create or open a series with {@link ZektaTimeSeries.open}. Entries are
 * always kept sorted by time, and every time range used by "select" and
 * "delete" is inclusive on both ends.
 *
 * Changes are applied in memory and persisted to disk automatically
 * (~1 second after the first pending change), or immediately through
 * "flush()". A failed persistence never loses the in-memory data: the next
 * flush retries.
 */
export class ZektaTimeSeries extends TimeSeries<Uint8Array> {
  /**
   * Opens the time series stored in "dirPath", or creates a new one when it
   * does not exist yet.
   *
   * Throws when the stored configuration is incompatible with the provided
   * options, or when the stored data looks corrupted.
   */
  static async open({
    dirPath,
    valueByteLength,
    bucketTimeRange,
    create = true,
  }: OpenZektaTimeSeriesOptions): Promise<ZektaTimeSeries> {
    dirPath = Path.of(dirPath);

    // 1) load config file
    const configPath: Path = dirPath.concat('zekta.config.json');
    let rawConfig: unknown;
    let configFileMissing: boolean = false;

    try {
      rawConfig = JSON.parse(await readFile(configPath.toString(), { encoding: 'utf8' }));
    } catch (error: unknown) {
      if ((error as { code?: string }).code !== 'ENOENT' || !create) {
        throw error;
      }

      if (valueByteLength === undefined) {
        throw new Error('Missing valueByteLength, while trying to create a new time series.');
      }

      bucketTimeRange ??= 512;

      /* creating: the provided options become the configuration */
      configFileMissing = true;
      rawConfig = {
        version: 1,
        valueByteLength,
        bucketTimeRange,
      };
    }

    /* a single validation point: a created configuration goes through the same
    schema as a stored one, so an invalid open never persists a configuration
    file which a later load would reject forever */
    const config: ZektaTimeSeriesConfigV1 = ZektaTimeSeriesConfigV1Schema.parse(rawConfig);

    if (valueByteLength !== undefined && config.valueByteLength !== valueByteLength) {
      throw new Error(
        `Incompatible valueByteLength: ${config.valueByteLength} !== ${valueByteLength}`,
      );
    }

    if (bucketTimeRange !== undefined && config.bucketTimeRange !== bucketTimeRange) {
      throw new Error(
        `Incompatible bucketTimeRange: ${config.bucketTimeRange} !== ${bucketTimeRange}`,
      );
    }

    if (configFileMissing) {
      await mkdir(configPath.dirname().toString(), { recursive: true });
      await writeFile(configPath.toString(), JSON.stringify(config), { encoding: 'utf8' });
    }

    // 2) load buckets
    const bucketsPath: Path = dirPath.concat('buckets');
    let buckets: ZektaTimeBucket[];
    try {
      buckets = (await readdir(bucketsPath.toString()))
        .filter((fileName: string): boolean => {
          return BUCKET_FILE_NAME_PATTERN.test(fileName);
        })
        .map((fileName: string): ZektaTimeBucket => {
          return ZektaTimeBucket.fromFilePath({
            filePath: bucketsPath.concat(fileName),
            valueByteLength: config.valueByteLength,
            timeRange: config.bucketTimeRange,
          });
        })
        .sort(ZektaTimeBucket.sortFnc);
    } catch (error: unknown) {
      if ((error as { code?: string }).code === 'ENOENT') {
        buckets = [];
      } else {
        throw error;
      }
    }

    // 3) cleanup leftover temp files from interrupted flushes
    await cleanupBucketTempFiles(dirPath);

    return new ZektaTimeSeries({
      ...config,
      bucketsPath,
      buckets,
    });
  }

  readonly #bucketsPath: Path;
  readonly #valueByteLength: number;
  readonly #bucketTimeRange: number;
  readonly #buckets: ZektaTimeBucket[]; // sorted list of buckets

  #queue: Promise<unknown>;

  private constructor({
    bucketsPath,
    valueByteLength,
    bucketTimeRange,
    buckets,
  }: ZektaTimeSeriesOptions) {
    super();

    this.#bucketsPath = bucketsPath;
    this.#valueByteLength = valueByteLength;
    this.#bucketTimeRange = bucketTimeRange;
    this.#buckets = buckets;

    this.#queue = Promise.resolve();
  }

  #run<GReturn>(task: () => PromiseLike<GReturn> | GReturn): Promise<GReturn> {
    const queuedTask: Promise<GReturn> = this.#queue.then(task, task);
    this.#queue = queuedTask;
    return queuedTask;
  }

  /**
   * Returns the start time (`from`) of the bucket that contains the given time.
   */
  #getBucketStartTime(time: number): number {
    return Math.floor(time / this.#bucketTimeRange) * this.#bucketTimeRange;
  }

  /**
   * Throws if the time is not a finite number: non-finite times would corrupt
   * the sorted bucket list (bucket resolution happens before bucket validation).
   */
  #throwIfTimeIsInvalid(time: number): void {
    if (!Number.isFinite(time)) {
      throw new RangeError(`Invalid time: ${time}`);
    }
  }

  /**
   * Throws if the value length does not match the configured value byte length.
   */
  #throwIfValueLengthIsInvalid(value: Uint8Array): void {
    if (value.length !== this.#valueByteLength) {
      throw new Error(`Invalid value length: ${value.length}, expected: ${this.#valueByteLength}.`);
    }
  }

  /**
   * Returns the bucket that contains the given time.
   */
  #getBucket(time: number): ZektaTimeBucket {
    const bucketStartTime: number = this.#getBucketStartTime(time);

    const insertIndexInArray: number = binarySearch(
      this.#buckets.length,
      (indexInArray: number): number => {
        return this.#buckets[indexInArray].from - bucketStartTime;
      },
    );

    if (
      insertIndexInArray < this.#buckets.length &&
      this.#buckets[insertIndexInArray].from === bucketStartTime
    ) {
      return this.#buckets[insertIndexInArray];
    } else {
      const bucket: ZektaTimeBucket = new ZektaTimeBucket({
        bucketsPath: this.#bucketsPath,
        from: bucketStartTime,
        to: bucketStartTime + this.#bucketTimeRange,
        valueByteLength: this.#valueByteLength,
      });
      this.#buckets.splice(insertIndexInArray, 0, bucket);
      return bucket;
    }
  }

  /**
   * Returns the bucket indexes that contain the given time range.
   */
  #getTimeRangeBucketIndexesInArray({
    from,
    to /* included */,
  }: TimeSeriesTimeRange): TimeSeriesTimeRange {
    const fromBucketStartTime: number = this.#getBucketStartTime(from);
    const toBucketStartTime: number = this.#getBucketStartTime(to);

    return {
      from: binarySearch(this.#buckets.length, (indexInArray: number): number => {
        return this.#buckets[indexInArray].from - fromBucketStartTime;
      }),
      to: Math.min(
        this.#buckets.length,
        binarySearch(this.#buckets.length, (indexInArray: number): number => {
          return this.#buckets[indexInArray].from - toBucketStartTime;
        }) + 1,
      ) /* excluded */,
    };
  }

  /* OPERATIONS */

  /**
   * Adds one entry: "time" must be a finite number and "value" must be
   * exactly "valueByteLength" long, otherwise the call rejects and the
   * series is left untouched.
   */
  override push(time: number, value: Uint8Array): Promise<void> {
    return this.#run((): Promise<void> => {
      this.#throwIfTimeIsInvalid(time);
      this.#throwIfValueLengthIsInvalid(value);
      return this.#getBucket(time).push(time, value);
    });
  }

  /**
   * Adds many entries in one atomic operation: either all of them are
   * added, or none of them are. Entries may be unsorted and cover any time
   * range.
   */
  override insert(entries: readonly TimeSeriesEntry<Uint8Array>[]): Promise<void> {
    return this.#run((): Promise<void> | void => {
      if (entries.length === 0) {
        return;
      }

      /* validate everything first: a failing insert must not apply anything */
      for (let i: number = 0; i < entries.length; i += 1) {
        const { time, value } = entries[i];
        this.#throwIfTimeIsInvalid(time);
        this.#throwIfValueLengthIsInvalid(value);
      }

      return concurrentPromises(
        entries
          .toSorted(sortTimeSeriesEntries)
          .map(({ time, value }: TimeSeriesEntry<Uint8Array>): Promise<void> => {
            return this.#getBucket(time).push(time, value);
          }),
      );
    });
  }

  /**
   * Returns the entries within the requested time range, sorted by time
   * (ascending by default).
   */
  override select(
    options?: TimeSeriesSelectOptions,
  ): Promise<readonly TimeSeriesEntry<Uint8Array>[]> {
    return this.#run(async (): Promise<readonly TimeSeriesEntry<Uint8Array>[]> => {
      const { asc, from, to } = normalizeTimeSeriesSelectOptions(options);

      const { from: fromIndexInArray, to: toIndexInArray } = this.#getTimeRangeBucketIndexesInArray(
        { from, to },
      );

      const promises: Promise<readonly TimeSeriesEntry<Uint8Array>[]>[] = [];

      if (asc) {
        for (let i: number = fromIndexInArray; i < toIndexInArray; i++) {
          promises.push(this.#buckets[i].select({ asc, from, to }));
        }
      } else {
        for (let i: number = toIndexInArray - 1; i >= fromIndexInArray; i--) {
          promises.push(this.#buckets[i].select({ asc, from, to }));
        }
      }

      return handlePromiseAllSettledResult(await Promise.allSettled(promises)).flat();
    });
  }

  /**
   * Removes the entries within the requested time range. Without options,
   * removes every entry.
   */
  override delete(options?: TimeSeriesDeleteOptions): Promise<void> {
    return this.#run((): Promise<void> => {
      const { from, to } = normalizeTimeSeriesDeleteOptions(options);

      const { from: fromIndexInArray, to: toIndexInArray } = this.#getTimeRangeBucketIndexesInArray(
        { from, to },
      );

      const promises: Promise<void>[] = [];

      for (let i: number = fromIndexInArray; i < toIndexInArray; i++) {
        promises.push(this.#buckets[i].delete({ from, to }));
      }

      return concurrentPromises(promises);
    });
  }

  /**
   * Removes every entry of the series. The series stays usable afterwards.
   */
  override drop(): Promise<void> {
    return this.#run(async (): Promise<void> => {
      await concurrentPromises(
        this.#buckets.map((bucket: ZektaTimeBucket): Promise<void> => {
          return bucket.drop();
        }),
      );
    });
  }

  /* FLUSH */

  /**
   * Persists the pending changes to disk.
   *
   * Without options, only the pending data is persisted. With
   * "{ unload: true }", the series also releases every resource it keeps
   * alive: call it once you are done with the series.
   */
  override flush(options?: ZektaTimeBucketFlushOptions): Promise<void> {
    return this.#run((): Promise<void> => {
      // TODO: remove from "buckets" the empty buckets ?
      return concurrentPromises(
        this.#buckets.map((bucket: ZektaTimeBucket): Promise<void> => {
          return bucket.flush(options);
        }),
      );
    });
  }
}

/* FUNCTIONS */

async function concurrentPromises(promises: Iterable<PromiseLike<unknown>>): Promise<void> {
  handlePromiseAllSettledResult(await Promise.allSettled(promises));
}

/* INTERNAL */

const BUCKET_FILE_NAME_PATTERN: RegExp = /^-?\d+\.bucket$/;
