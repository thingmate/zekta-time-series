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
import { ZektaTimeBucket, type ZektaTimeBucketFlushOptions } from './bucket/zekta-time-bucket.ts';
import { ZektaTimeSeriesConfigV1Schema } from './config/v1/zekta-time-series-config-v1-schema.ts';
import type { ZektaTimeSeriesConfigV1 } from './config/v1/zekta-time-series-config-v1.ts';
import { binarySearch } from './helpers.private/binary-search/binary-search.ts';
import { handlePromiseAllSettledResult } from './helpers.private/handle-promise-all-settled-result.ts';

/* CONFIG */

/* OPEN */

export interface OpenZektaTimeSeriesOptions
  extends
    Partial<Pick<ZektaTimeSeriesConfigV1, 'valueByteLength' | 'bucketTimeRange'>>,
    Omit<ZektaTimeSeriesConfigV1, 'version' | 'valueByteLength' | 'bucketTimeRange'> {
  readonly dirPath: PathInput;
  readonly create?: boolean;
}

interface ZektaTimeSeriesOptions {
  readonly dirPath: PathInput;
  readonly valueByteLength: number;
  readonly bucketTimeRange: number;
  readonly bucketsPath: Path;
  readonly buckets: ZektaTimeBucket[];
}

/* CLASS */

export class ZektaTimeSeries extends TimeSeries<Uint8Array> {
  static async open({
    dirPath,
    valueByteLength,
    bucketTimeRange,
    create = true,
  }: OpenZektaTimeSeriesOptions): Promise<ZektaTimeSeries> {
    dirPath = Path.of(dirPath);

    // 1) load config file
    const configPath: Path = dirPath.concat('zekta.config.json');
    let config: ZektaTimeSeriesConfigV1;

    try {
      config = ZektaTimeSeriesConfigV1Schema.parse(
        JSON.parse(await readFile(configPath.toString(), { encoding: 'utf8' })),
      );

      if (valueByteLength === undefined) {
        valueByteLength = config.valueByteLength;
      } else if (config.valueByteLength !== valueByteLength) {
        throw new Error(
          `Incompatible valueByteLength: ${config.valueByteLength} !== ${valueByteLength}`,
        );
      }

      if (bucketTimeRange === undefined) {
        bucketTimeRange = config.bucketTimeRange;
      } else if (config.bucketTimeRange !== bucketTimeRange) {
        throw new Error(
          `Incompatible bucketTimeRange: ${config.bucketTimeRange} !== ${bucketTimeRange}`,
        );
      }
    } catch (error: unknown) {
      if ((error as any).code === 'ENOENT' && create) {
        if (valueByteLength === undefined) {
          throw new Error('Missing valueByteLength, while trying to create a new time series.');
        }

        bucketTimeRange ??= 512;

        config = {
          version: 1,
          valueByteLength,
          bucketTimeRange,
        };
        await mkdir(configPath.dirname().toString(), { recursive: true });
        await writeFile(configPath.toString(), JSON.stringify(config), { encoding: 'utf8' });
      } else {
        throw error;
      }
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
            valueByteLength,
            timeRange: bucketTimeRange,
          });
        })
        .sort(ZektaTimeBucket.sortFnc);
    } catch (error: unknown) {
      if ((error as any).code === 'ENOENT') {
        buckets = [];
      } else {
        throw error;
      }
    }

    return new ZektaTimeSeries({
      ...config,
      dirPath,
      bucketsPath,
      buckets,
    });
  }

  readonly #bucketsPath: Path;
  readonly #valueByteLength: number;
  readonly #bucketTimeRange: number;
  readonly #buckets: ZektaTimeBucket[]; // sorted list of buckets

  #queue: Promise<any>;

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
    return (this.#queue = this.#queue.then(task, task));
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

  override push(time: number, value: Uint8Array): Promise<void> {
    return this.#run((): Promise<void> => {
      this.#throwIfTimeIsInvalid(time);
      this.#throwIfValueLengthIsInvalid(value);
      return this.#getBucket(time).push(time, value);
    });
  }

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

// async function concurrently<GArguments extends unknown[]>(
//   promiseFactories: Iterable<(...args: GArguments) => PromiseLike<any> | any>,
//   ...args: GArguments
// ): Promise<void> {
//   return concurrentPromises(
//     Array.from(promiseFactories, (factory: (...args: GArguments) => PromiseLike<any> | any) => {
//       return Promise.try(factory, ...args);
//     }),
//   );
// }

async function concurrentPromises(promises: Iterable<PromiseLike<any>>): Promise<void> {
  handlePromiseAllSettledResult(await Promise.allSettled(promises));
}

/* INTERNAL */

const BUCKET_FILE_NAME_PATTERN: RegExp = /^-?\d+\.bucket$/;
