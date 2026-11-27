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
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { binarySearch } from '../helpers.private/binary-search/binary-search.ts';
import { ResizeableBuffer } from '../helpers.private/resizeable-buffer.ts';

/* TYPES */

export interface ZektaTimeBucketFromFilePathOptions extends Omit<
  ZektaTimeBucketOptions,
  'bucketsPath' | 'from' | 'to'
> {
  readonly filePath: PathInput;
  readonly timeRange: number;
}

export interface ZektaTimeBucketFlushOptions {
  readonly unload?: boolean;
}

interface RequireFlush {
  (): void;
}

/* CLASS */

export interface ZektaTimeBucketOptions {
  readonly bucketsPath: PathInput;
  readonly from: number;
  readonly to: number;
  readonly valueByteLength: number;
}

export class ZektaTimeBucket extends TimeSeries<Uint8Array> {
  /*
  TODO: optimizations:
  - if only push at the end => append to file instead of writing it all
  - if only delete at the end => trunc file instead of writing it all
   */
  static readonly #autoFlushTime: number = 1000;
  static readonly #autoUnloadTime: number = 5000;

  static fromFilePath({
    filePath,
    timeRange,
    ...options
  }: ZektaTimeBucketFromFilePathOptions): ZektaTimeBucket {
    const from: number = Number(Path.of(filePath).stemAndExt().stem);

    if (!Number.isSafeInteger(from)) {
      throw new Error(`Invalid from: ${from}`);
    }

    return new ZektaTimeBucket({
      ...options,
      bucketsPath: Path.of(filePath).dirname(),
      from,
      to: from + timeRange,
    });
  }

  static readonly sortFnc = (a: ZektaTimeBucket, b: ZektaTimeBucket): number => {
    return a.#from - b.#from;
  };

  readonly #path: Path;

  readonly #from: number;
  readonly #to: number;

  readonly #valueByteLength: number;
  readonly #entryByteLength: number; // computed

  #queue: Promise<any>;

  #data: ResizeableBuffer | undefined;

  #flushRequired: boolean;

  #autoFlushTimer: any;
  #autoUnloadTimer: any;

  constructor({ bucketsPath, from, to, valueByteLength }: ZektaTimeBucketOptions) {
    super();

    this.#path = Path.of(bucketsPath).concat(`${from}.bucket`);

    this.#from = from;
    this.#to = to;

    this.#valueByteLength = valueByteLength;
    this.#entryByteLength = timeByteLength + this.#valueByteLength;

    this.#queue = Promise.resolve();

    this.#flushRequired = false;
  }

  get from(): number {
    return this.#from;
  }

  get to(): number {
    return this.#to;
  }

  get valueByteLength(): number {
    return this.#valueByteLength;
  }

  isTimeInRange(time: number): boolean {
    return this.#from <= time && time < this.#to;
  }

  throwIfTimeOutOfRange(time: number): void {
    if (!this.isTimeInRange(time)) {
      throw new RangeError(`Time out-of-range: ${time}, expected: [${this.#from}, ${this.#to}[.`);
    }
  }

  #throwIfValueLengthIsInvalid(value: Uint8Array): void {
    if (value.length !== this.#valueByteLength) {
      throw new Error(`Invalid value length: ${value.length}, expected: ${this.#valueByteLength}.`);
    }
  }

  #run<GReturn>(task: () => PromiseLike<GReturn> | GReturn): Promise<GReturn> {
    return (this.#queue = this.#queue.then(task, task));
  }

  /* LOAD/SAVE DATA */

  #startAutoFlushTimer(): void {
    if (this.#autoFlushTimer !== undefined) {
      /* a flush is already scheduled: keep its original deadline, so that
      sustained activity cannot defer the flush indefinitely */
      return;
    }
    this.#autoFlushTimer = setTimeout((): void => {
      this.#autoFlushTimer = undefined;
      this.flush({ unload: false }).catch(reportError);
    }, ZektaTimeBucket.#autoFlushTime);
  }

  #stopAutoFlushTimer(): void {
    if (this.#autoFlushTimer !== undefined) {
      clearTimeout(this.#autoFlushTimer);
      this.#autoFlushTimer = undefined;
    }
  }

  #startAutoUnloadTimer(): void {
    this.#stopAutoUnloadTimer();
    this.#autoUnloadTimer = setTimeout((): void => {
      this.#autoUnloadTimer = undefined;
      this.flush({ unload: true }).catch(reportError);
    }, ZektaTimeBucket.#autoUnloadTime);
  }

  #stopAutoUnloadTimer(): void {
    if (this.#autoUnloadTimer !== undefined) {
      clearTimeout(this.#autoUnloadTimer);
      this.#autoUnloadTimer = undefined;
    }
  }

  async #loadData(): Promise<void> {
    if (this.#data === undefined) {
      let bytes: Uint8Array<ArrayBuffer>;
      try {
        bytes = await readFile(this.#path.toString());
      } catch (error: unknown) {
        if ((error as any).code === 'ENOENT') {
          this.#data = new ResizeableBuffer();
          return;
        } else {
          throw error;
        }
      }

      if (bytes.byteLength % this.#entryByteLength !== 0) {
        throw new Error(
          `Corrupted bucket file: byte length ${bytes.byteLength} is not a multiple of the entry byte length ${this.#entryByteLength}.`,
        );
      }

      this.#data = new ResizeableBuffer(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    }
  }

  #runDataOperation<GReturn>(
    task: (requireFlush: RequireFlush) => PromiseLike<GReturn> | GReturn,
  ): Promise<GReturn> {
    return this.#run(async (): Promise<GReturn> => {
      /* only the auto-unload timer is reset per operation: unloading an active
      bucket would cause reload storms, it must stay idle-based. The auto-flush
      deadline is intentionally NOT reset: it is set by the first pending change */
      this.#stopAutoUnloadTimer();

      try {
        await this.#loadData();
        return await task((): void => {
          this.#flushRequired = true;
        });
      } finally {
        this.#startAutoFlushTimer();
        this.#startAutoUnloadTimer();
      }
    });
  }

  /* READ/WRITE DATA */

  #readTime(entryByteOffset: number): number {
    return this.#data!.view.getFloat64(entryByteOffset, true);
  }

  #writeTime(entryByteOffset: number, time: number): void {
    this.#data!.view.setFloat64(entryByteOffset, time, true);
  }

  #readValue(entryByteOffset: number): Uint8Array {
    const valueByteOffset: number = entryByteOffset + timeByteLength;
    return this.#data!.bytes.slice(valueByteOffset, valueByteOffset + this.#valueByteLength);
  }

  #writeValue(entryByteOffset: number, value: Uint8Array): void {
    console.assert(value.length === this.#valueByteLength);
    this.#data!.bytes.set(value, entryByteOffset + timeByteLength);
  }

  #getInsertionByteOffset(time: number): number {
    console.assert(this.#data !== undefined);

    if (this.#data!.length === 0) {
      return 0;
    } else {
      const lastEntryByteOffset: number = this.#data!.length - this.#entryByteLength;

      if (time >= this.#readTime(lastEntryByteOffset) /* lastTime*/) {
        // insert at the end
        return this.#data!.length;
      } else if (time <= this.#readTime(0) /* firstTime */) {
        // insert at the beginning
        return 0;
      } else {
        return (
          binarySearch(this.#data!.length / this.#entryByteLength, (index: number): number => {
            return this.#readTime(index * this.#entryByteLength) - time;
          }) * this.#entryByteLength
        );
      }
    }
  }

  #getTimeRangeByteOffsets({ from, to /* included */ }: TimeSeriesTimeRange): TimeSeriesTimeRange {
    let fromEntryByteOffset: number = this.#getInsertionByteOffset(from);
    while (
      fromEntryByteOffset >= this.#entryByteLength &&
      from === this.#readTime(fromEntryByteOffset - this.#entryByteLength)
    ) {
      fromEntryByteOffset -= this.#entryByteLength;
    }

    let toEntryByteOffset: number = this.#getInsertionByteOffset(to);

    while (toEntryByteOffset < this.#data!.length && to === this.#readTime(toEntryByteOffset)) {
      toEntryByteOffset += this.#entryByteLength;
    }

    return {
      from: fromEntryByteOffset,
      to: toEntryByteOffset /* excluded */,
    };
  }

  #push(time: number, value: Uint8Array): number {
    console.assert(this.isTimeInRange(time));
    console.assert(this.#data !== undefined);

    const insertByteOffset: number = this.#getInsertionByteOffset(time);

    this.#data!.resize(this.#data!.length + this.#entryByteLength); // [f64, f64]
    this.#data!.bytes.copyWithin(
      insertByteOffset + this.#entryByteLength,
      insertByteOffset,
      this.#data!.length,
    );
    this.#writeTime(insertByteOffset, time);
    this.#writeValue(insertByteOffset, value);

    return insertByteOffset;
  }

  /* OPERATIONS */

  override push(time: number, value: Uint8Array): Promise<void> {
    return this.#runDataOperation(async (requireFlush: RequireFlush): Promise<void> => {
      this.throwIfTimeOutOfRange(time);
      this.#throwIfValueLengthIsInvalid(value);
      this.#push(time, value);
      requireFlush();
    });
  }

  override insert(entries: readonly TimeSeriesEntry<Uint8Array>[]): Promise<void> {
    return this.#runDataOperation((requireFlush: RequireFlush): void => {
      if (entries.length === 0) {
        return;
      }

      const sortedEntries: readonly TimeSeriesEntry<Uint8Array>[] = entries.toSorted(
        sortTimeSeriesEntries,
      );

      /* validate everything first: a failing insert must not leave any trace */
      for (let i: number = 0; i < sortedEntries.length; i += 1) {
        const { time, value } = sortedEntries[i];
        this.throwIfTimeOutOfRange(time);
        this.#throwIfValueLengthIsInvalid(value);
      }

      for (let i: number = 0; i < sortedEntries.length; i += 1) {
        const { time, value } = sortedEntries[i];
        this.#push(time, value);
      }

      requireFlush();
    });
  }

  override async select(
    options?: TimeSeriesSelectOptions,
  ): Promise<readonly TimeSeriesEntry<Uint8Array>[]> {
    const { asc, from, to } = normalizeTimeSeriesSelectOptions(options);

    if (from >= this.#to || to < this.#from) {
      // out-of-range
      return [];
    }

    return this.#runDataOperation((): readonly TimeSeriesEntry<Uint8Array>[] => {
      const { from: fromEntryByteOffset, to: toEntryByteOffset } = this.#getTimeRangeByteOffsets({
        from,
        to,
      });

      const entries: TimeSeriesEntry<Uint8Array>[] = new Array(
        (toEntryByteOffset - fromEntryByteOffset) / this.#entryByteLength,
      );

      if (asc) {
        for (
          let entryIndex: number = 0, entryByteOffset: number = fromEntryByteOffset;
          entryIndex < entries.length;
          entryIndex += 1, entryByteOffset += this.#entryByteLength
        ) {
          entries[entryIndex] = {
            time: this.#readTime(entryByteOffset),
            value: this.#readValue(entryByteOffset),
          };
        }
      } else {
        for (
          let entryIndex: number = 0,
            entryByteOffset: number = toEntryByteOffset - this.#entryByteLength;
          entryIndex < entries.length;
          entryIndex += 1, entryByteOffset -= this.#entryByteLength
        ) {
          entries[entryIndex] = {
            time: this.#readTime(entryByteOffset),
            value: this.#readValue(entryByteOffset),
          };
        }
      }

      return entries;
    });
  }

  override async delete(options?: TimeSeriesDeleteOptions): Promise<void> {
    const { from, to } = normalizeTimeSeriesDeleteOptions(options);

    if (from >= this.#to || to < this.#from) {
      // out-of-range
      return;
    }

    return this.#runDataOperation((requireFlush: RequireFlush): void => {
      const { from: fromEntryByteOffset, to: toEntryByteOffset } = this.#getTimeRangeByteOffsets({
        from,
        to,
      });

      if (fromEntryByteOffset === toEntryByteOffset) {
        return;
      }

      this.#data!.bytes.copyWithin(fromEntryByteOffset, toEntryByteOffset, this.#data!.length);
      this.#data!.resize(this.#data!.length - (toEntryByteOffset - fromEntryByteOffset));

      requireFlush();
    });
  }

  override drop(): Promise<void> {
    return this.#runDataOperation((requireFlush: RequireFlush): void => {
      if (this.#data!.length === 0) {
        return;
      }

      this.#data!.resize(0);
      requireFlush();
    });
  }

  /* FLUSH */

  override flush({ unload = false }: ZektaTimeBucketFlushOptions = {}): Promise<void> {
    return this.#run(async (): Promise<void> => {
      if (this.#flushRequired) {
        console.assert(this.#data !== undefined);

        if (this.#data!.length === 0) {
          /* no data: the bucket file must not exist, nothing else to do */
          await rm(this.#path.toString(), {
            force: true,
          });
        } else {
          const bucketsDirPath: Path = this.#path.dirname();
          /* the temp file lives in the parent directory: a leftover temp inside
          the buckets directory would break "ZektaTimeSeries.open" (it parses every
          file name as "<from>.bucket") */
          const tempFilePath: Path = bucketsDirPath.dirname().concat(
            `.zekta-bucket-${randomUUID()}.tmp`,
          );

          await mkdir(bucketsDirPath.toString(), {
            recursive: true,
          });

          try {
            /* write the new content aside, then make it visible atomically */
            await writeFile(
              tempFilePath.toString(),
              this.#data!.bytes.subarray(0, this.#data!.length),
              { flush: true },
            );
            await rename(tempFilePath.toString(), this.#path.toString());
          } catch (error: unknown) {
            await rm(tempFilePath.toString(), { force: true }).catch((): void => {
              /* best effort cleanup, the original error matters more */
            });
            throw error;
          }
        }

        this.#flushRequired = false;
      }

      /* a completed flush makes the scheduled auto-flush redundant: stopping it
      releases the timer while keeping the deadline semantics. On a write failure
      nothing is stopped so that the next timer tick can retry */
      this.#stopAutoFlushTimer();

      if (unload) {
        /* releasing the bucket is the "done" signal: the auto timers must not
        keep anything alive after it */
        this.#stopAutoUnloadTimer();
        this.#data = undefined;
      }
    });
  }
}

/* INTERNAL */

const timeByteLength: number = 8; // float64

function reportError(error: unknown): void {
  (globalThis.reportError ?? console.error)(error);
}
