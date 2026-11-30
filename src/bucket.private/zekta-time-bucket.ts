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
import { mkdir, open, readFile, rm, truncate, type FileHandle } from 'node:fs/promises';
import { binarySearch } from '../helpers.private/binary-search/binary-search.ts';
import { ResizeableBuffer } from '../helpers.private/resizeable-buffer.ts';
import { safeWriteFile } from '../helpers.private/safe-write-file/safe-write-file.ts';
import { createBucketTempFileName } from './helpers.private/temp-files/temp-files.ts';

/* TYPES */

export interface ZektaTimeBucketFromFilePathOptions extends Omit<
  ZektaTimeBucketOptions,
  'bucketsPath' | 'from' | 'to'
> {
  readonly filePath: PathInput;
  readonly timeRange: number;
}

export interface ZektaTimeBucketFlushOptions {
  /**
   * When true, releases the in-memory data and stops the background timers:
   * an explicit flush with "unload" is the signal that the bucket will not
   * be used anymore.
   */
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

/**
 * One persisted chunk of a "ZektaTimeSeries", covering a fixed time range
 * and holding all its entries sorted by time in a single file.
 *
 * Changes are applied in memory and persisted to disk automatically, or
 * immediately through "flush()". A failed persistence never loses the
 * in-memory data: the next flush retries. Data written by an interrupted
 * persistence is trimmed on the next load.
 */
export class ZektaTimeBucket extends TimeSeries<Uint8Array> {
  static readonly #autoFlushTime: number = 1000;
  static readonly #autoUnloadTime: number = 5000;

  /**
   * Creates the bucket corresponding to a bucket file path. Its name must be
   * the canonical decimal form of the bucket start time, aligned on
   * "timeRange"; otherwise the call throws (it indicates a corruption or a
   * configuration change).
   */
  static fromFilePath({
    filePath,
    timeRange,
    ...options
  }: ZektaTimeBucketFromFilePathOptions): ZektaTimeBucket {
    const stem: string = Path.of(filePath).stemAndExt().stem;
    const from: number = Number(stem);

    if (!Number.isSafeInteger(from)) {
      throw new Error(`Invalid from: ${from}`);
    }

    if (stem !== from.toString()) {
      /* non-canonical names (leading zeros, "-0", ...) would allow several
      files to resolve to the same bucket start time */
      throw new Error(`Invalid bucket file name: "${stem}", expected: "${from}".`);
    }

    if (from % timeRange !== 0) {
      throw new Error(
        `Misaligned bucket start time: ${from} is not a multiple of the bucket time range ${timeRange}.`,
      );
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

  #queue: Promise<unknown>;

  #data: ResizeableBuffer | undefined;

  #flushRequired: boolean;

  #persistedByteLength: number; // what the file on disk currently contains

  #consistentPrefixByteLength: number; // memory prefix byte-identical to the file prefix

  #autoFlushTimer: ReturnType<typeof setTimeout> | undefined;
  #autoUnloadTimer: ReturnType<typeof setTimeout> | undefined;

  constructor({ bucketsPath, from, to, valueByteLength }: ZektaTimeBucketOptions) {
    super();

    this.#path = Path.of(bucketsPath).concat(`${from}.bucket`);

    this.#from = from;
    this.#to = to;

    this.#valueByteLength = valueByteLength;
    this.#entryByteLength = timeByteLength + this.#valueByteLength;

    this.#queue = Promise.resolve();

    this.#flushRequired = false;

    this.#persistedByteLength = 0;
    this.#consistentPrefixByteLength = 0;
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
    const queuedTask: Promise<GReturn> = this.#queue.then(task, task);
    this.#queue = queuedTask;
    return queuedTask;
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
          this.#persistedByteLength = 0;
          this.#consistentPrefixByteLength = 0;
          return;
        } else {
          throw error;
        }
      }

      let dataByteLength: number = bytes.byteLength;
      if (bytes.byteLength % this.#entryByteLength !== 0) {
        /* an interrupted in-place write (append) can leave a torn tail: keep the
        complete entries and trim the tail on disk. The repair is idempotent, a
        crash during the repair is redone on the next load */
        dataByteLength = bytes.byteLength - (bytes.byteLength % this.#entryByteLength);
        await truncate(this.#path.toString(), dataByteLength);
      }

      this.#data = new ResizeableBuffer(bytes.buffer, bytes.byteOffset, dataByteLength);
      this.#persistedByteLength = dataByteLength;
      this.#consistentPrefixByteLength = dataByteLength;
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
        /* the auto-flush timer is only armed by changes still pending: a
        read-only operation must not schedule a useless flush, nor keep the
        event loop alive for nothing */
        if (this.#flushRequired) {
          this.#startAutoFlushTimer();
        }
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

  /* OPERATIONS */

  /**
   * Adds one entry: "time" must fall within the bucket time range and
   * "value" must be exactly "valueByteLength" long, otherwise the call
   * rejects and the bucket is left untouched.
   */
  override push(time: number, value: Uint8Array): Promise<void> {
    return this.#runDataOperation(async (requireFlush: RequireFlush): Promise<void> => {
      this.throwIfTimeOutOfRange(time);
      this.#throwIfValueLengthIsInvalid(value);

      const insertByteOffset: number = this.#getInsertionByteOffset(time);
      /* bytes before the insertion point keep their content: the consistent
      prefix cannot extend beyond it */
      this.#consistentPrefixByteLength = Math.min(
        this.#consistentPrefixByteLength,
        insertByteOffset,
      );

      this.#data!.resize(this.#data!.length + this.#entryByteLength); // [f64, f64]
      this.#data!.bytes.copyWithin(
        insertByteOffset + this.#entryByteLength,
        insertByteOffset,
        this.#data!.length,
      );
      this.#writeTime(insertByteOffset, time);
      this.#writeValue(insertByteOffset, value);

      requireFlush();
    });
  }

  /**
   * Adds many entries in one atomic operation: either all of them are
   * added, or none of them are. Entries may be unsorted; entries sharing a
   * time keep their relative order, after the existing ones.
   */
  override insert(entries: readonly TimeSeriesEntry<Uint8Array>[]): Promise<void> {
    return this.#runDataOperation((requireFlush: RequireFlush): void => {
      if (entries.length === 0) {
        return;
      }

      const sortedEntries: readonly TimeSeriesEntry<Uint8Array>[] =
        entries.toSorted(sortTimeSeriesEntries);

      /* validate everything first: a failing insert must not leave any trace */
      for (let i: number = 0; i < sortedEntries.length; i += 1) {
        const { time, value } = sortedEntries[i];
        this.throwIfTimeOutOfRange(time);
        this.#throwIfValueLengthIsInvalid(value);
      }

      /* merge the sorted entries in a single pass: existing entries are
      displaced at most once via block copies and inserted entries are written
      once (O(n + k)) instead of one tail shift per entry (O(k · n)) */
      const oldByteLength: number = this.#data!.length;
      const insertedByteLength: number = sortedEntries.length * this.#entryByteLength;

      /* byte offset (in the old layout) where each inserted entry lands: the
      existing entries with a time <= the inserted time stay before it (existing
      entries win on equal times) */
      const insertByteOffsets: number[] = new Array(sortedEntries.length);

      const oldEntryCount: number = oldByteLength / this.#entryByteLength;

      if (
        oldEntryCount === 0 ||
        sortedEntries[0].time >=
          this.#readTime(oldByteLength - this.#entryByteLength) /* lastTime */
      ) {
        /* fast path: every inserted entry lands after all the existing ones */
        insertByteOffsets.fill(oldByteLength);
      } else {
        /* the insert positions are monotonically increasing: they are located by
        galloping forward from the previous one (logarithmic when insertions are
        far apart, near-constant when they are adjacent) */
        let oldCursor: number = 0;
        for (let i: number = 0; i < sortedEntries.length; i += 1) {
          const { time } = sortedEntries[i];

          /* gallop forward until an existing entry with a greater time is found */
          let probeStep: number = 1;
          let probeIndex: number = oldCursor;
          while (
            probeIndex < oldEntryCount &&
            this.#readTime(probeIndex * this.#entryByteLength) <= time
          ) {
            probeIndex += probeStep;
            probeStep *= 2;
          }

          /* the insert position lies between the last two probes: refine it with
          a binary search */
          let low: number = Math.max(oldCursor, probeIndex - (probeStep >> 1));
          let high: number = Math.min(probeIndex, oldEntryCount);
          while (low < high) {
            const mid: number = (low + high) >>> 1;
            if (this.#readTime(mid * this.#entryByteLength) <= time) {
              low = mid + 1;
            } else {
              high = mid;
            }
          }

          oldCursor = low;
          insertByteOffsets[i] = low * this.#entryByteLength;
        }

        /* the earliest displaced byte: everything before it is untouched */
        this.#consistentPrefixByteLength = Math.min(
          this.#consistentPrefixByteLength,
          insertByteOffsets[0],
        );
      }

      this.#data!.resize(oldByteLength + insertedByteLength);

      /* move the existing segments located between consecutive insert positions,
      from the last one to the first one: segment i (the existing entries between
      the insert positions i-1 and i) is shifted by i entries */
      let segmentEnd: number = oldByteLength;
      for (let i: number = sortedEntries.length; i >= 1; i -= 1) {
        const segmentStart: number = insertByteOffsets[i - 1];
        if (segmentEnd > segmentStart) {
          this.#data!.bytes.copyWithin(
            segmentStart + i * this.#entryByteLength,
            segmentStart,
            segmentEnd,
          );
        }
        segmentEnd = segmentStart;
      }

      for (let i: number = 0; i < sortedEntries.length; i += 1) {
        const { time, value } = sortedEntries[i];
        const entryByteOffset: number = insertByteOffsets[i] + i * this.#entryByteLength;
        this.#writeTime(entryByteOffset, time);
        this.#writeValue(entryByteOffset, value);
      }

      requireFlush();
    });
  }

  /**
   * Returns the entries within the requested time range, sorted by time
   * (ascending by default).
   */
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

  /**
   * Removes the entries within the requested time range. Without options,
   * removes every entry.
   */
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

      /* bytes before the deleted range keep their content */
      this.#consistentPrefixByteLength = Math.min(
        this.#consistentPrefixByteLength,
        fromEntryByteOffset,
      );

      this.#data!.bytes.copyWithin(fromEntryByteOffset, toEntryByteOffset, this.#data!.length);
      this.#data!.resize(this.#data!.length - (toEntryByteOffset - fromEntryByteOffset));

      requireFlush();
    });
  }

  /**
   * Removes every entry of the bucket. The bucket stays usable afterwards.
   */
  override drop(): Promise<void> {
    return this.#runDataOperation((requireFlush: RequireFlush): void => {
      if (this.#data!.length === 0) {
        return;
      }

      this.#data!.resize(0);
      this.#consistentPrefixByteLength = 0;
      requireFlush();
    });
  }

  /* FLUSH */

  /**
   * Persists the pending changes to disk.
   *
   * Without options, only the pending data is persisted. With
   * "{ unload: true }", the bucket also releases every resource it keeps
   * alive: call it once you are done with the bucket.
   */
  override flush({ unload = false }: ZektaTimeBucketFlushOptions = {}): Promise<void> {
    return this.#run(async (): Promise<void> => {
      if (this.#flushRequired) {
        console.assert(this.#data !== undefined);

        if (this.#data!.length === 0) {
          /* no data: the bucket file must not exist, nothing else to do */
          await rm(this.#path.toString(), {
            force: true,
          });
          this.#persistedByteLength = 0;
          this.#consistentPrefixByteLength = 0;
        } else if (
          this.#persistedByteLength > 0 &&
          this.#consistentPrefixByteLength === this.#persistedByteLength &&
          this.#data!.length > this.#persistedByteLength
        ) {
          /* the file ends exactly where the identical prefix does: only the
          tail is new, append it in place. An interruption leaves a torn tail,
          repaired (trimmed) on the next load */
          const fileHandle: FileHandle = await open(this.#path.toString(), 'r+');
          try {
            await fileHandle.write(
              this.#data!.bytes.subarray(this.#persistedByteLength, this.#data!.length),
              0,
              this.#data!.length - this.#persistedByteLength,
              this.#persistedByteLength,
            );
            await fileHandle.sync();
          } finally {
            await fileHandle.close();
          }
          this.#persistedByteLength = this.#data!.length;
          this.#consistentPrefixByteLength = this.#data!.length;
        } else if (
          this.#consistentPrefixByteLength === this.#data!.length &&
          this.#persistedByteLength > this.#data!.length
        ) {
          /* the memory is a strict prefix of the file: shrink the file in place */
          const fileHandle: FileHandle = await open(this.#path.toString(), 'r+');
          try {
            await fileHandle.truncate(this.#data!.length);
            await fileHandle.sync();
          } finally {
            await fileHandle.close();
          }
          this.#persistedByteLength = this.#data!.length;
        } else {
          /* creation (persisted length of 0), a mid-file change or a mix of
          both: rewrite the whole content aside, then make it visible atomically */
          const bucketsDirPath: Path = this.#path.dirname();
          /* the temp file lives in the parent directory: a leftover temp inside
          the buckets directory would break "ZektaTimeSeries.open" (it parses every
          file name as "<from>.bucket") */
          const tempFilePath: Path = bucketsDirPath.dirname().concat(createBucketTempFileName());

          await mkdir(bucketsDirPath.toString(), {
            recursive: true,
          });
          await safeWriteFile(
            this.#path,
            tempFilePath,
            this.#data!.bytes.subarray(0, this.#data!.length),
          );

          this.#persistedByteLength = this.#data!.length;
          this.#consistentPrefixByteLength = this.#data!.length;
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
