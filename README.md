[![npm (scoped)](https://img.shields.io/npm/v/@thingmate/zekta-time-series.svg)](https://www.npmjs.com/package/@thingmate/zekta-time-series)
![npm](https://img.shields.io/npm/dm/@thingmate/zekta-time-series.svg)
![NPM](https://img.shields.io/npm/l/@thingmate/zekta-time-series.svg)
![npm type definitions](https://img.shields.io/npm/types/@thingmate/zekta-time-series.svg)
![AI generation](https://img.shields.io/badge/AI_generation-medium-yellow)

<picture>
  <source height="64" media="(prefers-color-scheme: dark)" srcset="https://github.com/thingmate/website/blob/main/assets/logo/png/logo-large-dark.png?raw=true">
  <source height="64" media="(prefers-color-scheme: light)" srcset="https://github.com/thingmate/website/blob/main/assets/logo/png/logo-large-light.png?raw=true">
  <img height="64" alt="Shows a black logo in light color mode and a white one in dark color mode." src="https://github.com/thingmate/website/blob/main/assets/logo/png/logo-large-light.png?raw=true">
</picture>

## @thingmate/zekta-time-series

File-system backed time series: fixed-length values stored in time-bucketed files, with bytes, number and text specializations.

## 📦 Installation

```shell
yarn add @thingmate/zekta-time-series
# or
npm install @thingmate/zekta-time-series --save
```

> [!NOTE]
> Requires Node.js >= 24

## 📜 Documentation

This library implements the abstract `TimeSeries` class from
[`@thingmate/time-series`](https://www.npmjs.com/package/@thingmate/time-series) on top of the
Node.js file system: values associated with Unix timestamps (in seconds), persisted in a directory
of your choice. Entries are always kept sorted by time, and every time range accepted by `select`
and `delete` is inclusive on both ends.

It ships four classes, sharing the same operations (`push`, `insert`, `select`, `delete`, `drop`,
`flush`) and the same open-time options:

| Class                   | Value type                  | Storage                                           |
| ----------------------- | --------------------------- | ------------------------------------------------- |
| `ZektaTimeSeries`       | `Uint8Array` (fixed length) | time-bucketed binary files                        |
| `ZektaBytesTimeSeries`  | `Uint8Array` (any length)   | content-addressed files, deduplicated by sha256   |
| `ZektaNumberTimeSeries` | `number`                    | fixed-length little-endian numbers (`u8` … `f64`) |
| `ZektaTextTimeSeries`   | `string`                    | UTF-8 stored through `ZektaBytesTimeSeries`       |

### ZektaTimeSeries

A time series of fixed-length byte-array values (`valueByteLength`), split across bucket files: each
bucket covers a fixed time range (`bucketTimeRange`, in seconds) and holds all its entries sorted by
time.

```ts
declare class ZektaTimeSeries extends TimeSeries<Uint8Array> {
  static open(options: OpenZektaTimeSeriesOptions): Promise<ZektaTimeSeries>;

  push(time: number, value: Uint8Array): Promise<void>;
  insert(entries: readonly TimeSeriesEntry<Uint8Array>[]): Promise<void>;
  select(options?: TimeSeriesSelectOptions): Promise<readonly TimeSeriesEntry<Uint8Array>[]>;
  delete(options?: TimeSeriesDeleteOptions): Promise<void>;
  drop(): Promise<void>;
  flush(options?: { unload?: boolean }): Promise<void>;
}
```

**Example:** write and read entries

```ts
import { ZektaTimeSeries } from '@thingmate/zekta-time-series';

const timeSeries: ZektaTimeSeries = await ZektaTimeSeries.open({
  dirPath: './sensor-data',
  valueByteLength: 4, // every value is exactly 4 bytes
});

await timeSeries.push(1700000000, new Uint8Array([21, 0, 0, 0])); // 2023-11-14T22:13:20Z
await timeSeries.insert([
  { time: 1700000060, value: new Uint8Array([22, 0, 0, 0]) },
  { time: 1700000120, value: new Uint8Array([23, 0, 0, 0]) },
]);

await timeSeries.select(); // every entry, sorted by time (ascending)
await timeSeries.select({ from: 1700000000, asc: false }); // newest entries first
await timeSeries.select({ from: 1700000000, to: 1700000060 }); // both bounds are included

await timeSeries.delete({ from: 1700000000, to: 1700000060 });
await timeSeries.drop(); // removes every entry, the series stays usable

await timeSeries.flush({ unload: true }); // persists and releases every resource
```

`select` and `delete` accept a partial time range (`from`, `to`) and, for `select`, an `asc` order
flag; missing bounds are unbounded, so an empty call covers every entry.

> [!NOTE]
> The shared `TimeSeries` operations and options are documented in
> [`@thingmate/time-series`](https://www.npmjs.com/package/@thingmate/time-series).

#### Open options

| Option            | Default when creating | Description                                                                                                   |
| ----------------- | --------------------- | ------------------------------------------------------------------------------------------------------------- |
| `dirPath`         | — (required)          | Directory holding the series: `zekta.config.json` and the `buckets/` sub-directory. Created with the series.  |
| `valueByteLength` | required              | Byte length of every stored value. Persisted in the configuration file: re-opening with another value throws. |
| `bucketTimeRange` | `512`                 | Width, in seconds, of each bucket file. Persisted in the configuration file too.                              |
| `create`          | `true`                | Creates the series when the configuration file is missing. When `false`, opening a missing series throws.     |

### ZektaBytesTimeSeries

A time series of byte-array values of any length. Each value is stored once, in a file named after
its sha256 hash, and the series only references it: identical values share the same storage.

`delete` leaves the storage of removed values in place (it may be shared with the remaining
entries), while `drop` removes it entirely.

> [!TIP]
> `compact()` removes the files no longer referenced by any entry, reclaiming the storage of
> deleted values. It reads every entry of the series: call it after deletions, when you want to
> reclaim their storage.

```ts
import { ZektaBytesTimeSeries } from '@thingmate/zekta-time-series';

const timeSeries: ZektaBytesTimeSeries = await ZektaBytesTimeSeries.open({
  dirPath: './snapshots',
});

await timeSeries.push(1700000000, new Uint8Array([1, 2, 3]));

await timeSeries.delete({ from: 1700000000 });
await timeSeries.compact(); // the value is unreferenced: its file is removed
```

### ZektaNumberTimeSeries

A time series of numbers, stored with the fixed byte length of the given `type`.

> [!WARNING]
> Values are never validated: each type stores whatever it is given, with the underlying
> `DataView` setter semantics (`u8` … `i32` take values modulo the type range, `f16`/`f32` round
> to the type precision, `f64` stores every JavaScript number losslessly). Passing values that
> fit the type is the caller's responsibility.
>
> The `type` is not persisted with the series: re-opening with a different type of the same byte
> length (`u8` as `i8`, `u16` as `i16`, `f32` as `i32`, …) succeeds and silently reinterprets the
> stored values (a `u8` 255 reads back -1 as `i8`) — always re-open with the original type.

```ts
import { ZektaNumberTimeSeries } from '@thingmate/zekta-time-series';

const temperatures: ZektaNumberTimeSeries = await ZektaNumberTimeSeries.open({
  dirPath: './temperatures',
  type: 'f32', // every number is stored on 4 bytes
});

await temperatures.push(1700000000, 21.5);

await temperatures.select(); // [{ time: 1700000000, value: 21.5 }]
```

### ZektaTextTimeSeries

A time series of text values, stored as UTF-8 through the content-addressed
`ZektaBytesTimeSeries`. Any well-formed string round-trips losslessly.

> [!WARNING]
> Strings containing lone surrogates are silently stored with U+FFFD replacement characters in
> their place (`TextEncoder` semantics): passing well-formed strings is the caller's
> responsibility.

```ts
import { ZektaTextTimeSeries } from '@thingmate/zekta-time-series';

const logs: ZektaTextTimeSeries = await ZektaTextTimeSeries.open({
  dirPath: './logs',
});

await logs.push(1700000000, 'system started');

await logs.select(); // [{ time: 1700000000, value: 'system started' }]
```

### On-disk layout

```text
<dirPath>/
├── zekta.config.json        # { version: 1, valueByteLength, bucketTimeRange }
├── buckets/
│   ├── 0.bucket             # entries with times in [0, 512[
│   ├── 512.bucket           # entries with times in [512, 1024[
│   └── ...
└── files/                   # only for bytes and text series
    └── 9f86d081884c7d65...  # one file per stored value, named after its sha256 hash
```

Each bucket file is a sequence of entries kept sorted by time: every entry is its time (8-byte
little-endian float64) followed by its value (`valueByteLength` bytes).

### Persistence and crash safety

Writes are applied in memory first and persisted to disk automatically (~1s after the first pending
change), or immediately through `flush()`. Buckets left idle for ~5s release their in-memory copy:
the next operation reloads it from disk.

> [!TIP]
> `TimeSeries` implements `AsyncDisposable`: `await using` flushes the pending changes when
> leaving the scope.

```ts
{
  await using timeSeries: ZektaTextTimeSeries = await ZektaTextTimeSeries.open({
    dirPath: './logs',
  });

  await timeSeries.push(1700000000, 'system started');
  // `flush` is called when leaving this scope
}
```

Bucket files are written atomically (temp file + rename) whenever their content changes mid-file;
pure appends and truncations are done in place, and a torn tail left by an interrupted append is
repaired (trimmed) on the next load. A failed persistence never loses the in-memory data: the next
flush retries. Leftover temp files from interrupted flushes are cleaned up when the series is
opened.

### Validation contract

- `push` and `insert` reject non-finite times (`RangeError`) and values whose length differs from
  `valueByteLength` (`Error`).
- `insert` is atomic: every entry is validated first, so a failing batch leaves the series
  untouched.
- Times are Unix timestamps in seconds; `select` and `delete` time ranges are inclusive on both
  ends.

### Benchmarks

The repository ships a benchmark (`src/zekta-time-series.bench.ts`) comparing `ZektaTimeSeries`
with `node:sqlite` on the three typical time-series workloads. The setup is kept symmetric: both
sides persist to a real file and pay their storage creation and write durability point inside the
measured section (`flush()` versus `COMMIT`), and `node:sqlite` runs with its standard
fast-durable configuration (`journal_mode = WAL`, `synchronous = NORMAL`, prepared statements,
every insert grouped in a single transaction — its best realistic bulk-write configuration). Each
measured operation handles 1000 entries of 16 bytes.

Mean time per operation, averaged over three runs (lower is better), Node.js v26 on an Intel
Core i7-8750H:

| Workload                                    | ZektaTimeSeries | node:sqlite | Ratio |
| ------------------------------------------- | --------------- | ----------- | ----- |
| Ingestion: 1000 sequential `push` + `flush` | ~6.5 ms         | ~16 ms      | ~2.4× |
| Backfill: one 1000-entry `insert` + `flush` | ~6.2 ms         | ~15 ms      | ~2.4× |
| Range read: `select` of 1000 entries        | ~0.12 ms        | ~0.97 ms    | ~7.8× |

Benchmarks are indicative and machine-dependent: re-run them with `yarn fb:bench
--reporter=verbose`.
