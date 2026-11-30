# @thingmate/zekta-time-series

## 1.0.0 (2026-11-30)

### Major Changes

- First stable release of the file-system backed time series library. ([#1](https://github.com/thingmate/zekta-time-series/pull/1))
  
  - Added `compact()` on the bytes and text series: it removes the stored files no longer
    referenced by any entry, reclaiming the storage of deleted values.
  - Persistence is now crash-safe: bucket files are written atomically, pure appends and
    truncations happen in place, and torn tails left by an interrupted write are repaired on the
    next load. Leftover temp files are cleaned up when the series is opened.
  - Faster writes: tail changes append in place and sorted batches are merged in a single pass
    (~2.4x faster than `node:sqlite` on 1000-entry ingestion, ~7.8x on range reads, see the README
    benchmarks).
  - Hardened validation: rejected `push` and `insert` calls leave the series untouched (and store
    no file), opening rejects invalid configurations instead of persisting them, bucket files are
    validated on open, and buckets larger than ~1.5GB no longer risk silent truncation.
  - Read-only operations no longer keep the process alive for an extra second.
  - Full README (usage, on-disk layout, persistence and crash-safety contract, validation contract,
    benchmarks) and a declared Node.js >= 24 requirement.
