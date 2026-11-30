/**
 * Throws if the time is not a finite number: non-finite times would corrupt
 * the sorted bucket list (bucket resolution happens before bucket validation),
 * and the bytes specializations must reject them before storing any file.
 */
export function throwIfTimeIsInvalid(time: number): void {
  if (!Number.isFinite(time)) {
    throw new RangeError(`Invalid time: ${time}`);
  }
}
