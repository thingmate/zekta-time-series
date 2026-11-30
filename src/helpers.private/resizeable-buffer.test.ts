import { describe, expect, it } from 'vitest';
import { getOptimalBufferLength, ResizeableBuffer } from './resizeable-buffer.ts';

describe('getOptimalBufferLength', () => {
  it('should always return a length able to store the requested one', (): void => {
    /* the computed length is only useful if it actually fits the data: the
    32-bit shift of the previous implementation silently wrapped for lengths
    above ~1.5GB and returned 1 or 2 bytes instead */
    const lengths: readonly number[] = [
      1,
      1024,
      2 ** 30,
      1518500249,
      1518500250,
      2 ** 31 - 1,
      2 ** 31,
      3 * 2 ** 30,
      2 ** 32,
    ];

    for (const length of lengths) {
      expect(getOptimalBufferLength(length)).toBeGreaterThanOrEqual(length);
    }
  });
});

describe('ResizeableBuffer', () => {
  it('should expose the underlying buffer', (): void => {
    const buffer: ArrayBuffer = new ArrayBuffer(16, { maxByteLength: 64 });
    const resizeableBuffer: ResizeableBuffer = new ResizeableBuffer(buffer);

    expect(resizeableBuffer.buffer).toBe(buffer);
  });

  it('should preserve content when growing a non-resizable buffer', (): void => {
    /* a plain ArrayBuffer is not resizable: growth goes through the copy
    fallback instead of an in-place resize */
    const resizeableBuffer: ResizeableBuffer = new ResizeableBuffer(new ArrayBuffer(8));
    resizeableBuffer.bytes.set([1, 2, 3], 0);

    resizeableBuffer.resize(1000);

    expect(resizeableBuffer.length).toBe(1000);
    expect([...resizeableBuffer.bytes.subarray(0, 3)]).toEqual([1, 2, 3]);
  });
});
