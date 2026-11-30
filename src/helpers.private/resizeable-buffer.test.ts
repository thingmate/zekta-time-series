import { describe, expect, it } from 'vitest';
import { ResizeableBuffer } from './resizeable-buffer.ts';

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
