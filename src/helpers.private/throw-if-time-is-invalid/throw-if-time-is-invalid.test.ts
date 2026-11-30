import { describe, expect, it } from 'vitest';
import { throwIfTimeIsInvalid } from './throw-if-time-is-invalid.ts';

describe('throwIfTimeIsInvalid', () => {
  it('should accept finite times', (): void => {
    expect((): void => {
      throwIfTimeIsInvalid(0);
    }).not.toThrow();
    expect((): void => {
      throwIfTimeIsInvalid(-1700000000.5);
    }).not.toThrow();
  });

  it('should reject non-finite times with a RangeError', (): void => {
    expect((): void => {
      throwIfTimeIsInvalid(Number.NaN);
    }).toThrow(RangeError);
    expect((): void => {
      throwIfTimeIsInvalid(Number.POSITIVE_INFINITY);
    }).toThrow(RangeError);
    expect((): void => {
      throwIfTimeIsInvalid(Number.NEGATIVE_INFINITY);
    }).toThrow(RangeError);
  });
});
