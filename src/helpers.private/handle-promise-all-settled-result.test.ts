import { describe, expect, it } from 'vitest';
import { handlePromiseAllSettledResult } from './handle-promise-all-settled-result.ts';

describe('handlePromiseAllSettledResult', () => {
  it('should return the fulfilled values in order', async (): Promise<void> => {
    const results: PromiseSettledResult<unknown>[] = await Promise.allSettled([
      Promise.resolve(1),
      Promise.resolve('a'),
      Promise.resolve(null),
    ]);

    expect(handlePromiseAllSettledResult(results)).toEqual([1, 'a', null]);
  });

  it('should rethrow the reason when a single promise rejects', async (): Promise<void> => {
    const error: Error = new Error('only failure');
    const results: PromiseSettledResult<unknown>[] = await Promise.allSettled([
      Promise.resolve(1),
      Promise.reject(error),
    ]);

    expect((): unknown => {
      return handlePromiseAllSettledResult(results);
    }).toThrow(error);
  });

  it('should throw an AggregateError carrying every reason when several promises reject', async (): Promise<void> => {
    const firstError: Error = new Error('first failure');
    const secondError: Error = new Error('second failure');
    const results: PromiseSettledResult<unknown>[] = await Promise.allSettled([
      Promise.reject(firstError),
      Promise.resolve(1),
      Promise.reject(secondError),
    ]);

    try {
      handlePromiseAllSettledResult(results);
      expect.unreachable('handlePromiseAllSettledResult must throw');
    } catch (error: unknown) {
      expect(error).toBeInstanceOf(AggregateError);
      expect((error as AggregateError).errors).toEqual([firstError, secondError]);
    }
  });
});
