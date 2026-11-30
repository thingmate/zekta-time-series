import * as z from 'zod';

/**
 * Validates a version 1 "ZektaTimeSeries" configuration: unknown fields are
 * rejected, and both "valueByteLength" and "bucketTimeRange" must be
 * positive integers.
 */
export const ZektaTimeSeriesConfigV1Schema = z.strictObject({
  version: z.literal(1),
  valueByteLength: z.number().int().positive(),
  bucketTimeRange: z.number().int().positive(),
});
