import * as z from 'zod';

export const ZektaTimeSeriesConfigV1Schema = z.strictObject({
  version: z.literal(1),
  valueByteLength: z.number(),
  bucketTimeRange: z.number(),
});
