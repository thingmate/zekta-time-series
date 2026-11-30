import { describe, expect, it } from 'vitest';
import { ZektaTimeSeriesConfigV1Schema } from './zekta-time-series-config-v1-schema.ts';

describe('ZektaTimeSeriesConfigV1Schema', () => {
  it('should accept a valid configuration', (): void => {
    expect((): void => {
      ZektaTimeSeriesConfigV1Schema.parse({ version: 1, valueByteLength: 4, bucketTimeRange: 512 });
    }).not.toThrow();
  });

  it('should reject configuration values which cannot address buckets', (): void => {
    /* non-integer bucket time range: bucket start times would not be canonical
    file names */
    expect((): void => {
      ZektaTimeSeriesConfigV1Schema.parse({ version: 1, valueByteLength: 4, bucketTimeRange: 0.5 });
    }).toThrow();
    /* zero bucket time range: division by zero */
    expect((): void => {
      ZektaTimeSeriesConfigV1Schema.parse({ version: 1, valueByteLength: 4, bucketTimeRange: 0 });
    }).toThrow();
    /* negative values */
    expect((): void => {
      ZektaTimeSeriesConfigV1Schema.parse({
        version: 1,
        valueByteLength: -4,
        bucketTimeRange: 512,
      });
    }).toThrow();
    /* non-integer value byte length: entry byte offsets would be fractional */
    expect((): void => {
      ZektaTimeSeriesConfigV1Schema.parse({
        version: 1,
        valueByteLength: 1.5,
        bucketTimeRange: 512,
      });
    }).toThrow();
    /* NaN */
    expect((): void => {
      ZektaTimeSeriesConfigV1Schema.parse({
        version: 1,
        valueByteLength: Number.NaN,
        bucketTimeRange: 512,
      });
    }).toThrow();
  });
});
