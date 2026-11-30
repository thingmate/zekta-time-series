import type { ZektaTimeSeriesConfig } from '../zekta-time-series-config.ts';

/**
 * The version 1 configuration.
 *
 * "valueByteLength": the exact byte length of every stored value.
 * "bucketTimeRange": the time span covered by one storage chunk.
 */
export interface ZektaTimeSeriesConfigV1 extends ZektaTimeSeriesConfig<1> {
  readonly valueByteLength: number;
  readonly bucketTimeRange: number;
}
