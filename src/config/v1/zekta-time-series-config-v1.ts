import type { ZektaTimeSeriesConfig } from '../zekta-time-series-config.ts';

export interface ZektaTimeSeriesConfigV1 extends ZektaTimeSeriesConfig<1> {
  readonly valueByteLength: number;
  readonly bucketTimeRange: number;
}
