/**
 * The configuration of a "ZektaTimeSeries", persisted alongside its data.
 */
export interface ZektaTimeSeriesConfig<GVersion extends number> {
  readonly version: GVersion;
}
