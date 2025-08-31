export type RealtimeAlertUpdateItem = {
  symbol: string;
  uvol?: {[tf: string]: Array<{
    prev_uv: number;
    uv: number;
  }>};
  vwap_dist?: {[tf: string]: Array<{
    prev_vwap_dist: number;
    vwap_dist: number;
    prev_vwap?: number;
    vwap?: number;
  }>};
}

export type RealtimeAlertUpdateChunk = {
  type: 'uvol' | 'vwap_dist';
  symbol: string;
  timeframe: string;
  value: any;
}
