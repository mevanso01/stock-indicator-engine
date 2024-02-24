export type SnapshotFetchTimeframe = {
  val: '15m' | '30m' | '1h' | '2h' | '4h' | '1d' | '1w' | '1mo';
  delta_time: number;
  interval: 'minute' | 'hour' | 'day' | 'week' | 'month';
  multiplier: number;
}

export interface SnapshotFetchSubscriber {
  onFetchComplete(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number): void;
}

export const SnapshotFetchEvent = {
  ProcessCompleteEvent: 'process-complete'
}

export type SnapshotDataProcessResult = {
  type: 'squeeze' | 'vwap' | 'supertrend' | 'moneyflow';
  timeframe: string;
  data: any;
}
