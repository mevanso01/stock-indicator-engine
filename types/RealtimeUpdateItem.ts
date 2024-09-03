export type RealtimeUpdateItem = {
  symbol: string;
  price?: number;
  price_dist?: Array<Array<number>>;
  momentum?: Array<number>;
  volume?: Array<number>;
  moneyflow?: Array<number>;
  halt?: 1 | -1;
  luld?: Array<number> | -1;

  squeeze?: Array<any>;
  atr?: Array<any>;
  trend?: Array<any>;
}

export type RealtimeUpdateChunk = {
  type: 'squeeze' | 'trend' | 'atr';
  symbol: string;
  timeframe: string;
  value: any;
}
