export type RealtimeUpdateItem = {
  symbol: string;
  price?: number;
  price_dist?: Array<Array<number>>;
  momentum?: Array<number>;
  tradecount?: Array<Array<number>>;
  volume?: Array<Array<number>>;
  moneyflow?: Array<Array<number>>;
  halt?: 1 | -1;
  luld?: Array<number> | -1;

  squeeze?: Array<any>;
  atr?: Array<any>;
  trend?: Array<any>;
  vwap_dist?: Array<any>;

  gap?: number;
}

export type RealtimeUpdateChunk = {
  type: 'squeeze' | 'trend' | 'atr' | 'vwap_dist' | 'momentum' | 'moneyflow' | 'realvol' | 'tradecount' | 'gap';
  symbol: string;
  timeframe: string;
  value: any;
}
