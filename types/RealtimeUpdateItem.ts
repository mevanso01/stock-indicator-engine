export type RealtimeUpdateItem = {
  symbol: string;
  price?: number;
  price_dist?: Array<Array<number>>;
  momentum?: Array<number>;
  tradecount?: Array<Array<number>>;
  volume?: Array<Array<number>>;
  moneyflow?: Array<Array<number>>;
  uvol?: Array<number>;
  halt?: 1 | -1;
  luld?: Array<number> | -1;

  squeeze?: {[tf: string]: any};
  atr?: {[tf: string]: any};
  trend?: {[tf: string]: any};
  vwap_dist?: {[tf: string]: any};

  gap?: number;
}

export type RealtimeUpdateChunk = {
  type: 'uvol' | 'squeeze' | 'trend' | 'atr' | 'vwap_dist' | 'momentum' | 'moneyflow' | 'realvol' | 'tradecount' | 'gap';
  symbol: string;
  timeframe: string;
  value: any;
}
