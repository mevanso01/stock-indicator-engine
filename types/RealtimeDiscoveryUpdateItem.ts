export type RealtimeDiscoveryUpdateItem = {
  symbol: string;
  price?: number;
  price_dist?: Array<Array<number>>;
  momentum?: Array<number>;
  vwap_slope?: Array<Array<number>>;
  tradecount?: Array<Array<number>>;
  volume?: Array<Array<number>>;
  moneyflow?: Array<Array<number>>;
  uvol?: Array<number>;
  halt?: 1 | -1;
  luld?: Array<number> | -1;

  squeeze?: {[tf: string]: any};
  atr?: {[tf: string]: any};
  trend?: {[tf: string]: any};            // This is super trend
  vwap_dist?: {[tf: string]: any};

  gap?: number;
  lastNewsAt?: string;
  trending?: boolean;                     // This is normal trending
}

export type RealtimeDiscoveryUpdateChunk = {
  type: 'uvol' | 'squeeze' | 'trend' | 'atr' | 'vwap_dist' | 'momentum' | 'moneyflow' | 'realvol' | 'tradecount' | 'gap' | 'news' | 'trending' | 'vwap_slope';
  symbol: string;
  timeframe: string;
  value: any;
}
