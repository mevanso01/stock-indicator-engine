export type RealtimeUpdateItem = {
  symbol: string;
  price?: number;
  price_dist?: Array<Array<number>>;
  momentum?: Array<number>;
  volume?: Array<number>;
  moneyflow?: Array<number>;
}
