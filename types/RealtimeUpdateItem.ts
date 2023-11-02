import { TFObject } from "./TFObject";

type RealtimeUpdateItem = {
  symbol: string;
  price?: number;
  price_dist?: Array<Array<number>>;
  momentum?: Array<number>;
}

export = RealtimeUpdateItem;
