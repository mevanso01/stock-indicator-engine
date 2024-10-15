import { SecurityVolAggItem } from "./SecurityVolAggItem"
import { TFObject } from "./TFObject";

export interface UVCommand {
  type: string,
  symbol: string,
  volAggHistory: Array<SecurityVolAggItem>,
  volAvgData: TFObject<number>,
  timestamp: Date
}

export interface UVResult {
  type: string,
  symbol: string,
  result: TFObject<number>
}
