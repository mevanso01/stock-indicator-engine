import { EventEmitter } from "stream";

import { checkInvokeCountForTimeframe } from '../utils/Helper';
import { SecurityAggItem } from "../types/SecurityAggItem";
import { SnapshotDataProcessResult, SnapshotFetchEvent, SnapshotFetchSubscriber, SnapshotFetchTimeframe } from "../types/SnapshotFetchSubscriber";

class AggHistoryRecorder extends EventEmitter implements SnapshotFetchSubscriber {

  constructor() {
    super();
  }

  async fetchOne(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    if (!checkInvokeCountForTimeframe(timeframe.val, invokeCnt)) {
      return;
    }

    try {
      const event: SnapshotDataProcessResult = {
        type: 'agg',
        timeframe: timeframe.val,
        data: {
          symbol,
          agg: (aggs || []).slice(0, 10).map(({n, v, vw, t}): SecurityAggItem => ({
            n, v, vw, t
          } as SecurityAggItem ))
        }
      }
      this.emit(SnapshotFetchEvent.ProcessCompleteEvent, event);
    } catch (err) {
      // console.log(`MoneyFlow Calculation err ${symbol} ${timeframe['val']}:`, err);
    }
  }

  onFetchComplete(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    this.fetchOne(symbol, tickerBaseData, timeframe, aggs, invokeCnt);
  }
}

export = AggHistoryRecorder;