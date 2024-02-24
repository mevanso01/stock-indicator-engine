import { EventEmitter } from "stream";

import { checkInvokeCountForTimeframe } from '../utils/Helper';
import { SecurityVolAggItem } from "../types/SecurityVolAggItem";
import { SnapshotDataProcessResult, SnapshotFetchEvent, SnapshotFetchSubscriber, SnapshotFetchTimeframe } from "../types/SnapshotFetchSubscriber";

class MoneyFlowRecorder extends EventEmitter implements SnapshotFetchSubscriber {

  constructor() {
    super();
  }

  async fetchOne(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    if (!checkInvokeCountForTimeframe(timeframe.val, invokeCnt)) {
      return;
    }

    try {
      const event: SnapshotDataProcessResult = {
        type: 'moneyflow',
        timeframe: timeframe.val,
        data: {
          symbol,
          moneyflow: (aggs || []).slice(0, 10).map(({v, vw, t}): SecurityVolAggItem => ({
            v, vw, t
          } as SecurityVolAggItem ))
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

export = MoneyFlowRecorder;