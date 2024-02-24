import { EventEmitter } from "stream";
import { SnapshotDataProcessResult, SnapshotFetchEvent, SnapshotFetchSubscriber, SnapshotFetchTimeframe } from "../types/SnapshotFetchSubscriber";

class VwapRecorder extends EventEmitter implements SnapshotFetchSubscriber {

  constructor() {
    super();
  }

  fetchOne(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    // Accepts all timeframe snapshot fetch every 15 minutes
    if (invokeCnt % 3 !== 0) {
      return;
    }

    const vwap = aggs[0].vw;
    const event: SnapshotDataProcessResult = {
      type: 'vwap',
      timeframe: timeframe.val,
      data: {
        symbol,
        vwap
      }
    }
    this.emit(SnapshotFetchEvent.ProcessCompleteEvent, event);
  }

  onFetchComplete(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    this.fetchOne(symbol, tickerBaseData, timeframe, aggs, invokeCnt);
  }
}

export = VwapRecorder;