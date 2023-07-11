import SecurityDatastore = require("./SecurityDatastore");
import SnapShotFetcher = require("./SnapShotFetcher");
import { checkInvokeCountForTimeframe } from '../utils/Helper';
import { SecurityVolAggItem } from "../types/SecurityVolAggItem";

class MoneyFlowRecorder {
  _securityDatastore: SecurityDatastore;
  _snapShotFetcher: SnapShotFetcher;

  constructor(securityDatastore: SecurityDatastore, snapShotFetcher: SnapShotFetcher) {
    this._securityDatastore = securityDatastore;
    this._snapShotFetcher = snapShotFetcher;
  }

  async fetchOne(symbol, tickerBaseData, timeframe, aggs, invokeCnt) {
    if (!checkInvokeCountForTimeframe(timeframe.val, invokeCnt)) {
      return;
    }

    const security = this._securityDatastore.getSecurity(symbol);
    if (!security) {
      return;
    }

    try {
      security.moneyFlowHistory[timeframe['val']] = (aggs || []).slice(0, 10).map(({v, vw, t}): SecurityVolAggItem => ({
        v, vw, t
      } as SecurityVolAggItem ));
      this._securityDatastore.setSecurity(security);
    } catch (err) {
      // console.log(`MoneyFlow Calculation err ${symbol} ${timeframe['val']}:`, err);
    }
  }

  init() {
    this._snapShotFetcher.subscribe(this.fetchOne.bind(this));
  }
}

export = MoneyFlowRecorder;