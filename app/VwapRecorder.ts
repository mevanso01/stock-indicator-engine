import SecurityDatastore = require("./SecurityDatastore");
import SnapShotFetcher = require("./SnapShotFetcher");

class VwapRecorder {
  _securityDatastore: SecurityDatastore;
  _snapShotFetcher: SnapShotFetcher;

  constructor(securityDatastore: SecurityDatastore, snapShotFetcher: SnapShotFetcher) {
    this._securityDatastore = securityDatastore;
    this._snapShotFetcher = snapShotFetcher;
  }

  fetchOne(symbol, tickerBaseData, timeframe, aggs, invokeCnt) {
    // Accepts all timeframe snapshot fetch every 15 minutes
    if (invokeCnt % 3 !== 0) {
      return;
    }

    const security = this._securityDatastore.getSecurity(symbol)
    if (!security) {
      return;
    }

    const lastItem = aggs[0];
    security.VWAP[timeframe.val] = lastItem.vw;
    security.VWAP_DIST[timeframe.val] = (security.lastTradePrice - security.VWAP[timeframe.val]) / security.VWAP[timeframe.val] * 100;
    if (!isNaN(security.VWAP_DIST[timeframe.val])) {
      security.VWAP_DIST[timeframe.val] = parseFloat(security.VWAP_DIST[timeframe.val].toFixed(2))
    }
    this._securityDatastore.setSecurity(security);
  }

  init() {
    this._snapShotFetcher.subscribe(this.fetchOne.bind(this))
  }
}

export = VwapRecorder;