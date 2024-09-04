import Stream = require("stream");
import Trade = require("../types/Trade");
import SecurityDatastore = require("../app/SecurityDatastore");
import Security = require("../types/Security");

class SignificanceFilter extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  constructor(securityDatastore: SecurityDatastore) {
    super({ objectMode: true });
    this.securityDatastore = securityDatastore;
  }

 // eslint-disable-next-line @typescript-eslint/ban-types
 _transform(trade, encoding, done: Function) {
    if (!(trade instanceof Trade)) {
      console.log(
        "SignificanceFilter._transform() encountered an invalid trade: ",
        trade
      );
      done();
      return;
    }

    let security = this.securityDatastore.getSecurity(trade.symbol);

    if (!security) {
      security = new Security(trade.symbol);
    }

    trade.prev_VWAP_DIST = security.VWAP_DIST1m;
    security.VWAP_DIST1m = (trade.price - security.VWAP1m) / security.VWAP1m * 100
    for (const tf in security.VWAP_DIST) {
      if (security.VWAP[tf]) {
        security.VWAP_DISTTF(tf, (trade.price - security.VWAP[tf]) / security.VWAP[tf] * 100);
      }
    }

    trade.avgVolume = security.avgVolume;
    trade.VWAP_DIST = security.VWAP_DIST1m;
    trade.VWAP = security.VWAP1m

    const latestHighPrice = (security.latestHigh || ({} as any)).price || 0;
    const latestLowPrice = (security.latestLow || ({} as any)).price || 0;

    if (latestHighPrice === 0 && latestLowPrice === 0) {
      this.securityDatastore.setSecurity(security);
      this.push(trade);
    } else if (trade.price > latestHighPrice) {
      this.securityDatastore.setSecurity(security);
      this.push(trade);
    } else if (trade.price === latestHighPrice) {
      /* empty */
    } else if (trade.price === latestLowPrice) {
      /* empty */
    } else if (trade.price < latestLowPrice || latestLowPrice === 0) {
      this.securityDatastore.setSecurity(security);
      this.push(trade);
    }

    this.securityDatastore.setSecurity(security);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}
export = SignificanceFilter;
