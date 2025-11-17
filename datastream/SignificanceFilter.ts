import Stream = require("stream");
import Trade = require("../types/Trade");
import SecurityDatastore = require("../app-worker/SecurityDatastore");

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

class SignificanceFilter extends Stream.Transform {
  securityDatastore: SecurityDatastore;

  constructor() {
    super({ objectMode: true });
    this.securityDatastore = DI_container.get(DI_TOKENS.datastore);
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

    if (security) {
      trade.avgVolume = security.avgVolume;

      // const latestHighPrice = (security.latestHigh || ({} as any)).price || 0;
      // const latestLowPrice = (security.latestLow || ({} as any)).price || 0;

      // if (latestHighPrice === 0 && latestLowPrice === 0) {
      //   this.securityDatastore.setSecurity(security);
      //   this.push(trade);
      // } else if (trade.price > latestHighPrice) {
      //   this.securityDatastore.setSecurity(security);
      //   this.push(trade);
      // } else if (trade.price === latestHighPrice) {
      //   /* empty */
      // } else if (trade.price === latestLowPrice) {
      //   /* empty */
      // } else if (trade.price < latestLowPrice || latestLowPrice === 0) {
      //   this.securityDatastore.setSecurity(security);
      //   this.push(trade);
      // }

      this.securityDatastore.setSecurity(security);

      this.push(trade);
    }

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}
export = SignificanceFilter;
