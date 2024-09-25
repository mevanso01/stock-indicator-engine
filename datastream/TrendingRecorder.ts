import Stream = require("stream");

import SecurityDatastore = require("../app-worker/SecurityDatastore");
import Security = require("../types/Security");
import Trade = require("../types/Trade");

class TrendingRecorder extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  config: any;

  constructor(securityDatastore: SecurityDatastore, config: any) {
    super({ objectMode: true });

    this.securityDatastore = securityDatastore;
    this.config = config;
  }

   // eslint-disable-next-line @typescript-eslint/ban-types
   _transform(chunk, encoding, done: Function) {
    const trade: Trade = chunk;
    let security =  this.securityDatastore.getSecurity(trade.symbol);

    if (!security) {
      security = new Security(trade.symbol);
    }

    if (
      security.lastTrendingAt != null &&
      Date.now() - security.lastTrendingAt.valueOf() <
        this.config.get("trendingStatusCacheTime")
    ) {
      trade.isTrending = true;
    }

    this.push(trade);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = TrendingRecorder;
