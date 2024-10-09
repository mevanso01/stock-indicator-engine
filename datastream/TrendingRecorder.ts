import Stream = require("stream");

import SecurityDatastore = require("../app-worker/SecurityDatastore");
import Trade = require("../types/Trade");

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

class TrendingRecorder extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  config: any;

  constructor(config: any) {
    super({ objectMode: true });

    this.securityDatastore = DI_container.get(DI_TOKENS.datastore);
    this.config = config;
  }

   // eslint-disable-next-line @typescript-eslint/ban-types
   _transform(chunk, encoding, done: Function) {
    const trade: Trade = chunk;
    let security =  this.securityDatastore.getSecurity(trade.symbol);

    if (security) {
      if (
        security.lastTrendingAt != null &&
        Date.now() - security.lastTrendingAt.valueOf() <
          this.config.get("trendingStatusCacheTime")
      ) {
        trade.isTrending = true;
      }
  
      this.push(trade);
    }

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = TrendingRecorder;
