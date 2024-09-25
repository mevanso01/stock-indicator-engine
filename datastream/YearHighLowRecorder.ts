import Stream = require("stream");

import SecurityDatastore = require("../app-worker/SecurityDatastore");
import YearHighLowFetcher = require('../app-worker/YearHighLowFetcher');
import Security = require("../types/Security");
import Trade = require("../types/Trade");

class YearHighLowRecorder extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  fetcher: YearHighLowFetcher;

  constructor(securityDatastore: SecurityDatastore) {
    super({ objectMode: true });

    this.securityDatastore = securityDatastore;
    this.fetcher = new YearHighLowFetcher(securityDatastore);
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    if (!(chunk instanceof Trade) || typeof chunk.symbol != "string") {
      console.log(
        "YearHighLowRecorder._transform() encountered an invalid trade: ",
        chunk
      );
      this.emit(
        "error",
        "YearHighLowRecorder unable to process chunk: " + chunk
      );
      done();
      return;
    }

    const trade: Trade = chunk;
    const security: Security = this.securityDatastore.getSecurity(trade.symbol);

    if (null == security) {
      // console.log(
      //   'YearHighLowRecorder unable to find security for symbol "' +
      //   trade.symbol +
      //   '"'
      // );
      this.fetcher.fetchOne(trade.symbol, () => {
        this.record(trade)
        // this.push(trade);
        done();
      })
    } else {
      this.record(trade)
      // this.push(trade);
      done();
    }
  }

  record(trade) {
    const security = this.securityDatastore.getSecurity(trade.symbol);

    let oneYear = false
    if (security.yearHigh != 0 && trade.price > security.yearHigh) {
      oneYear = true;
      security.yearHigh = trade.price;
    }
    
    if (security.yearLow != 0 && trade.price > 0 && trade.price < security.yearLow) {
      oneYear = true;
      security.yearLow = trade.price;
    }
    trade.oneYear = oneYear
    
    this.securityDatastore.setSecurity(security);
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = YearHighLowRecorder;
