import Stream = require("stream");
import Aggregate = require("../types/Aggregate");
import SecurityDatastore = require("../app/SecurityDatastore");
import Security = require("../types/Security");

class AggFilter extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  rtStream: Stream.Transform;
  lastSaved = 0

  constructor(securityDatastore: SecurityDatastore, rtStream: Stream.Transform) {
    super({ objectMode: true });
    this.securityDatastore = securityDatastore;
    this.rtStream = rtStream;
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(agg, encoding, done: Function) {
    if (!(agg instanceof Aggregate)) {
      console.log(
        "AggFilter._transform() encountered an invalid aggregate: ",
        agg
      );
      done();
      return;
    }
    this.process(agg, done)
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }

  async process(agg, done) {
    try {
      let security = this.securityDatastore.getSecurity(agg.symbol);
      if (!security) {
        console.log(
          'AggFilter unable to find security for symbol "' +
          agg.symbol +
          '"', agg
        );
        security = new Security(agg.symbol);
      }

      if (!(security.lastTradePrice > 0)) { // Fix the last trade price if not exists
        security.lastTradePrice = agg.tickClosePrice
      }
      security.AV = agg.AV

      security.onReceiveAgg(agg)

      this.securityDatastore.setSecurity(security);
      // this.push(agg)

      this.rtStream.push(agg);
    } catch (e) {
      console.error('Failed to save new agg:', agg, e)
    }
    done()
  }
}

export = AggFilter;
