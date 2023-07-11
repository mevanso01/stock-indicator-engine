import Stream = require("stream");

import SecurityDatastore = require("../app/SecurityDatastore");
import Security = require("../types/Security");
import Trade = require("../types/Trade");

class ConsistencyFilter extends Stream.Transform {
  securityDatastore: SecurityDatastore;

  constructor(securityDatastore: SecurityDatastore) {
    super({ objectMode: true });

    this.securityDatastore = securityDatastore;
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  async _transform(chunk, encoding, done: Function) {
    const trade: Trade = chunk;
    let security = await this.securityDatastore.getSecurity(trade.symbol);

    if (!security) {
      security = new Security(trade.symbol);
    }

    if (
      trade.price > security.latestHigh.price
    ) {
      this.push(trade);
    } else if (
      trade.price < security.latestLow.price
    ) {
      this.push(trade);
    }

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = ConsistencyFilter;
