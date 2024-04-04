import Stream = require('stream');
import SecurityDatastore = require('../app/SecurityDatastore');
import AlpacaLULD = require('../types/AlpacaLULD');
import AlpacaHalt = require('../types/AlpacaHalt');

class HaltLULDParser extends Stream.Transform {
  securityDatastore: SecurityDatastore;

  constructor(securityDatastore: SecurityDatastore) {
    super({ objectMode: true });

    this.securityDatastore = securityDatastore;
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    if (chunk instanceof AlpacaLULD) {
      const security = this.securityDatastore.getSecurity(chunk.symbol);
      if (security) {
        security.onReceiveLULD(chunk);
      }
    } else if (chunk instanceof AlpacaHalt) {
      const security = this.securityDatastore.getSecurity(chunk.symbol);
      if (security) {
        security.onReceiveHalt(chunk);
      }
    }

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = HaltLULDParser;
