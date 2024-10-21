import Stream = require('stream');
import SecurityDatastore = require('../app-worker/SecurityDatastore');
import AlpacaLULD = require('../types/AlpacaLULD');
import AlpacaHalt = require('../types/AlpacaHalt');
import TradePrice = require('../types/TradePrice');

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

const test_symbols = (process.env.TEST_SYMBOLS || 'TEST').split(',');

class HaltLULDParser extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  rtStream: Stream.Transform;

  constructor() {
    super({ objectMode: true });

    this.securityDatastore = DI_container.get(DI_TOKENS.datastore);
    this.rtStream = DI_container.get(DI_TOKENS.rtStream);
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  async _transform(chunk, encoding, done: Function) {
    if (test_symbols.includes(chunk?.symbol)) {
      done();
      return;
    }

    if (chunk instanceof AlpacaLULD) {
      const security = this.securityDatastore.getSecurity(chunk.symbol);
      if (security) {
        await security.onReceiveLULD(chunk);
        security.luld === chunk && this.rtStream.push(chunk);
      }
    } else if (chunk instanceof AlpacaHalt) {
      const security = this.securityDatastore.getSecurity(chunk.symbol);
      if (security) {
        security.onReceiveHalt(chunk);
        this.rtStream.push(chunk);
      }
    } else if (chunk instanceof TradePrice) {
      const security = this.securityDatastore.getSecurity(chunk.symbol);
      if (security) {
        if (security.luld && (chunk.price < security.luld.down || chunk.price > security.luld.up)) {
          security.luld = null;
          this.rtStream.push(new AlpacaLULD({
            S: security.symbol
          }))
        }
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
