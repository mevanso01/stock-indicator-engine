import Stream = require('stream');

import SecurityDatastore = require('../app/SecurityDatastore');
import Security = require('../types/Security');
import Trade = require('../types/Trade');
import Aggregate = require('../types/Aggregate');
import UV = require('../types/UV');

import UpdateBatch = require('../types/UpdateBatch');
import TradePrice = require('../types/TradePrice');
import Halt = require('../types/Halt');

class UpdateBatcher extends Stream.Transform {
  updateBatch: UpdateBatch;
  securityDatastore: SecurityDatastore;

  constructor(securityDatastore: SecurityDatastore) {
    super({ objectMode: true });

    this.securityDatastore = securityDatastore;
    this.updateBatch = new UpdateBatch();
  }

  isValidNumber(num) {
    return num && (num !== Infinity)
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    if (chunk instanceof Trade) {
      const trade: Trade = chunk;
      let security: Security = this.securityDatastore.getSecurity(trade.symbol);

      if (!security) {
        security = new Security(trade.symbol);
      }

      if (trade.isHigh !== undefined) {
        if (trade.isHigh) {
          // const newHighs = this.updateBatch.highs.filter((t: Trade) => {
          //   return t.symbol !== trade.symbol
          // })
          // newHighs.unshift(trade);
          this.updateBatch.highs.unshift(trade)
        } else {
          // const newLows = this.updateBatch.lows.filter((t: Trade) => {
          //   return t.symbol !== trade.symbol
          // })
          // newLows.unshift(trade);
          this.updateBatch.lows.unshift(trade)
        }
      }
    } else if (chunk instanceof Aggregate) {
      // **** Commented out bcz it's not used in CompressedUpdate

      // const agg: Aggregate = chunk
      // if (this.isValidNumber(agg.VWAP) || this.isValidNumber(agg.VWAP_DIST)) { // push only valid aggs
      //   // console.info('Push agg - ', agg)
      //   this.updateBatch.aggs.push(agg)
      // }
    } else if (chunk instanceof UV) {
      // **** Commented out bcz it's not used in CompressedUpdate

      // const uv: UV = chunk
      // if (this.isValidNumber(uv.UV) && this.isValidNumber(uv.prev_UV)) { // current UV is valid and there was a valid prev_UV
      //   this.updateBatch.uvs.push(uv)
      //   // console.info('UV signal:', chunk)
      // }
    } else if (chunk instanceof TradePrice) {
      // **** Commented out bcz it's not used in CompressedUpdate

      // const tradePrice: TradePrice = chunk
      // this.updateBatch.prices.push(tradePrice)
    } else if (chunk instanceof Halt) {
      const halt: Halt = chunk;
      this.updateBatch.halts.push(halt);
    } else {
      // this must then be the meter values
      this.updateBatch.meters = chunk;

      // now that we have a meter value, it's time to push
      this.push(this.updateBatch);
      if (this.updateBatch.uvs.length > 0) {
        // console.info('Push Update Batch', this.updateBatch.uvs)
      }

      // now that we've pushed, it's time to create a new batch
      this.updateBatch = new UpdateBatch();
    }

    done();
  }
}

export = UpdateBatcher;
