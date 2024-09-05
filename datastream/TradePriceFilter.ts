import Stream = require('stream');
import TradePrice = require('../types/TradePrice');

import SecurityDatastore = require('../app/SecurityDatastore');
import Security = require('../types/Security');

class TradePriceFilter extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  lastSaved = 0

  constructor(securityDatastore: SecurityDatastore) {
    super({ objectMode: true });
    this.securityDatastore = securityDatastore;
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(trade, encoding, done: Function) {
    if (!(trade instanceof TradePrice)) {
      console.log(
        'TradePriceFilter._transform() encountered an invalid TradePrice: ',
        trade
      );
      done();
      return;
    }
    this.process(trade, done)
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }

  async process(trade, done) {
    try {
      let security = this.securityDatastore.getSecurity(trade.symbol);
      if (!security) {
        console.log('PriceFilter unable to find security for symbol: ' + trade.symbol);
        security = new Security(trade.symbol); 
      }
      if (!security.priorDayLast) {
        security.priorDayLast = trade.price
      }

      // Process Gap
      if (!security.gapFilled) {
        let shouldFillGap;
        const newGap = trade.price - security.priorDayLast;
        if (!newGap) {
          shouldFillGap = true;
        } else {
          if (security.gap < 0 && newGap > 0) {
            shouldFillGap = true;
          }
          if (security.gap > 0 && newGap < 0) {
            shouldFillGap = true;
          }
        }
        if (shouldFillGap) {
          security.gap = 0;
          security.gapFilled = true;
        } else {
          if (!security.gap || Math.abs(security.gap) > Math.abs(newGap)) {
            security.gap = newGap;
          }
        }
      }

      // Price, Dollar dist handling
      const splitRatio = security.getSplitRatioToday();
      let price_dist = (trade.price / splitRatio - security.priorDayLast) / security.priorDayLast * 100
      let dollar_dist = trade.price / splitRatio - security.priorDayLast;
      security.lastTradePrice = trade.price
      if (!isNaN(price_dist)) {
        price_dist = parseFloat(price_dist.toFixed(2))
      }
      if (!isNaN(dollar_dist)) {
        dollar_dist = parseFloat(dollar_dist.toFixed(2))
      }
      trade.price_dist = price_dist
      security.price_dist = price_dist
      security.dollar_dist = dollar_dist

      security.onReceiveTrade(trade);

      this.securityDatastore.setSecurity(security)

      // this.push(trade)
    } catch (e) {
      console.error('TradePriceFilter - Failed to save new trade:', trade, e)
    }
    done()
  }
}
export = TradePriceFilter;
