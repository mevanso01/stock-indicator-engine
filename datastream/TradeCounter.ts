import moment = require("moment");
import Stream = require("stream");

import SecurityDatastore = require("../app-worker/SecurityDatastore");
import RedisMessageQueue from "../app-worker/redis-message-queue";
import Security = require("../types/Security");
import Trade = require("../types/Trade");

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

class TradeCounter extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  redisMessageQueue: RedisMessageQueue;

  constructor() {
    super({ objectMode: true });

    this.securityDatastore = DI_container.get(DI_TOKENS.datastore);
    this.redisMessageQueue = DI_container.get(DI_TOKENS.redisMessageQueue) as RedisMessageQueue;
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    const trade: Trade = chunk;
    let security: Security = this.securityDatastore.getSecurity(trade.symbol);

    if (!security) {
      console.log('TradeCounter unable to find security for symbol: ' + trade.symbol);
      done();
      return;
    }

    let isValid = false
    let shouldUpdate = false

    if (!security.dailyHigh || security.dailyHigh < trade.price) {
      security.dailyHigh = trade.price;
      shouldUpdate = true;
    }
    if (!security.dailyLow || security.dailyLow > trade.price) {
      security.dailyLow = trade.price;
      shouldUpdate = true;
    }

    const splitRatio = security.getSplitRatioToday();
    const priorDayLastSplitApplied = security.priorDayLast * splitRatio;

    if (!security.latestHigh && !security.latestLow) {
      if (priorDayLastSplitApplied < trade.price) {
        trade.dailyCount = ++security.highCount;
        trade.isHigh = true;
        security.latestHigh = trade;
        isValid = true
      } else if (priorDayLastSplitApplied > trade.price) {
        trade.dailyCount = ++security.lowCount;
        security.latestLow = trade;
        trade.isHigh = false;
        isValid = true
      }
    } else if (security.latestHigh && !security.latestLow) {
      // lower than prior day
      if (trade.price < security.latestHigh.price && priorDayLastSplitApplied > trade.price) {
        trade.dailyCount = ++security.lowCount;
        security.latestLow = trade;
        trade.isHigh = false;
        isValid = true
        // higher than latest high and prior day
      } else if (trade.price > security.latestHigh.price && priorDayLastSplitApplied < trade.price) {
        trade.dailyCount = ++security.highCount;
        security.latestHigh = trade;
        trade.isHigh = true;
        isValid = true
      }
    } else if (security.latestLow && !security.latestHigh) {
      // higher than prior day
      if (trade.price > security.latestLow.price && trade.price > priorDayLastSplitApplied) {
        trade.dailyCount = ++security.highCount;
        security.latestHigh = trade;
        trade.isHigh = true;
        isValid = true
        // lower than prior day
      } else if (trade.price < security.latestLow.price && trade.price < priorDayLastSplitApplied) {
        trade.dailyCount = ++security.lowCount;
        security.latestLow = trade;
        trade.isHigh = false;
        isValid = true
      }
    } else {
      if (trade.price > security.latestHigh.price && trade.price > priorDayLastSplitApplied) {
        trade.dailyCount = ++security.highCount;
        security.latestHigh = trade;
        trade.isHigh = true;
        isValid = true
      } else if (trade.price < security.latestLow.price && trade.price < priorDayLastSplitApplied) {
        trade.dailyCount = ++security.lowCount;
        security.latestLow = trade;
        trade.isHigh = false;
        isValid = true
      }
    }

    if (isValid || shouldUpdate) {
      this.securityDatastore.setSecurity(security);
    }

    if (isValid) {
      this.push(trade);
      // console.info('Valid Trade:', trade)
    } else {
      // console.info('Invalid Trade:', trade)
    }

    // Update last 4 hour high/low counts
    for (let i = 0 ; i < security.lastHistory.length ; i ++) {
      const item = security.lastHistory[i];
      const trade1 = new Trade(trade.symbol, trade.price, trade.timestamp.getTime());
      if (!item.latestHigh && !item.latestLow) {
        if (item.price < trade1.price) {
          trade1.dailyCount = ++item.highCount;
          trade1.isHigh = true;
          item.latestHigh = trade1;
        } else if (item.price > trade1.price) {
          trade1.dailyCount = ++item.lowCount;
          item.latestLow = trade1;
          trade1.isHigh = false;
        }
      } else if (item.latestHigh && !item.latestLow) {
        // lower than prior day
        if (trade1.price < item.latestHigh.price && item.price > trade1.price) {
          trade1.dailyCount = ++item.lowCount;
          item.latestLow = trade1;
          trade1.isHigh = false;
          // higher than latest high and prior day
        } else if (trade1.price > item.latestHigh.price && item.price < trade1.price) {
          trade1.dailyCount = ++item.highCount;
          item.latestHigh = trade1;
          trade1.isHigh = true;
        }
      } else if (item.latestLow && !item.latestHigh) {
        // higher than prior day
        if (trade1.price > item.latestLow.price && trade1.price > item.price) {
          trade1.dailyCount = ++item.highCount;
          item.latestHigh = trade1;
          trade1.isHigh = true;
          // lower than prior day
        } else if (trade1.price < item.latestLow.price && trade1.price < item.price) {
          trade1.dailyCount = ++item.lowCount;
          item.latestLow = trade1;
          trade1.isHigh = false;
        }
      } else {
        if (trade1.price > item.latestHigh.price && trade1.price > item.price) {
          trade1.dailyCount = ++item.highCount;
          item.latestHigh = trade1;
          trade1.isHigh = true;
        } else if (trade1.price < item.latestLow.price && trade1.price < item.price) {
          trade1.dailyCount = ++item.lowCount;
          item.latestLow = trade1;
          trade1.isHigh = false;
        }
      }
    }

    // Update last 1 month high/low counts
    for (const sset of this.securityDatastore._monthlyBaseData) {
      const ds = sset.getSecurity(trade.symbol);
      if (ds) {
        let redisUpdatePayload = null;
        const priorDayStr = sset.getDate();
        const todayStr = moment(new Date()).tz('America/New_York').format('YYYY-MM-DD');
        const pl = ds.pl * security.getSplitRatioForRange(priorDayStr, todayStr);
        let lh = ds.lh;
        let ll = ds.ll;
        if (ds.lht && ds.lht < 1000000000000) {
          // 1000000000000 check is for handling for mis use of "lht" field. It was both use for lastHaltAt and "lht" data got dirty.
          // Since lastHaltAt is pure Date.getTime() whereas lht here is 1/1000 of it so it can be validated here
          const lhtDateStr = moment(new Date(ds.lht * 1000)).add(1, 'day').tz('America/New_York').format('YYYY-MM-DD');
          const ratio = security.getSplitRatioForRange(lhtDateStr, todayStr);
          lh = lh * ratio;
        }
        if (ds.llt) {
          const lltDateStr = moment(new Date(ds.llt * 1000)).add(1, 'day').tz('America/New_York').format('YYYY-MM-DD');
          const ratio = security.getSplitRatioForRange(lltDateStr, todayStr);
          ll = ll * ratio;
        }
        const now = Math.floor((new Date().getTime()) / 1000);
        if (!ds.lh && !ds.ll) {
          if (pl < trade.price) {
            ++ ds.hc;
            ds.lh = trade.price;
            ds.lht = now;
            redisUpdatePayload = {
              hc: ds.hc,
              lh: ds.lh,
              lht: ds.lht
            }
          } else if (pl > trade.price) {
            ++ ds.lc;
            ds.ll = trade;
            ds.llt = now;
            redisUpdatePayload = {
              lc: ds.lc,
              ll: ds.ll,
              llt: ds.llt
            }
          }
        } else if (ds.lh && !ds.ll) {
          if (trade.price < lh && pl > trade.price) {
            // lower than prior day
            ++ ds.lc;
            ds.ll = trade.price;
            ds.llt = now;
            redisUpdatePayload = {
              lc: ds.lc,
              ll: ds.ll,
              llt: ds.llt
            }
          } else if (trade.price > lh && pl < trade.price) {
            // higher than latest high and prior day
            ++ ds.hc;
            ds.lh = trade.price;
            ds.lht = now;
            redisUpdatePayload = {
              hc: ds.hc,
              lh: ds.lh,
              lht: ds.lht
            }
          }
        } else if (!ds.lh && ds.ll) {
          if (trade.price > ll && trade.price > pl) {
            // higher than prior day
            ++ ds.hc;
            ds.lh = trade.price;
            ds.lht = now;
            redisUpdatePayload = {
              hc: ds.hc,
              lh: ds.lh,
              lht: ds.lht
            }
          } else if (trade.price < ll && trade.price < pl) {
            // lower than prior day
            ++ ds.lc;
            ds.ll = trade.price;
            ds.llt = now;
            redisUpdatePayload = {
              lc: ds.lc,
              ll: ds.ll,
              llt: ds.llt
            }
          }
        } else {
          if (trade.price > lh && trade.price > pl) {
            ++ ds.hc;
            ds.lh = trade.price;
            ds.lht = now;
            redisUpdatePayload = {
              hc: ds.hc,
              lh: ds.lh,
              lht: ds.lht
            }
          } else if (trade.price < ll && trade.price < pl) {
            ++ ds.lc;
            ds.ll = trade.price;
            ds.llt = now;
            redisUpdatePayload = {
              lc: ds.lc,
              ll: ds.ll,
              llt: ds.llt
            }
          }
        }

        sset.setSecurity(ds);

        if (redisUpdatePayload) {
          this.redisMessageQueue.publishTradeCountForLastMonth({
            symbol: trade.symbol,
            date: sset.getDate(),
            data: redisUpdatePayload
          });
        }
      }
    }

    security.updateMomentum();

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = TradeCounter;
