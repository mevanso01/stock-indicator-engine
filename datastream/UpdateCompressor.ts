import Stream = require("stream");

import Trade = require("../types/Trade");
import Aggregate = require("../types/Aggregate");

import UpdateBatch = require("../types/UpdateBatch");
import UV = require("../types/UV");
import TradePrice = require("../types/TradePrice");
import SiccodeMap = require("../app/SiccodeMap");
import Halt = require("../types/Halt");

// const test_symbols = (process.env.TEST_SYMBOLS || 'TEST').split(',')

class UpdateCompressor extends Stream.Transform {
  _siccodeMap: SiccodeMap;

  constructor(siccodeMap: SiccodeMap) {
    super({ objectMode: true });
    this._siccodeMap = siccodeMap;
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    const originalUpdate: UpdateBatch = chunk;
    const compressedUpdate = [];
    const tradeToCompressedTrade = (trade: Trade) => {
      return [
        trade.symbol,
        trade.price,
        trade.dailyCount,
        trade.oneYear ? 1 : 0,
        trade.isTrending ? 1 : 0,
        trade.avgVolume ? trade.avgVolume : 0,
        this._siccodeMap.compressIndustry(trade.sector)
      ];
    };

    const compressAgg = (agg: Aggregate) => {
      return [agg.symbol, agg.prev_VWAP_DIST, agg.VWAP_DIST, agg.prev_VWAP, agg.VWAP]
    }

    const compressUV = (uv: UV) => {
      return [uv.symbol, uv.prev_UV, uv.UV]
    }

    const compressPrice = (tp: TradePrice) => {
      return [tp.symbol, tp.price, tp.price_dist]
    }

    const compressHalt = (ht: Halt) => {
      return [ht.symbol, ht.type, ht.reasonCode];
    }

    // const excludeTestSymbols = (t: Trade) => {
    //   return test_symbols.indexOf(t.symbol) < 0 || t.symbol === 'TEST'
    // }
  
    const updateSignal = [
      [
        originalUpdate.meters["NASDAQ"],
        originalUpdate.meters["DOW"],
        originalUpdate.meters["SPY"]
      ],
      originalUpdate.highs.map(tradeToCompressedTrade),
      originalUpdate.lows.map(tradeToCompressedTrade),
      [], // originalUpdate.aggs.map(compressAgg),
      [], // originalUpdate.uvs.map(compressUV),
      [], // originalUpdate.prices.map(compressPrice),
      originalUpdate.halts.map(compressHalt)
    ]

    compressedUpdate.push(updateSignal);

    this.push(compressedUpdate);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = UpdateCompressor;
