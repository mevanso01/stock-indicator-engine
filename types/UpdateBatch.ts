import Trade = require('./Trade');
import Aggregate = require('./Aggregate');
import UV = require('./UV');
import TradePrice = require('./TradePrice');
import Halt = require('./Halt');

class UpdateBatch {
  highs: Array<Trade>;
  lows: Array<Trade>;
  aggs: Array<Aggregate>;
  uvs: Array<UV>
  prices: Array<TradePrice>
  halts: Array<Halt>

  meters: any;

  constructor() {
    this.highs = [];
    this.lows = [];
    this.aggs = [];
    this.uvs = [];
    this.prices = [];
    this.halts = [];

    this.meters = {};
  }
}

export = UpdateBatch;
