import Trade = require('./Trade');
import Aggregate = require('./Aggregate');
import UV = require('./UV');
import TradePrice = require('./TradePrice');

class UpdateBatch {
  highs: Array<Trade>;
  lows: Array<Trade>;
  aggs: Array<Aggregate>;
  uvs: Array<UV>
  prices: Array<TradePrice>

  meters: any;

  constructor() {
    this.highs = [];
    this.lows = [];
    this.aggs = [];
    this.uvs = [];
    this.prices = [];

    this.meters = {};
  }
}

export = UpdateBatch;
