const mongoose = require('mongoose')
const { Schema } = mongoose

const Aggregate = new Schema({
  symbol: String,
  tickVolume: Number,            // Tick Volume
  accumulatedVolume: Number,     // Accumulated Volume ( Today )
  officialOpeningPrice: Number,  // Todays official opening price
  VWAP: Number,                  // VWAP (Volume Weighted Average Price)
  tickOpenPrice: Number,         // Tick Open Price
  tickClosePrice: Number,        // Tick Close Price
  tickHighPrice: Number,         // Tick High Price
  tickLowPrice: Number,          // Tick Low Price
  tickVwapRatio: Number,         // Tick Average / VWAP Price
  tickStartTimestamp: Number,    // Tick Start Timestamp ( Unix MS )
  tickEndTimestamp: Number       // Tick End Timestamp ( Unix MS )
}, { timestamps: true });

module.exports = mongoose.model('Aggregate', Aggregate)
