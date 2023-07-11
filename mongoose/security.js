const mongoose = require('mongoose')
const { Schema } = mongoose

const Security = new Schema({
  symbol: String,
  name: String,
  sector: String,
  industry: String,
  ipoYear: Number,
  exchange: String,
  indices: [String],
  lastTrendingAt: Date,

  priorDayLast: Number,

  yearHigh: Number,
  yearLow: Number,
  latestHigh: Object,
  latestLow: Object,

  highCount: Number,
  lowCount: Number,
  avgVolume: Number,
  VWAP: Number,
  UV: Number, // Unsual volume
  AV: Number, // Accumulated Volume
}, { timestamps: true })

module.exports = mongoose.model('Security', Security)
