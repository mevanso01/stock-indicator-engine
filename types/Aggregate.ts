class Aggregate {
  ev: string;                   // Event Type ( A = Second Agg, AM = Minute Agg )
  symbol: string;
  tickVolume: number            // Tick Volume
  AV: number                    // Accumulated Volume ( Today )
  officialOpeningPrice: number  // Todays official opening price
  VWAP: number                  // VWAP (Volume Weighted Average Price) (!important: this value is for last 1 minute time window)
  tickOpenPrice: number         // Tick Open Price
  tickClosePrice: number        // Tick Close Price
  tickHighPrice: number         // Tick High Price
  tickLowPrice: number          // Tick Low Price
  tickVwapRatio: number         // Tick Average / VWAP Price
  tickStartTimestamp: number    // Tick Start Timestamp ( Unix MS )
  tickEndTimestamp: number      // Tick End Timestamp ( Unix MS )

  VWAP_DIST: number;            // VWAP Dist in percentage (!important: this value is for last 1 minute time window)
  prev_VWAP_DIST: number;       // (!important: this value is for last 1 minute time window)

  prev_VWAP: number;

  constructor(
    ev: string,
    symbol: string,
    tickVolume: number,            // Tick Volume
    AV: number,     // Accumulated Volume ( Today )
    officialOpeningPrice: number,  // Todays official opening price
    VWAP: number,                  // VWAP (Volume Weighted Average Price)
    tickOpenPrice: number,         // Tick Open Price
    tickClosePrice: number,        // Tick Close Price
    tickHighPrice: number,         // Tick High Price
    tickLowPrice: number,          // Tick Low Price
    tickVwapRatio: number,         // Tick Average / VWAP Price
    tickStartTimestamp: number,    // Tick Start Timestamp ( Unix MS )
    tickEndTimestamp: number,      // Tick End Timestamp ( Unix MS )
  ) {
    this.ev = ev;
    this.symbol = symbol
    this.tickVolume = tickVolume
    this.AV = AV
    this.officialOpeningPrice = officialOpeningPrice
    this.VWAP = VWAP
    this.tickOpenPrice = tickOpenPrice
    this.tickClosePrice = tickClosePrice
    this.tickHighPrice = tickHighPrice
    this.tickLowPrice = tickLowPrice
    this.tickVwapRatio = tickVwapRatio
    this.tickStartTimestamp = tickStartTimestamp
    this.tickEndTimestamp = tickEndTimestamp
  }
/*
{
    "ev": "AM",             // Event Type ( A = Second Agg, AM = Minute Agg )
    "sym": "MSFT",          // Symbol Ticker
    "v": 10204,             // Tick Volume
    "av": 200304,           // Accumulated Volume ( Today )
    "op": 114.04,           // Todays official opening price
    "vw": 114.4040,         // VWAP (Volume Weighted Average Price)
    "o": 114.11,            // Tick Open Price
    "c": 114.14,            // Tick Close Price
    "h": 114.19,            // Tick High Price
    "l": 114.09,            // Tick Low Price
    "a": 114.1314,          // Tick Average / VWAP Price
    "z": 685,               // The average trade size for this aggregate window
    "s": 1536036818784,     // Tick Start Timestamp ( Unix MS )
    "e": 1536036818784,     // Tick End Timestamp ( Unix MS )
}
*/

  static create (p: any) {
    return new Aggregate(p.ev, p.sym, p.v, p.av, p.op, p.vw, p.o, p.c, p.h, p.l, p.a, p.s, p.e)
  }
}

export = Aggregate;
