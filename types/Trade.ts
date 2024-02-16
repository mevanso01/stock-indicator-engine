class Trade {
  symbol: string;
  dailyCount: number;
  price: number;
  timestamp: Date;
  oneYear: boolean;
  isTrending: boolean;
  avgVolume: number;
  isHigh: boolean;
  prev_VWAP_DIST: number;     // (!important: this value is for last 1 minute time window)
  VWAP_DIST: number;          // (!important: this value is for last 1 minute time window)
  VWAP: number;               // (!important: this value is for last 1 minute time window)
  sector: string;

  constructor(symbol: string, price: number, timestamp: number) {
    this.symbol = symbol;
    this.dailyCount = -1; // this property is set later on, not by the constructor
    this.price = price;
    this.timestamp = new Date(timestamp);
    this.oneYear = false;
    this.isTrending = false;
    this.avgVolume = 0;
  }
}

export = Trade;
