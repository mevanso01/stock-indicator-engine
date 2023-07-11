import Stream = require("stream");

import SecurityDatastore = require("../app/SecurityDatastore");
import Security = require("../types/Security");

class MeterData {
  numSecurities = 0;
  numHighs = 0;
  numLows = 0;

  getMeterValue() {
    if (this.numHighs + this.numLows == 0) {
      return -1;
    } else {
      return this.numHighs / (this.numHighs + this.numLows);
    }
  }
}

class TradeMeterStream extends Stream.Readable {
  securityDatastore: SecurityDatastore;
  interval: NodeJS.Timer;
  counter = 0;
  period: number;

  constructor(securityDatastore: SecurityDatastore, config) {
    super({ objectMode: true });

    this.securityDatastore = securityDatastore;
    this.interval = setInterval(
      this._tick.bind(this),
      config.get("tradeMeterFrequency")
    );
    this.period = config.get("tradeMeterPeriod");
  }

  // eslint-disable-next-line @typescript-eslint/no-empty-function
  _read(): void {}

  _tick() {
    const indices = {};
    indices["nasdaq"] = new MeterData();
    indices["dow"] = new MeterData();
    indices["spy"] = new MeterData();

    this.securityDatastore.forEach((security: Security) => {
      security.indices.forEach((indexName: string) => {
        let index: MeterData;

        if (typeof indices[indexName] == "undefined") {
          this.emit(
            "error",
            "TradeMeterStream encountered a Security with an invalid index (" +
              indexName +
              ")."
          );
          return;
        } else {
          index = indices[indexName];
          index.numSecurities++;
        }

        if (
          security.latestHigh &&
          (security.latestLow == null ||
            security.latestHigh.timestamp > security.latestLow.timestamp) &&
          security.latestHigh.timestamp.valueOf() > Date.now() - this.period
        ) {
          // the latest high/low is a high
          index.numHighs++;
        } else if (
          security.latestLow &&
          security.latestLow.timestamp.valueOf() > Date.now() - this.period
        ) {
          // the latest high/low is a low
          index.numLows++;
        } else {
          // this security doesn't have any highs/lows yet,
          // so don't do anything with it
        }
      });
    });

    this.push({
      DOW: indices["dow"].getMeterValue(),
      NASDAQ: indices["nasdaq"].getMeterValue(),
      SPY: indices["spy"].getMeterValue() // S&P 500
    });
  }
}

export = TradeMeterStream;
