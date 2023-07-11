// eslint-disable-next-line @typescript-eslint/triple-slash-reference
/// <reference path="../types/stocktwits.d.ts" />

import Stocktwits = require("stocktwits");

import SecurityDatastore = require("./SecurityDatastore");

class TrendingFetcher {
  _securityDatastore: SecurityDatastore;
  _config;
  _interval: NodeJS.Timer;

  constructor(securityDatastore: SecurityDatastore, config: any) {
    this._securityDatastore = securityDatastore;
    this._config = config;
    this._interval = setInterval(
      this.update.bind(this),
      this._config.get("trendingStatusUpdaterPeriod")
    );
    this.update();
  }

  update(): void {
    Stocktwits.get("trending/symbols", (error, result) => {
      if (error) {
        console.log("TrendingFetcher.update() encountered an error: ", error);
      } else {
        const body = result.body;

        if (body.symbols instanceof Array == false) {
          console.log(
            "TrendingFetcher.update() found invalid messages: ",
            body.messages
          );
          return;
        } else {
          body.symbols.forEach(async symbol => {
            if (symbol.symbol) {
              const security = await this._securityDatastore.getSecurity(symbol.symbol);

              if (security != null) {
                security.lastTrendingAt = new Date();

                await this._securityDatastore.setSecurity(security);
              }
            }
          });
        }
      }
    });
  }
}

export = TrendingFetcher;
