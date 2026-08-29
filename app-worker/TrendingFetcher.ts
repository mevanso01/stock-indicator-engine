import fetch from 'node-fetch';

import SecurityDatastore = require("./SecurityDatastore");
import createHttpAgent from '../utils/HttpAgent';

const agent = createHttpAgent();
const STOCKTWITS_TRENDING_URL = 'https://api.stocktwits.com/api/2/trending/symbols.json';

class TrendingFetcher {
  _securityDatastore: SecurityDatastore;
  _config;
  _interval: NodeJS.Timer;
  _updating = false;

  constructor(securityDatastore: SecurityDatastore, config: any) {
    this._securityDatastore = securityDatastore;
    this._config = config;
    this._interval = setInterval(
      () => {
        void this.update();
      },
      this._config.get("trendingStatusUpdaterPeriod")
    );
    void this.update();
  }

  async update(): Promise<void> {
    if (this._updating) {
      return;
    }
    this._updating = true;

    try {
      const response = await fetch(STOCKTWITS_TRENDING_URL, {
        agent,
        headers: {
          Accept: 'application/json',
          'User-Agent': 'momo-datastream/1.0'
        },
        timeout: 15000
      });

      const raw = await response.text();
      let body: any = null;
      try {
        body = JSON.parse(raw);
      } catch (e) {
        console.log(
          'TrendingFetcher.update() received non-JSON response:',
          response.status,
          raw.slice(0, 200)
        );
        return;
      }

      const apiStatus = body?.response?.status;
      if (apiStatus != null && apiStatus !== 200) {
        console.log(
          'TrendingFetcher.update() StockTwits API status:',
          apiStatus,
          body?.errors || body?.response
        );
        return;
      }

      if (!Array.isArray(body?.symbols)) {
        console.log(
          'TrendingFetcher.update() found invalid payload (missing symbols array)'
        );
        return;
      }

      for (const symbol of body.symbols) {
        if (!symbol?.symbol) {
          continue;
        }
        const security = this._securityDatastore.getSecurity(symbol.symbol);
        if (security != null) {
          security.lastTrendingAt = new Date();
          this._securityDatastore.setSecurity(security);
        }
      }
    } catch (error) {
      console.log('TrendingFetcher.update() encountered an error: ', error);
    } finally {
      this._updating = false;
    }
  }
}

export = TrendingFetcher;
