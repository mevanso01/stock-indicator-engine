import { EventEmitter } from "stream";
import rp = require('request-promise');

import { polygonRestHeaders, polygonRestUrl } from '../utils/PolygonRest';

const POLYGON_API_KEY     = process.env.POLYGON_API_KEY;


class MarketWatcher extends EventEmitter {
  marketOpen: boolean;

  constructor() {
    super();

    this.marketOpen = false;
    this.watchMarketStatus();
  }

  watchMarketStatus() {
    // Make Request every 5 mins to see if market is open
    setInterval(async () => {
      try {
        await this.checkMarket()
      } catch (e) {
        console.error('Failed to watch market status:', e)
      }
    }, 1000 * 60 * 1)
  }

  async checkMarket() {
    const response = await rp({
      uri: polygonRestUrl(`/v1/marketstatus/now?apiKey=${POLYGON_API_KEY}`),
      headers: polygonRestHeaders
    })
    const data = JSON.parse(response)
    // console.info('Makret Status:', data)

    if (data && (data.market === 'open' || data.market === 'extended-hours')) {
      this.marketOpen = true
    } else {
      this.marketOpen = false
    }

    this.emit('market-status', this.marketOpen);

    return data
  }
}

export default new MarketWatcher();
