import rp = require("request-promise");
import Bluebird = require("bluebird");
import _ = require("lodash");

import SecurityDatastore = require("../app-worker/SecurityDatastore");

import Security = require("../types/Security");


const FMP_API_KEY = process.env.FMP_API_KEY;


// interface Result52weekHighLow {
//   ipoyear: string;
//   sector: string;
//   symbol: string;
//   industry: string;
//   lastsale: string;
//   name: string;
//   week52high: number;
//   avg: number;
//   low: number;
//   marketcap: string;
//   last: number;
//   week52low: number;
//   high: number;
//   marketDate: string;
//   float: number;
// }

// interface LastTrade {
//   symbol: string;
//   last: number;
// }

class YearHighLowFetcher {
  _securityDatastore: SecurityDatastore;

  constructor(securityDatastore: SecurityDatastore) {
    this._securityDatastore = securityDatastore;
  }

  isValid(str) {
    return /^[A-Za-z0-9]+$/i.test(str);
  }

  async fetchOne(symbol, done?: (error?: any) => void) {
    if (!this.isValid(symbol)) {
      console.info('Only Valid symbols are supported:', symbol)
      return
    }
    const url = `https://financialmodelingprep.com/api/v3/quote/${symbol}?apikey=${FMP_API_KEY}`;
    try {
      const response = await rp(url)
      const data = JSON.parse(response)

      let security: Security = this._securityDatastore.getSecurity(symbol);

      if (security && Array.isArray(data) && data.length) {
        security.yearHigh = data[0].yearHigh;
        security.yearLow = data[0].yearLow;
        security.avgVolume = data[0].avgVolume; // or avg30Volume
        if (!security.float && data[0].sharesOutstanding) {
          security.float = data[0].sharesOutstanding;
        }
        if (!security.marketCap && data[0].marketCap) {
          security.marketCap = data[0].marketCap;
        }
        this._securityDatastore.setSecurity(security);
        // console.info('Year High/Low set for symbol:', security.symbol)
      }
    } catch (e) {
      console.error('Error YearHighLowFetcher fetchOne', symbol, url, e);
    }

    done && done()
  }

  async fetchAll() {
    const symbols = []
    this._securityDatastore.forEach((s: Security) => {
      if (this.isValid(s.symbol)) { // Process only asccii
        symbols.push(s.symbol)
      }
    })

    await Bluebird.map(_.chunk(symbols, 100), async chunk => {
      const symbolParam = chunk.join(",");
      const url = `https://financialmodelingprep.com/api/v3/quote/${symbolParam}?apikey=${FMP_API_KEY}`;
      try {
        const response = await rp(url);
        const data = JSON.parse(response);
        for (const item of data) {
          const security: Security = this._securityDatastore.getSecurity(item.symbol);
          if (security) {
            security.yearHigh = item.yearHigh;
            security.yearLow = item.yearLow;
            security.avgVolume = item.avgVolume;
            if (!security.float && item.sharesOutstanding) {
              security.float = item.sharesOutstanding;
            }
            if (!security.marketCap && item.marketCap) {
              security.marketCap = item.marketCap;
            }
            this._securityDatastore.setSecurity(security);
          }
        }
        await Bluebird.delay(1 * 1000);
      } catch (e) {
        console.error('Error YearHighLowFetcher fetchAll', url, e)
      }
    }, {
      concurrency: 5
    })
  }
}

export = YearHighLowFetcher;
