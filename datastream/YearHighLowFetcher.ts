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
  _fetchOneBuffer: Array<string> = [];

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
    if (this._fetchOneBuffer.includes(symbol)) {
      return
    }

    const url = `https://financialmodelingprep.com/api/v3/quote/${symbol}?apikey=${FMP_API_KEY}`;

    try {
      let waitCnt = 0;
      // Max 8 concurrent FMP calls, wait for max 30 tries
      while (this._fetchOneBuffer.length > 8 && waitCnt < 30) {
        const randomMS = Math.ceil(Math.random() * 1000);
        await Bluebird.delay(randomMS);
        waitCnt ++;
      }

      this._fetchOneBuffer.push(symbol);

      const response = await rp(url)
      const data = JSON.parse(response)

      let security: Security = this._securityDatastore.getSecurity(symbol);

      if (security && Array.isArray(data) && data.length) {
        security.yearHigh = data[0].yearHigh;
        security.yearLow = data[0].yearLow;
        security.avgVolume = data[0].avgVolume; // or avg30Volume
        if (data[0].marketCap) {
          security.marketCap = data[0].marketCap;
        }
        this._securityDatastore.setSecurity(security);
        // console.info('Year High/Low set for symbol:', security.symbol)
      }

      const response1 = await rp(`https://financialmodelingprep.com/api/v4/shares_float?symbol=${symbol}&apikey=${FMP_API_KEY}`)
      const data1 = JSON.parse(response1)
      if (Array.isArray(data1) && data1.length) {
        if (security) {
          if (data1[0].floatShares) {
            security.float = data1[0].floatShares;
            this._securityDatastore.setSecurity(security);
          } else if (!security.float && data1[0].outstandingShares) {
            security.float = data1[0].outstandingShares;
            this._securityDatastore.setSecurity(security);
          }
        }
      }
    } catch (e) {
      console.error('Error YearHighLowFetcher fetchOne', symbol, url, e);
    } finally {
      const index = this._fetchOneBuffer.indexOf(symbol);
      if (index > -1) {
        this._fetchOneBuffer.splice(index, 1);
      }
    }

    done && done()
  }

  async fetchAll() {
    console.log(this.constructor.name, "Fetching Year High/Low data...");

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
            security.avgVolume = item.avgVolume; // 3 months Average volume per FMP
            if (item.marketCap) {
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
    console.log(this.constructor.name, "Fetching Year High/Low data done");

    console.log(this.constructor.name, "Fetching float data...");
    const floatUrl = `https://financialmodelingprep.com/api/v4/shares_float/all?apikey=${FMP_API_KEY}`;
    try {
      const response = await rp(floatUrl);
      const data = JSON.parse(response);
      if (Array.isArray(data)) {
        for (const item of data) {
          const security = this._securityDatastore.getSecurity(item.symbol);
          if (security) {
            if (item.floatShares) {
              security.float = item.floatShares;
              this._securityDatastore.setSecurity(security);
            } else if (!security.float && item.outstandingShares) {
              security.float = item.outstandingShares;
              this._securityDatastore.setSecurity(security);
            }
          }
        }
      }
    } catch (e) {
      console.error('Error YearHighLowFetcher fetchAll shared_float', floatUrl, e)
    }
    console.log(this.constructor.name, "Fetching float data done");
  }
}

export = YearHighLowFetcher;
