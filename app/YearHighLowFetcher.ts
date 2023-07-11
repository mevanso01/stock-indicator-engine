import SecurityDatastore = require("./SecurityDatastore");

import Security = require("../types/Security");
// eslint-disable-next-line @typescript-eslint/ban-ts-comment
// @ts-ignore
import rp = require("request-promise");
import { sleep } from "../utils/Helper";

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
    const url = `https://cloud.iexapis.com/v1/stock/market/batch?symbols=${symbol}&types=stats&token=sk_c8c8e8e9f317438ba6b65dc4894c37e5`
    try {
      const response = await rp(url)
      const data = JSON.parse(response)
      // console.info('IEX response:', data)
      const d = data[symbol].stats

      let security: Security = this._securityDatastore.getSecurity(symbol);
      if (!security) {
        security = new Security(symbol);
      }

      if (security.symbol === null || security === undefined) {
        security = new Security(symbol);
      }

      if (d) {
        security.yearHigh = d.week52high;
        security.yearLow = d.week52low;
        security.avgVolume = d.avg10Volume; // or avg30Volume
        // security.priorDayLast = d.last;
        this._securityDatastore.setSecurity(security);
        // console.info('Year High/Low set for symbol:', security.symbol)
      }
    } catch (e) {
      console.error('Error YearHighLowFetcher fetchOne', symbol, url, e);
    }

    done && done()
  }

  async fetchAll() {
    // 1. Get symbols list
    const symbols = []
    this._securityDatastore.forEach((s: Security) => {
      if (this.isValid(s.symbol)) { // Process only asccii
        symbols.push(s.symbol)
      }
    })

    let failCnt = 0;
    const SEG = 50
    for (let i = 0; i < symbols.length / SEG + 1; i++) {
      const validSymbols = symbols.slice(i * SEG, (i + 1) * SEG)
      if (validSymbols.length === 0) {
        break
      }

      const url = `https://cloud.iexapis.com/v1/stock/market/batch?symbols=${validSymbols.join(',')}&types=stats&token=sk_c8c8e8e9f317438ba6b65dc4894c37e5`
      try {
        const response = await rp(url)
        const data = JSON.parse(response)
        // console.info('IEX response:', data)
        for (const symbol in data) {
          const d = data[symbol].stats

          const security: Security = this._securityDatastore.getSecurity(symbol);
          if (security) { // set only if the symbol exists
            if (d) {
              security.yearHigh = d.week52high;
              security.yearLow = d.week52low;
              security.avgVolume = d.avg10Volume; // or avg30Volume
              this._securityDatastore.setSecurity(security);
            } else {
              console.error('Stats not found for symbol:', d.symbol)
            }
          }
        }
        failCnt = 0;
        // console.info('YearHighLow synced:', (i + 1) * SEG, '/', symbols.length)
      } catch (e) {
        console.error('Error YearHighLowFetcher fetchAll', (i + 1) * SEG, url, e)
        if (failCnt < 2) {
          await sleep(5000);
          i --;
          failCnt ++;
        }
      }
    }
  }
}

export = YearHighLowFetcher;
