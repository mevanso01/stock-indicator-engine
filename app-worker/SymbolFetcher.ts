import SecurityDatastore = require("./SecurityDatastore");
import fetch from 'node-fetch';

import Security = require("../types/Security");
import { getSnapshotTickers, getSymbolDetail, getSymbolDetailNew } from '../services/Api';
import SiccodeMap = require("./SiccodeMap");
import createHttpAgent from '../utils/HttpAgent';
import { polygonRestHeaders, polygonRestUrl, resolvePolygonRestUrl } from '../utils/PolygonRest';

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

const agent = createHttpAgent();

class SymbolFetcher {
  _securityDatastore: SecurityDatastore;
  _siccodeMap: SiccodeMap;

  splitFetchfrequency: number;

  constructor(securityDatastore: SecurityDatastore, siccodeMap: SiccodeMap, config) {
    this._securityDatastore = securityDatastore;
    this._siccodeMap = siccodeMap;
    this.splitFetchfrequency = config.get("splitFetchFrequency")
  }

  async fetchAll() {
    let url = polygonRestUrl('/v3/reference/tickers?market=stocks&limit=1000');
    while (url) {
      try {
        const response = await fetch(url, {
          agent,
          headers: polygonRestHeaders
        });
        const data = await response.json();
        const symbolAllocator = DI_container.get(DI_TOKENS.symbolAllocator);
        if (data && Array.isArray(data.results)) {
          for (const item of data.results) {
            if (symbolAllocator.isMySymbol(item.ticker)) {
              let security = this._securityDatastore.getSecurity(item.ticker)
              if (!security) {
                security = new Security(item.ticker, item.name)
                this._securityDatastore.setSecurity(security)
              }
            }
          }
        }
        if (data?.next_url) {
          url = resolvePolygonRestUrl(data.next_url);
        } else {
          url = null;
        }
      } catch (e) {
        console.log('SymbolFetcher fetchAll: Error', e)
        url = null
        break;
      }
    }
  }

  async fetchAggregates() {
    const tickers = await getSnapshotTickers()
    if (Array.isArray(tickers)) {
      console.info('fetchAggregates - ', tickers.length)

      const symbolAllocator = DI_container.get(DI_TOKENS.symbolAllocator);

      tickers.forEach((t) => {
        if (symbolAllocator.isMySymbol(t.ticker)) {
          let security = this._securityDatastore.getSecurity(t.ticker)
          if (!security) {
            security = new Security(t.ticker)
          }
          if (t.lastTrade) {
            security.lastTradePrice = t.lastTrade.p
          }

          if (t.day) {
            security.VWAPTF("1d", t.day.vw)
          }

          if (security.lastTradePrice > 0 && security.VWAP["1d"] > 0) {
            security.VWAP_DISTTF("1d", parseFloat(((security.lastTradePrice - security.VWAP["1d"]) / security.VWAP["1d"] * 100).toFixed(2)));
          }

          this._securityDatastore.setSecurity(security)
        }
      })
    }
    
  }

  async fetchDetailsOld() {
    const groups = []
    let index = 0
    const STEP = 100
    let group = []
    this._securityDatastore.forEach(({ symbol }) => {
      if (index >= STEP) {
        groups.push(group)
        index = 0
        group = []
      }
      index = index + 1
      group.push(symbol)
    })
    if (group.length > 0) groups.push(group);

    for(let i = 0; i < groups.length; i ++) {
      await Promise.all(groups[i].map((symbol => {
        return getSymbolDetail(symbol).then(data_old => {
          const security = this._securityDatastore.getSecurity(symbol)
          if (data_old && data_old.symbol) {
            security.name = data_old.name;
            security.sector = data_old.sector
            security.industry = data_old.industry
            security.sic_code = data_old.sic;

            if (data_old.exchange === 'Nasdaq Global Select') {
              if (!Array.isArray(security.indices)) {
                security.indices = []
              }
              if (security.indices.indexOf('nasdaq') === -1) {
                security.indices.push('nasdaq')
              }
            }
          }
        })
      })))
      console.info('fetchDetails - ', groups[i].length)
    }
  }

  async fetchDetails() {
    const groups = []
    let index = 0
    const STEP = 100
    let group = []
    this._securityDatastore.forEach(({ symbol }) => {
      if (index >= STEP) {
        groups.push(group)
        index = 0
        group = []
      }
      index = index + 1
      group.push(symbol)
    })
    if (group.length > 0) groups.push(group);

    for(let i = 0; i < groups.length; i ++) {
      await Promise.all(groups[i].map((symbol => {
        return this.fetchDetailsOne(symbol)
      })))
      // console.info('fetchSicCode - ', groups[i].length)
    }

    this._securityDatastore.forEach(security => {
      this.classifyIndustry(security);
    })

    console.info('SymbolFetcher fetchDetails done');
  }

  classifyIndustry(security: Security) {
    if (this._siccodeMap.isADR(security.symbol)) {
      security.industry = "ADR";
      security.sector = security.industry;
    } else if (this._siccodeMap.isLeveragedETF(security.symbol)) {
      security.industry = "LEVERAGED ETF";
      security.sector = security.industry;
    } else if (this._siccodeMap.isETF(security.symbol)) {
      security.industry = "ETF";
      security.sector = security.industry;
    }
    if (!security.industry || !this._siccodeMap.compressIndustry(security.industry)) {
      security.sic_code = '9999';
      security.sic_desc = "";
      security.industry = "MISCELLANEOUS";
      security.sector = security.industry;
    }
    this._securityDatastore.setSecurity(security);
  }

  async fetchDetailsOne(symbol: string) {
    try {
      const data_new = await getSymbolDetailNew(symbol);
      const security: Security = this._securityDatastore.getSecurity(symbol)
      if (security && data_new && data_new['status'] === 'OK' && data_new['results']) {
        let result = data_new['results'];
        if (Array.isArray(data_new['results'])) {
          result = data_new['results'][0];
        }
        if (result) {
          security.name = result['name'];
          security.sic_code = result['sic_code'];
          security.sic_desc = result['sic_description'];
          security.list_date = result['list_date'];
          security.marketCap = result['market_cap'];
          const industry = this._siccodeMap.getIndustry(security.sic_code);
          if (industry) {
            security.industry = industry;
            security.sector = security.industry;
          }

          if (result['primary_exchange'] === 'XNAS') {
            if (!Array.isArray(security.indices)) {
              security.indices = []
            }
            if (security.indices.indexOf('nasdaq') === -1) {
              security.indices.push('nasdaq')
            }
          }
          this._securityDatastore.setSecurity(security);
        }
      }
    } finally {
      const security = this._securityDatastore.getSecurity(symbol);
      if (security) {
        this.classifyIndustry(security);
      }
    }
  }

  async fetchAggHistoryDetails() {
    const groups = []
    let index = 0
    const STEP = 100
    let group = []
    this._securityDatastore.forEach(( security ) => {
      if (index > STEP) {
        groups.push(group)
        index = 0
        group = []
      }
      index = index + 1
      group.push(security)
    })
    if (group.length > 0) groups.push(group);

    for(let i = 0; i < groups.length; i ++) {
      await Promise.all(groups[i].map((async (security: Security) => {
        await security.fetchAggHistoryDetails({
          fetchUVol: true
        });
      })))
    }
  }

  async fetchStockSplits() {
    const groups = []
    let index = 0
    const STEP = 100
    let group = []
    this._securityDatastore.forEach(( security ) => {
      if (index > STEP) {
        groups.push(group)
        index = 0
        group = []
      }
      index = index + 1
      group.push(security)
    })
    if (group.length > 0) groups.push(group);

    for(let i = 0; i < groups.length; i ++) {
      await Promise.all(groups[i].map((async security => {
        await security.fetchStockSplits();
      })))
    }
  }

  scheduleSplitFetch() {
    console.info("SymbolFetcher Split Fetch: frequency", this.splitFetchfrequency);
    return setInterval(async () => {
      console.info("SymbolFetcher Split Fetch: triggered");
      await this.fetchStockSplits();
    }, this.splitFetchfrequency)
  }
}

export = SymbolFetcher;
