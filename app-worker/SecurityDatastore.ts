// _Map is prefixed with an underscore so it doesn't conflict with Map,
// once Node has a working version of Map.  Right now, Node doesn't
// support any of the properties/methods I need for iterating.
import _Map = require("collections/map");
import {
  S3,
  GetObjectCommand
} from '@aws-sdk/client-s3';

import marketWatcher from '../services/MarketWatcher';
import SymbolAllocator from "../services/SymbolAllocator";
import SecuritySet = require('./SecuritySet');
import Security = require("../types/Security");

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

const s3 = new S3({ region: 'us-east-1' });

class SecurityDatastore {
  _symbolsToSecurities: _Map<string, Security> = new _Map<string, Security>();
  _options: _Map<string, any> = new _Map<string, any>();    // used for options data
  _symbols: _Map<string, any> = new _Map<string, any>();    // used for float, short_ratio data
  _resetDate: any;

  _monthlyBaseData: Array<SecuritySet> = [];
  _monthlyBaseDataMap: _Map<string, SecuritySet> = new _Map<string, SecuritySet>();
  _monthlyBaseKey = '';
  _weeklyBaseKey = '';

  symbolAllocator: SymbolAllocator;

  constructor() {
    this._resetDate = new Date();
    this.symbolAllocator = DI_container.get(DI_TOKENS.symbolAllocator);
    this.fetch52wkData();
  }

  reset() {
    this.forEach(security => {
      security.highCount = 0;
      security.lowCount = 0;
      security.lastHistory = [];

      // Init latestHigh and low
      security.latestHigh = null
      security.latestLow = null
      if (security.symbol === 'TEST') {
        security.priorDayLast = 10
        security.lastTradePrice = 10
      }
      this.setSecurity(security)
    });
    this._options.clear();
    this._symbols.clear();

    this._monthlyBaseData = [];
    this._monthlyBaseDataMap.clear();

    this._resetDate = new Date();
  }

  fetch52wkData() {
    this._options.clear();
    this._symbols.clear();

    const getCommand1 = new GetObjectCommand({
      Bucket: "52highandlows",
      Key: "options.json"
    })
    s3.send(getCommand1)
      .then(async data => {
        let json = {};
        try {
          json = JSON.parse(await data.Body.transformToString());
        } catch (error) {
          json = {};
        }
        if (json['results'] && json['results']['record']) {
          for (let i = 0 ; i < json['results']['record'].length ; i ++) {
            const item = json['results']['record'][i];
            const symbol = item['underlyingSymbol'][0];
            if (!this._options.has(symbol)) {
              this._options.set(symbol, []);
            }
            const opts = this._options.get(symbol);
            if (opts) {
              opts.push(item);
              this._options.set(symbol, opts)
            }
          }
        }
      })
      .catch(err => {
        console.log(`OptionsFetch: ${err}`);
      })

    const getCommand2 = new GetObjectCommand({
      Bucket: "52highandlows",
      Key: "symbols.json"
    })
    s3.send(getCommand2)
      .then(async data => {
        let json = [];
        try {
          json = JSON.parse(await data.Body.transformToString());
        } catch (error) {
          json = [];
        }
        for (let i = 0 ; i < json.length ; i ++) {
          const item = json[i];
          const symbol = item['symbol'];
          this._symbols.set(symbol, item)

          const security = this.getSecurity(symbol);
          if (security) {
            security.shortRatio = this.getShortRatio(symbol);
            if (!security.float) {
              security.float = this.getFloat(symbol);
            }
          }
        }
      })
      .catch(err => {
        console.log(`SymbolsFetch: ${err}`);
      })
  }

  getTotalCount() {
    return this._symbolsToSecurities.length;
  }

  getSecurity(symbol: string) {
    if (this._symbolsToSecurities.has(symbol)) {
      return this._symbolsToSecurities.get(symbol);
    } else {
      return null;
    }
  }

  setSecurity(security: Security) {
    if (this.symbolAllocator.isMySymbol(security.symbol)) {
      this._symbolsToSecurities.set(security.symbol, security);
    }
  }

  forEach(callback: (security: Security) => void) {
    this._symbolsToSecurities.forEach(callback);
  }

  loadDefaultSymbols(config) {
    config.get("defaultSymbols").forEach(symbol => {
      if (this.symbolAllocator.isMySymbol(symbol)) {
        this._symbolsToSecurities.add(new Security(symbol), symbol);
      }
    });

    const symbolsWithNames: any = config.get("defaultSymbolsWithNames");

    Object.keys(symbolsWithNames)
      .filter(symbol => this.symbolAllocator.isMySymbol(symbol))
      .map(symbol => {
        return new Security(symbol, symbolsWithNames[symbol]);
      })
      .forEach(this.setSecurity.bind(this));
  }

  hasOptions(symbol) {
    return this._options.has(symbol);
  }

  getSymbolsWithOptions() {
    return Array.from(this._options.keys());
  }

  getFloat(symbol) {
    if (!this._symbols.has(symbol)) {
      return 0;
    }
    const item = this._symbols.get(symbol);
    return item.float12 || item.float || 0;
  }

  getShortRatio(symbol) {
    if (!this._symbols.has(symbol)) {
      return 0;
    }
    const item = this._symbols.get(symbol);
    return item.short_ratio || 0;
  }

  getLastNewsAt(symbol) {
    const security = this.getSecurity(symbol);
    if (!security) {
      return null;
    }
    return security.lastNewsAt || null;
  }

  addMonthlyBaseData(key: string, data: Array<any>) {
    const securitySet = new SecuritySet(key, data);
    this._monthlyBaseData.push(securitySet);
    const keyDate = securitySet.getDate();
    this._monthlyBaseDataMap.set(keyDate, securitySet);
  }

  getWeeklyBaseData() {
    return this._monthlyBaseData.filter(ss => ss.s3Key === this._weeklyBaseKey)[0];
  }

  getMonthlyBaseData() {
    return this._monthlyBaseData.filter(ss => ss.s3Key === this._monthlyBaseKey)[0];
  }

  updateTradeCountForLastMonth(content) {
    const { symbol, date, data } = content;
    const sset = this._monthlyBaseDataMap.get(date);
    if (sset) {
      const security = sset.getSecurity(symbol);
      if (security) {
        for (const key in data) {
          security[key] = data[key];
        }
        sset.setSecurity(security);
      }
    }
  }

  initScheduledUpdate() {
    // 1 minute interval
    setInterval(() => {
      if (marketWatcher.marketOpen) {
        this.forEach(security => {
          security.performScheduledUpdate();
        });
      }
    }, 1000 * 60);
  }
}

export = SecurityDatastore;
