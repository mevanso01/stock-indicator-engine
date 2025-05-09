import moment = require("moment-timezone");

import DiscoveryRedisClient from "../services/DiscoveryRedisClient";
import marketWatcher from "../services/MarketWatcher";

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

const TEST_SYMBOLS = process.env.TEST_SYMBOLS;


class DiscoveryRedisHandler {
  private discoveryRedisClient: DiscoveryRedisClient;

  constructor() {
    this.discoveryRedisClient = DI_container.get(DI_TOKENS.discoveryRedisClient);
  }

  async resetStore() {
    if (!this.discoveryRedisClient.connected) {
      return;
    }
    try {
      await this.discoveryRedisClient.client.flushAll();
    } catch (e) {
      console.log(this.constructor.name, 'resetStore Error:', e);
    }
  }

  async getDiscoveryData() {
    if (!this.discoveryRedisClient.connected) {
      return [];
    }

    const test_symbols = (TEST_SYMBOLS || 'TEST').split(',')
    const result = [];
    try {
      const client = this.discoveryRedisClient.client;
      const symbols = await client.keys('sym-*');

      const multi = this.discoveryRedisClient.client.multi();
      for (const symbol of symbols) {
        multi.hGetAll(symbol);
      }

      const data = await multi.exec();

      for (const item of data) {
        const parsedItem = {};
        for (const field of DISCOVERY_FIELDS) {
          let value = null;
          try {
            value = JSON.parse(item[field]);
          } catch (e) {}
          parsedItem[field] = value;
        }

        const symbol = parsedItem['s'] || "";
        const avgVolume = parsedItem['av'] || 0;
        let list_date = null;
        let hasTradeToday = false;
        try {
          list_date = JSON.parse(item['ld']);
        } catch (e) {}
        try {
          hasTradeToday = JSON.parse(item['ht']);
        } catch (e) {}

        let should_include = false
        if (test_symbols.indexOf(symbol) < 0 &&
          symbol &&
          !symbol.includes("=") &&
          !symbol.includes("+") &&
          !symbol.includes("-")) {
          if (!marketWatcher.marketOpen) { // Only return symbols with the valid avgVolume
            should_include = true
          } else if (avgVolume > 0 || hasTradeToday) {
            should_include = true;
          } else {
            if (list_date) {
              if (moment(new Date()).subtract(1, 'month').isBefore(moment.utc(list_date))) {
                should_include = true;
              }
            }
          }
        }
        if (should_include) {
          result.push(parsedItem);
        }
      }
    } catch (e) {
      console.log(this.constructor.name, 'getDiscoveryData Error:', e);
    }

    return result;
  }

  // Only for money flow, real volume and trade count
  async getExtraData(symbol: string, timeframe: string, type: 'moneyflow' | 'realvolume' | 'tradecount') {
    if (!type) {
      return [];
    }
    if (!this.discoveryRedisClient.connected) {
      return [];
    }

    let redisField;
    if (type === 'moneyflow') {
      redisField = 'mfh';
    } else if (type === 'realvolume') {
      redisField = 'rvh';
    } else if (type === 'tradecount') {
      redisField = 'tch';
    }

    let result = [];
    try {
      const data = await this.discoveryRedisClient.client.hGet(`sym-${symbol}`, redisField);

      const value = JSON.parse(data);

      if (value?.[timeframe]) {
        result = value[timeframe];
      } else {
        result = value;
      }
    } catch (e) {
      console.log(this.constructor.name, 'getExtraData Error:', symbol, timeframe, type, e);
    }

    return result;
  }

  async getTotalSymbolCount(): Promise<number> {
    if (!this.discoveryRedisClient.connected) {
      return null;
    }

    let result: number;
    try {
      const data = await this.discoveryRedisClient.client.keys('sym-*');

      if (Array.isArray(data)) {
        result = data.length;
      }
    } catch (e) {
      console.log(this.constructor.name, 'getTotalSymbolCount Error:', e);
    }

    return result;
  }

  async getSymbolCountPerIndustry() {
    if (!this.discoveryRedisClient.connected) {
      return {};
    }

    const industries = {};
    try {
      const client = this.discoveryRedisClient.client;
      const symbols = await client.keys('sym-*');

      const multi = client.multi();
      for (const symbol of symbols) {
        multi.hGet(symbol, 'i');
      }

      const data = await multi.exec();

      for (const item of data) {
        let parsedItem = null;
        try {
          parsedItem = JSON.parse(item as string);
        } catch (e) {}
        if (!industries[parsedItem]) {
          industries[parsedItem] = 0;
        }
        industries[parsedItem] ++;
      }
    } catch (e) {
      console.log(this.constructor.name, 'getSymbolCountPerIndustry Error:', e);
    }

    return industries;
  }
}

export default DiscoveryRedisHandler;

const DISCOVERY_FIELDS = [
  "s",
  "c",
  "l",
  "p",
  "v",
  "av",
  "hc",
  "lc",
  "lh",
  "ll",
  "pl",
  "m240",
  "m120",
  "m60",
  "m30",
  "m15",
  "m5",
  "m3",
  "m1",
  "m",
  "m1m",
  "m1w",
  "vw1m",
  "vw3m",
  "vw5m",
  "vw15m",
  "vw30m",
  "vw1h",
  "vw2h",
  "vw4h",
  "vw",
  "vw1W",
  "vw1M",
  "vws",
  "u1m",
  "u3m",
  "u5m",
  "u15m",
  "u30m",
  "u1h",
  "u2h",
  "u4h",
  "u",
  "u1W",
  "u1M",
  "e",
  "f",
  "sr",
  "t",
  "n",
  "g",
  "z",
  "tr",
  "st",
  "mf",
  "rv",
  "h",
  "lha",
  "ud",
  "tc"
]

const TIMEFRAMES_IN_ORDER = ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m']