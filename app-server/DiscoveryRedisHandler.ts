import { RedisClientType } from "@redis/client";
import DiscoveryRedisClient from "../services/DiscoveryRedisClient";

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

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
        for (const field of discoveryFields) {
          let value = null;
          try {
            value = JSON.parse(item[field]);
          } catch (e) {}
          parsedItem[field] = value;
        }
        result.push(parsedItem);
      }
    } catch (e) {
      console.log(this.constructor.name, 'getDiscoveryData Error:', e);
    }

    return result;
  }
}

export default DiscoveryRedisHandler;

const discoveryFields = [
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
  "m1",
  "m",
  "m1m",
  "m1w",
  "vw1m",
  "vw5m",
  "vw15m",
  "vw30m",
  "vw1h",
  "vw2h",
  "vw4h",
  "vw",
  "vw1W",
  "vw1M",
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
  "lht",
  "ud",
  "tc"
]