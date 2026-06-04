import { createClient, RedisClientType } from 'redis';
import * as _ from 'lodash';

import config = require('../config/Config');


class DiscoveryRedisClient {
  connected:    boolean
  client:       RedisClientType

  buffer: {
    [symbol: string]: {
      [key: string]: string
    }
  };

  constructor () {
    this.connected = false;

    this.buffer = {};

    setInterval(() => {
      this.flushMultiCommands();
    }, 3000);
  }

  async init () {
    const host = config.get('discoveryRedisHost');
    const port = config.get('discoveryRedisPort');

    try {
      this.client = createClient({
        url: `redis://${host}:${port}`
      })

      this.client.on('error', err => {
        console.log(this.constructor.name, 'Redis Event Error', err)
        this.connected = false
      })
      this.client.on('end', () => {
        console.log(this.constructor.name, 'Redis Event End')
        this.connected = false
      })
      this.client.on('connect', () => {
        console.log(this.constructor.name, 'Redis Event Connect')
      })
      this.client.on('ready', () => {
        console.log(this.constructor.name, 'Redis Event Ready')
        this.connected = true
      })
      this.client.on('reconnecting', () => {
        console.log(this.constructor.name, 'Redis Event Reconnecting')
      })

      console.log(this.constructor.name, 'Connecting', host, port);
      this.client.connect();
    } catch (e) {
      console.log(this.constructor.name, 'Redis Client Connection Failure', e)
    }
  }

  async flushMultiCommands () {
    if (!this.connected) {
      return;
    }

    const bufferBackup = this.buffer;

    this.buffer = {};

    try {
      const multi = this.client.multi();

      // let commandsCnt = 0;

      for (const symbol in bufferBackup) {
        const symbolData = bufferBackup[symbol];
        for (const field in symbolData) {
          if (symbol && field && ['string', 'number'].includes(typeof symbolData[field])) {
            multi.hSet(`sym-${symbol}`, field, symbolData[field])
            // commandsCnt ++;
          }
        }
      }

      // console.log('Redis Flushing', commandsCnt, new Date());
      await multi.exec();
      // console.log('Redis Done    ', commandsCnt, new Date());
    } catch (e) {
      console.log(this.constructor.name, 'Error flushMultiCommands', e);

      this.buffer = _.merge(bufferBackup, this.buffer);
    }
  }

  storeData (symbol: string, field: string, data: any) {
    if (!this.buffer[symbol]) {
      this.buffer[symbol] = {};
    }
    this.buffer[symbol][field] = JSON.stringify(data);
  }

  async getSymbolData(symbol: string, field?: string): Promise<Record<string, any> | null> {
    if (!this.connected) {
      return null;
    }
    try {
      const key = `sym-${symbol}`;
      if (field) {
        const raw = await this.client.hGet(key, field);
        if (raw == null) {
          return null;
        }
        try {
          return { [field]: JSON.parse(raw) };
        } catch (e) {
          return { [field]: raw };
        }
      }
      const raw = await this.client.hGetAll(key);
      if (!raw || Object.keys(raw).length === 0) {
        return null;
      }
      const parsed: Record<string, any> = {};
      for (const f of Object.keys(raw)) {
        try {
          parsed[f] = JSON.parse(raw[f]);
        } catch (e) {
          parsed[f] = raw[f];
        }
      }
      return parsed;
    } catch (e) {
      console.log(this.constructor.name, 'getSymbolData Error:', symbol, e);
      return null;
    }
  }
}

export default DiscoveryRedisClient;
