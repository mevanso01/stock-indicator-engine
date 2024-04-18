import { createClient, RedisClientType } from 'redis';

import config = require('../config/Config');

import AlpacaHalt = require('../types/AlpacaHalt');

class RedisServiceClient {
  connected:    boolean
  client!:      RedisClientType

  /**
   * ==========================================
   * ================ Halt DATA ===============
   * ==========================================
   * 
   * <symbol>: {
   *    h: {
   *      ts: number          // Timestamp
   *      sc: string          // Status code
   *      rc: string          // Reason code
   *    }
   *    lht: number           // Last Halt at: timestamp number
   * }
   */


  constructor() {
    this.connected = false;
  }

  async initClient() {
    const host = config.get('redisHost');
    const port = config.get('redisPort');

    this.client = createClient({
      url: `redis://${host}:${port}`
    })

    this.client.on('error', err => {
      console.log('Redis Event Error', err)
      this.connected = false
    })
    this.client.on('end', () => {
      console.log('Redis Event End')
      this.connected = false
    })
    this.client.on('connect', () => {
      console.log('Redis Event Connect')
    })
    this.client.on('ready', () => {
      console.log('Redis Event Ready')
      this.connected = true
    })
    this.client.on('reconnecting', () => {
      console.log('Redis Event Reconnecting')
    })

    try {
      await this.client.connect();
    } catch (e) {
      console.log('Redis Client Connection Error', e);
    }
  }

  async connect () {
    if (this.connected) {
      return Promise.resolve()
    } else {
      return new Promise((resolve, reject) => {
        let maxWaitCnt = 60
        const intervalId = setInterval(async () => {
          maxWaitCnt --
          if (this.connected) {
            clearInterval(intervalId)
            resolve(true)
          } else if (maxWaitCnt <= 0) {
            clearInterval(intervalId)
            reject('CONNECTION TIMEOUT')
          }
        }, 1000)
      })
    }
  }

  async getSymbolData(symbol: string) {
    try {
      return JSON.parse(await this.client.GET(symbol));
    } catch (e) {
      return null;
    }
  }

  async persistHalt(halt: AlpacaHalt) {
    try {
      const symbolData = await this.getSymbolData(halt.symbol) || {};

      if (halt.isHalt()) {
        symbolData.h = {
          sc: halt.statusCode,
          rc: halt.reasonCode,
          ts: halt.timestamp.getTime()
        };
        symbolData.lht = halt.timestamp.getTime();
      } else if (halt.isResume()) {
        symbolData.h = null;
      }

      await this.client.SET(halt.symbol, JSON.stringify(symbolData));
    } catch (e) {
      console.log(this.constructor.name, 'Error', e);
    }
  }
}

const redisServiceClient = new RedisServiceClient()

export default redisServiceClient;
