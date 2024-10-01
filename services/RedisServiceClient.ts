import { createCluster, RedisClusterType } from 'redis';

import config = require('../config/Config');

import AlpacaHalt = require('../types/AlpacaHalt');

const _CHANNEL_REALTIME_DISCOVERY = 'CHANNEL_REALTIME_DISCOVERY';
const RECONNECT_INTERVAL = 5000;

class RedisServiceClient {
  connected:    boolean
  cluster!:     RedisClusterType
  reconnectTimerId!: NodeJS.Timeout | null;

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

  /**
   * ==========================================
   * ========== Symbol Allocation Info ========
   * ==========================================
   * 
   * _sym_alloc: {
   *    date: 'YYYY-MM-DD',
   *    info: {
   *        'A': 0,
   *        'B': 2,
   *        ...
   *        'Z': 1
   *    }
   * }
   */

  constructor() {
    this.connected = false;
  }

  async initClient() {
    const host = config.get('redisHost');
    const port = config.get('redisPort');

    try {
      this.cluster = createCluster({
        rootNodes: [
          {
            url: `redis://${host}:${port}`
          }
        ]
      })

      this.cluster.on('error', err => {
        console.log('Redis Event Error', err)
        this.connected = false
        this.reconnect();
      })
      this.cluster.on('end', () => {
        console.log('Redis Event End')
        this.connected = false
        this.reconnect();
      })
      this.cluster.on('connect', () => {
        console.log('Redis Event Connect')
      })
      this.cluster.on('ready', () => {
        console.log('Redis Event Ready')
        this.connected = true
      })
      this.cluster.on('reconnecting', () => {
        console.log('Redis Event Reconnecting')
      })

      await this.connect();
    } catch (e) {
      console.log('Redis Client Connection Error', e);
    }
  }

  async connect () {
    try {
      console.log(this.constructor.name, 'Connecting');
      await this.cluster.connect();
      this.connected = true;
    } catch (e) {
      console.log('Redis Client Connection Error', e);
    }
  }

  reconnect () {
    if (this.reconnectTimerId) {
      return;
    }
    this.reconnectTimerId = setTimeout(() => {
      this.reconnectTimerId = null;
      !this.connected && this.connect();
    }, RECONNECT_INTERVAL);
  }

  // async connect () {
  //   if (this.connected) {
  //     return Promise.resolve()
  //   } else {
  //     return new Promise((resolve, reject) => {
  //       let maxWaitCnt = 60
  //       const intervalId = setInterval(async () => {
  //         maxWaitCnt --
  //         if (this.connected) {
  //           clearInterval(intervalId)
  //           resolve(true)
  //         } else if (maxWaitCnt <= 0) {
  //           clearInterval(intervalId)
  //           reject('CONNECTION TIMEOUT')
  //         }
  //       }, 1000)
  //     })
  //   }
  // }

  async getSymbolData(symbol: string) {
    try {
      return JSON.parse(await this.cluster.GET(symbol));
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

      await this.cluster.SET(halt.symbol, JSON.stringify(symbolData));
    } catch (e) {
      console.log(this.constructor.name, 'Error', e);
    }
  }

  async getSymbolAllocationInfo() {
    try {
      return JSON.parse(await this.cluster.GET('_sym_alloc'));
    } catch (e) {
      return null;
    }
  }

  async persistSymbolAllocationInfo(data) {
    try {
      await this.cluster.SET('_sym_alloc', JSON.stringify(data));
    } catch (e) {
      console.log(this.constructor.name, 'persistSymbolAllocationInfo Error:', e);
    }
  }

  async publishRealtimeDiscovery(payload: any) {
    try {
      await this.cluster.publish(_CHANNEL_REALTIME_DISCOVERY, JSON.stringify(payload));
    } catch (e) {
      console.log(this.constructor.name, 'Error publishRealtimeDiscovery', e)
    }
  }
}

export default RedisServiceClient;
