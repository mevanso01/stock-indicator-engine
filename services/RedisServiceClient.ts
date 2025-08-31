import { createCluster, RedisClusterType } from 'redis';

import config = require('../config/Config');

import AlpacaHalt = require('../types/AlpacaHalt');

export const _CHANNEL_DISCOVERY_ZONE = 'CHANNEL_DISCOVERY_ZONE';
export const _CMD_WORKER_INIT = 'CMD_WORKER_INIT';
export const _CMD_TRADE_COUNT_UPDATE = 'CMD_TRADE_COUNT_UPDATE';

export const _CHANNEL_REALTIME_DISCOVERY = 'CHANNEL_REALTIME_DISCOVERY';
export const _CHANNEL_REALTIME_ALERT_DATA = 'CHANNEL_REALTIME_ALERT_DATA';

const RECONNECT_INTERVAL = 5000;

class RedisServiceClient {
  public connected:    Boolean

  public cluster!:     RedisClusterType
  private subscriber!:  RedisClusterType

  private hasSubscriber: boolean
  private reconnectTimerId!: NodeJS.Timeout | null;

  private callbacks: {
    [channel: string]: Array<(payload) => void>
  } = {}
  private subscribeHandlers: {
    [channel: string]: () => void
  } = {}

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
   *    lha: number           // Last Halt at: timestamp number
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

  constructor({
    hasSubscriber = false
  } = {}) {
    this.connected = false;
    this.hasSubscriber = hasSubscriber;
    this.subscribeHandlers[_CHANNEL_DISCOVERY_ZONE] = this.onMessageDiscoveryZone.bind(this);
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
        console.log(this.constructor.name, 'Redis Event Error', err)
        this.connected = false
        this.reconnect();
      })
      this.cluster.on('end', () => {
        console.log(this.constructor.name, 'Redis Event End')
        this.connected = false
        this.reconnect();
      })
      this.cluster.on('connect', () => {
        console.log(this.constructor.name, 'Redis Event Connect')
      })
      this.cluster.on('ready', () => {
        console.log(this.constructor.name, 'Redis Event Ready')
        this.connected = true
      })
      this.cluster.on('reconnecting', () => {
        console.log(this.constructor.name, 'Redis Event Reconnecting')
      })

      if (this.hasSubscriber) {
        this.subscriber = this.cluster.duplicate();

        this.subscriber.on('error', async err => {
          console.log(this.constructor.name, 'Redis Event Subscriber Error', err)
          await this.unsubscribeHandlers();
          this.reconnect();
        })
        this.subscriber.on('end', async () => {
          console.log(this.constructor.name, 'Redis Event Subscriber End')
          await this.unsubscribeHandlers();
          this.reconnect();
        })
        this.subscriber.on('connect', () => {
          console.log(this.constructor.name, 'Redis Event Subscriber Connect')
        })
        this.subscriber.on('ready', async () => {
          console.log(this.constructor.name, 'Redis Event Subscriber Ready')
        })
        this.subscriber.on('reconnecting', () => {
          console.log(this.constructor.name, 'Redis Event Subscriber Reconnecting')
        })
      }
      await this.connect();
    } catch (e) {
      console.log(this.constructor.name, 'Redis Client Connection Error', e);
    }
  }

  async connect () {
    try {
      console.log(this.constructor.name, 'Connecting...');

      await this.cluster.connect();
      if (this.hasSubscriber) {
        await this.subscriber.connect();
      }

      this.connected = true;
      console.log(this.constructor.name, 'Redis Connected!');

      if (this.hasSubscriber) {
        await this.unsubscribeHandlers();

        for (const channel in this.callbacks) {
          const item = this.callbacks[channel];
          if (Array.isArray(item) && item.length) {
            await this.subscriber.subscribe(channel, this.subscribeHandlers[channel]);
          }
        }
      }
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

  async unsubscribeHandlers() {
    for (const channel in this.callbacks) {
      const item = this.callbacks[channel];
      if (Array.isArray(item) && item.length) {
        try {
          await this.subscriber.unsubscribe(channel);
        } catch (e) {
          console.log(this.constructor.name, 'unsubscribeHandlers Error', e);
        }
      }
    }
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
        symbolData.lha = halt.timestamp.getTime();
      } else if (halt.isResume()) {
        symbolData.h = null;
      }

      await this.cluster.SET(halt.symbol, JSON.stringify(symbolData));
    } catch (e) {
      console.log(this.constructor.name, 'Error', e);
    }
  }

  subscribeChannel(channel: string, callback: (payload: any) => void) {
    let newlyAdded = false;
    if (!this.callbacks[channel]) {
      this.callbacks[channel] = [];
      newlyAdded = true;
    }
    this.callbacks[channel].push(callback);

    if (this.connected && newlyAdded) {
      this.subscriber.subscribe(channel, this.subscribeHandlers[channel]);
    }
  }

  onMessageDiscoveryZone(payload) {
    try {
      const parsed = JSON.parse(payload)
      this.callbacks[_CHANNEL_DISCOVERY_ZONE].forEach((fn) => {
        fn(parsed);
      })
    } catch (e) {
      console.log(this.constructor.name, 'onMessageChatBan Error', e)
    }
  }
}

export default RedisServiceClient;
