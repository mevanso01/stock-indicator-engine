import RedisServiceClient, {
  _CHANNEL_DISCOVERY_ZONE,
  _CHANNEL_REALTIME_ALERT_DATA,
  _CHANNEL_REALTIME_DISCOVERY,
  _CMD_TRADE_COUNT_UPDATE,
  _CMD_WORKER_INIT
} from "../../services/RedisServiceClient";

import { TOKENS as DI_TOKENS, container as DI_container } from '../../di';

class RedisMessageQueue {
  private redisServiceClient: RedisServiceClient;

  constructor() {
    this.redisServiceClient = DI_container.get(DI_TOKENS.redisServiceClient);
  }

  async publishRealtimeDiscovery(payload: any) {
    if (!this.redisServiceClient.connected) {
      return null;
    }
    try {
      await this.redisServiceClient.cluster.publish(_CHANNEL_REALTIME_DISCOVERY, JSON.stringify(payload));
      console.log("=====", "RealtimeAlert Sent", payload?.length);
    } catch (e) {
      console.log(this.constructor.name, 'Error publishRealtimeDiscovery', e)
    }
  }

  async publishRealtimeAlertData(payload: any) {
    if (!this.redisServiceClient.connected) {
      return null;
    }
    try {
      await this.redisServiceClient.cluster.publish(_CHANNEL_REALTIME_ALERT_DATA, JSON.stringify(payload));
    } catch (e) {
      console.log(this.constructor.name, 'Error publishRealtimeAlertData', e)
    }
  }

  async publishTradeCountForLastMonth(payload: any) {
    if (!this.redisServiceClient.connected) {
      return null;
    }
    const command = {
      cmd: _CMD_TRADE_COUNT_UPDATE,
      content: payload
    }
    try {
      await this.redisServiceClient.cluster.publish(_CHANNEL_DISCOVERY_ZONE, JSON.stringify(command))
    } catch (e) {
      console.log(this.constructor.name, 'Error publishTradeCountForLastMonth', e)
    }
  }

  onSymbolAllocation(callback: () => void) {
    this.redisServiceClient.subscribeChannel(_CHANNEL_DISCOVERY_ZONE, (payload) => {
      const { cmd, content } = payload;
      if (cmd === _CMD_WORKER_INIT) {
        callback();
      }
    });
  }
}

export default RedisMessageQueue;
