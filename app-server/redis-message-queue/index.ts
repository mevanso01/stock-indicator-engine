import RedisServiceClient, { _CHANNEL_DISCOVERY_ZONE, _CMD_WORKER_INIT } from "../../services/RedisServiceClient";

import { TOKENS as DI_TOKENS, container as DI_container } from '../../di';

class RedisMessageQueue {
  private redisServiceClient: RedisServiceClient;

  constructor() {
    this.redisServiceClient = DI_container.get(DI_TOKENS.redisServiceClient);
  }

  async publishWorkerInit() {
    if (!this.redisServiceClient.connected) {
      return null;
    }
    try {
      const payload = {
        cmd: _CMD_WORKER_INIT
      }
      await this.redisServiceClient.cluster.publish(_CHANNEL_DISCOVERY_ZONE, JSON.stringify(payload));
    } catch (e) {
      console.log(this.constructor.name, 'Error publishWorkerInit', e)
    }
  }
}

export default RedisMessageQueue;
