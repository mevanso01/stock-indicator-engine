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
      return null;
    }
  }
}

export default DiscoveryRedisHandler;
