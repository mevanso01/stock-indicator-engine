import DiscoveryRedisClient from '../services/DiscoveryRedisClient';

import { DiscoveryRedisUpdateMsg } from '../types/DiscoveryRedisUpdateMsg';


class DiscoveryRedisUpdaterHandler {
  private discoveryRedisClient: DiscoveryRedisClient;

  constructor() {
    console.log('Child Process running for DiscoveryRedisUpdaterHandler');

    // Register DiscoveryRedisClient in container
    this.discoveryRedisClient = new DiscoveryRedisClient();
    this.discoveryRedisClient.init();

    this.init();
  }

  init() {
    process.on('message', async (message: DiscoveryRedisUpdateMsg) => {
      this.discoveryRedisClient.storeData(message.symbol, message.field, message.data);
    });
  }
}

new DiscoveryRedisUpdaterHandler();
