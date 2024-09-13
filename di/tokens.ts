import { token } from 'brandi';
import Stream = require('stream');

import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisUpdater from '../app/DiscoveryRedisUpdater'; 

export const TOKENS = {
  rtStream: token<Stream.Transform>('rtStream'),
  redisServiceClient: token<RedisServiceClient>('redisServiceClient'),
  discoveryRedisUpdater: token<DiscoveryRedisUpdater>('discoveryRedisUpdater')
};
