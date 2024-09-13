import { token } from 'brandi';
import Stream = require('stream');

import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisClient from '../services/DiscoveryRedisClient';

export const TOKENS = {
  rtStream: token<Stream.Transform>('rtStream'),
  redisServiceClient: token<RedisServiceClient>('redisServiceClient'),
  discoveryRedisClient: token<DiscoveryRedisClient>('discoveryRedisClient')
};
