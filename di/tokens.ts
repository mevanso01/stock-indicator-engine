import { token } from 'brandi';
import Stream = require('stream');

import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisClient from '../services/DiscoveryRedisClient';
import DiscoveryRedisUpdater from '../app-worker/DiscoveryRedisUpdater'; 
import SecurityDatastore = require('../app-worker/SecurityDatastore');
import SymbolAllocator from '../services/SymbolAllocator';

export const TOKENS = {
  datastore: token<SecurityDatastore>('datastore'),
  symbolAllocator: token<SymbolAllocator>('symbolAllocator'),
  rtStream: token<Stream.Transform>('rtStream'),
  redisServiceClient: token<RedisServiceClient>('redisServiceClient'),
  discoveryRedisClient: token<DiscoveryRedisClient>('discoveryRedisClient'),
  discoveryRedisUpdater: token<DiscoveryRedisUpdater>('discoveryRedisUpdater')
};
