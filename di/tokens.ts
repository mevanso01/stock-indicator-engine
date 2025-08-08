import { token } from 'brandi';
import Stream = require('stream');

import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisClient from '../services/DiscoveryRedisClient';
import DiscoveryRedisUpdater from '../app-worker/DiscoveryRedisUpdater'; 
import SecurityDatastore = require('../app-worker/SecurityDatastore');
import SymbolAllocator from '../services/SymbolAllocator';
import MasterRedisMessageQueue from '../app-server/redis-message-queue';
import WorkerRedisMessageQueue from '../app-worker/redis-message-queue';

export const TOKENS = {
  datastore: token<SecurityDatastore>('datastore'),
  symbolAllocator: token<SymbolAllocator>('symbolAllocator'),
  rtStream: token<Stream.Transform>('rtStream'),
  rtAlertStream: token<Stream.Transform>('rtAlertStream'),
  redisServiceClient: token<RedisServiceClient>('redisServiceClient'),
  redisMessageQueue: token<MasterRedisMessageQueue | WorkerRedisMessageQueue>('redisMessageQueue'),
  discoveryRedisClient: token<DiscoveryRedisClient>('discoveryRedisClient'),
  discoveryRedisUpdater: token<DiscoveryRedisUpdater>('discoveryRedisUpdater')
};
