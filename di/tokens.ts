import { token } from 'brandi';
import Stream = require('stream');

import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisUpdater from '../app-worker/DiscoveryRedisUpdater'; 
import SecurityDatastore = require('../app-worker/SecurityDatastore');

export const TOKENS = {
  rtStream: token<Stream.Transform>('rtStream'),
  datastore: token<SecurityDatastore>('datastore'),
  redisServiceClient: token<RedisServiceClient>('redisServiceClient'),
  discoveryRedisUpdater: token<DiscoveryRedisUpdater>('discoveryRedisUpdater')
};
