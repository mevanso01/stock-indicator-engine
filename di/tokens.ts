import { token } from 'brandi';
import Stream = require('stream');

import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisUpdater from '../app/DiscoveryRedisUpdater'; 
import SecurityDatastore = require('../app/SecurityDatastore');

export const TOKENS = {
  rtStream: token<Stream.Transform>('rtStream'),
  datastore: token<SecurityDatastore>('datastore'),
  redisServiceClient: token<RedisServiceClient>('redisServiceClient'),
  discoveryRedisUpdater: token<DiscoveryRedisUpdater>('discoveryRedisUpdater')
};
