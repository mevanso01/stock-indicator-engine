import { token } from 'brandi';

import Stream = require('stream');
import RedisServiceClient from '../services/RedisServiceClient';

export const TOKENS = {
  rtStream: token<Stream.Transform>('rtStream'),
  redisServiceClient: token<RedisServiceClient>('redisServiceClient')
};
