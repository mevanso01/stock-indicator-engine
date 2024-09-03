import { token } from 'brandi';

import Stream = require('stream');

export const TOKENS = {
  rtStream: token<Stream.Transform>('rtStream')
};
