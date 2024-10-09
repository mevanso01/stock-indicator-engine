import dotenv = require('dotenv')
dotenv.config()

if (process.env.NEWRELIC) {
  require('newrelic');
}

if (process.env.SEVGTRACK) {
  // eslint-disable-next-line @typescript-eslint/no-var-requires
  const SegfaultHandler = require('segfault-handler');
  SegfaultHandler.registerHandler('segv-crash.log');
}

import config = require("./config/Config");

import initServer from "./app-server";
import initWorker from './app-worker';

const instanceType = config.get('instanceType');
if (instanceType === 'master') {
  initServer();
} if (instanceType === 'worker') {
  initWorker();
}
