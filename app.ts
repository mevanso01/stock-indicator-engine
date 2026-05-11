import dotenv = require('dotenv')
dotenv.config()

if (process.env.NEWRELIC) {
  require('newrelic');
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
