import OS = require('os-utils')
import {
  S3,
  CopyObjectCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  ListObjectsV2Command
} from '@aws-sdk/client-s3';
import os = require('os');
import path = require('path');
import { ChildProcess, fork } from 'child_process';
import moment = require('moment-timezone');
import socketio = require('socket.io');
import Stream = require('stream');
import { uniqBy } from 'lodash';

import config = require('../config/Config');

import Trade = require('../types/Trade');
import Aggregate = require('../types/Aggregate');
import TradePrice = require('../types/TradePrice');
import Security = require('../types/Security');
import AlpacaLULD = require('../types/AlpacaLULD');
import AlpacaHalt = require('../types/AlpacaHalt');

import SymbolAllocator from './SymbolAllocator';
import { PolygonCommand, PolygonEvent } from './PolygonProcessor';
import RedisServiceClient from '../services/RedisServiceClient';
import marketWatcher from '../services/MarketWatcher';

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';


const s3          = new S3({ region: 'us-east-1' });

const TEST_SYMBOLS        = process.env.TEST_SYMBOLS;
const DISCOVERY_FOLDER    = process.env.DISCOVERY_FOLDER;


class Server {
  app: any;
  polygonClient: ChildProcess = null;
  polygonStatus = null;
  symbolAllocator: SymbolAllocator = null;
  resetDate: Date;

  constructor(io: socketio.Server, app: any) {
    console.log('Server started ********************************');
    console.log('Number of Cores:', os.cpus().length)

    this.app = app;

    // Register RedisServiceClient in container
    const redisServiceClient = new RedisServiceClient();
    DI_container.bind(DI_TOKENS.redisServiceClient).toConstant(redisServiceClient);
    redisServiceClient.initClient();

    this.app.get('/status', async (req, res) => {
      const polygon_status = await marketWatcher.checkMarket()
      OS.cpuUsage((v) => {
        const free_memory = OS.freememPercentage()
        res.send({
          cpu_usage: v,
          free_memory,
          polygon: this.polygonStatus,
          market_open: marketWatcher.marketOpen,
          polygon_status,
          reset_date: this.resetDate ? this.resetDate.toUTCString() : 'null'
        })
      });
    })

    this.app.get('/api/stats', (req, res) => {
    });

    this.app.get('/api/discovery', async (req, res) => {
    });

    this.app.get('/api/sector/symbols/cnt', async (req, res) => {
    });

    this.app.get('/api/symbol_with_options', (req, res) => {
    })

    this.app.get('/api/stats/:symbol/summary', (req, res) => {
    });

    this.app.get('/api/stats/:symbol', (req, res) => {
    });

    this.app.get('/api/stats/symbol/cnt', (req, res) => {
    });

    this.app.get('/api/real-volume/:symbol/:timeframe', (req, res) => {
    });

    this.app.get('/api/money-flow/:symbol/:timeframe', (req, res) => {
    });

    this.app.get('/api/trade-count/:symbol/:timeframe', (req, res) => {
    });

    // TEST API to check agg saving
    this.app.post('/api/test_agg', (req, res) => {
    });

    // TEST API to check trade saving
    this.app.post('/api/test_trade', (req, res) => {
    });

    // TEST API to check Halt
    this.app.post('/api/test_halt', (req, res) => {
    });

    // TEST API to check LULD
    this.app.post('/api/test_luld', (req, res) => {
    });

    // TEST API to send Test alert
    this.app.post('/api/test_alert', (req, res) => {
    });

    this.app.post('/api/backup_discovery', async (req, res) => {
      this.backupDiscoveryData();
      res.send({
        status: 'success'
      })
    })

    this.app.post('/api/connect', async (req, res) => {
      const command: PolygonCommand = {
        t: 'Connect'
      }
      this.polygonClient && this.polygonClient.send(command);
      res.send({
        status: 'success'
      })
    })

    this.app.post('/api/reset', async (req, res) => {
      this.dailyReset()
      res.send({
        success: true
      })
    })

    this.app.post('/api/daily_reset', async (req, res) => {
      const date = new Date()
      if (date.getDay() < 6 && date.getDay() > 0) { // do not reset on saturday and sunday
        this.dailyReset()
      }
      res.send({
        success: true
      })
    })

    this.app.post('/api/discovery/update/backup-all', async (req, res) => {
      await this.backupDiscoveryJson();
      res.send({
        success: true
      })
    })

    this.app.post('/api/discovery/update/monthly-backup', async (req, res) => {
      await this.backupMonthlyDiscovery();
      res.send({
        success: true
      })
    })

    this.symbolAllocator = new SymbolAllocator();

    if (process.env.NODE_ENV === 'production') {
      this.init();
    }
  }

  async dailyReset() {
    this.resetDate = new Date()
    try {
      // this.cleanDiscoveryFiles();
    } catch (e) {
      console.info('Daily Reset Failed', e)
    }
  }

  async init() {
    this.resetDate = new Date()

    await this.symbolAllocator.allocate();
    this.initPolygon();

    // this.cleanDiscoveryFiles();
    this.scheduleDiscoveryBackup();
  }

  initPolygon() {
    console.log('STARTED LISTENING POLYGON');

    const handleTradeMessage = (trade) => {
      /**
        { ev: 'T',
          sym: 'KSS',
          i: 67401404,
          x: 12,
          p: 43.16,
          s: 50,
          c: [ 14, 37, 41 ],
          t: 1582572268791,
          z: 1 
        }
       */
    }

    const handleAggMessage = (agg) => {
      if (marketWatcher.marketOpen) { // receive only market open
      }
    }

    const handleHaltMessage = (data) => {
    }

    const handleLULDMessage = (data) => {
    }

    const handleStatus = (data) => {
      this.polygonStatus = data;
    }

    const forkProcess = () => {
      this.polygonClient = fork(path.resolve(__dirname, 'PolygonProcessor.js'));

      this.polygonClient.on('exit', () => {
        this.polygonClient = null;
        forkProcess();
      });

      this.polygonClient.on('message', (message: PolygonEvent) => {
        if (message.t === 'Status') {
          handleStatus(message.c);
        } else if (message.t === 'T') {
          handleTradeMessage(message.c);
        } else if (message.t === 'A') {
          handleAggMessage(message.c);
        } else if (message.t === 'S') {
          handleHaltMessage(message.c);
        } else if (message.t === 'L') {
          handleLULDMessage(message.c);
        }
      });
    }

    forkProcess();
  }

  receiveTradeMessage(trade: Trade) {
  }

  receiveAggregate(agg: Aggregate) {
  }

  async getDiscoveryData(timeframe = null) {
  }

  async loadDiscoveryBaseData() {
  }

  scheduleDiscoveryBackup() {
    this.initDiscoveryJsonUpdateProcess();
    this.scheduleDiscoveryJsonUpdate();
    this.scheduleMonthlyDiscoveryBackup();

    // Clean old disovery files every 24 hours
    // setInterval(() => {
    //   this.cleanDiscoveryFiles();
    // }, 24 * 60 * 60 * 1000);
  }

  initDiscoveryJsonUpdateProcess() {
  }

  scheduleDiscoveryJsonUpdate() {
  }

  async backupDiscoveryJson() {
  }

  scheduleMonthlyDiscoveryBackup() {
  }

  async backupMonthlyDiscovery() {
  }

  async backupDiscoveryData() {
  }

  async cleanDiscoveryFiles() {
  }
}

export = Server;
