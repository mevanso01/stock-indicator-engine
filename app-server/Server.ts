import OS = require('os-utils')
import os = require('os');
import path = require('path');
import { ChildProcess, fork } from 'child_process';
import moment = require('moment-timezone');
import socketio = require('socket.io');
import {
  S3,
  GetObjectCommand,
  CopyObjectCommand,
  DeleteObjectsCommand,
  ListObjectsV2Command
} from '@aws-sdk/client-s3';

import SecurityDatastore = require('../app-worker/SecurityDatastore');

import config = require('../config/Config');

import { PolygonCommand, PolygonEvent } from './PolygonProcessor';
import DiscoveryRedisHandler from './DiscoveryRedisHandler';
import RedisMessageQueue from './redis-message-queue';

import SymbolAllocator from '../services/SymbolAllocator';
import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisClient from '../services/DiscoveryRedisClient';
import marketWatcher from '../services/MarketWatcher';

import { DiscoveryJsonUpdateCommand } from '../types/DiscoveryJsonUpdateMsg';

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

const s3 = new S3({ region: 'us-east-1' });

const DISCOVERY_FOLDER = process.env.DISCOVERY_FOLDER;


class Server {
  app: any;
  resetDate: Date;

  securityDatastore: SecurityDatastore;

  polygonClient: ChildProcess = null;
  polygonStatus = null;

  redisMessageQueue: RedisMessageQueue;
  discoveryRedisHandler: DiscoveryRedisHandler;
  symbolAllocator: SymbolAllocator = null;
  eventStreamer: EventStreamer = null;

  discoveryJsonUpdateProcess: ChildProcess = null;
  hasChangesForDiscoveryJsonUpdate = false;
  hasChangesForMonthlyDiscoveryBackup = false;
  lastCDNInvalidationTimeStamp: number = null;

  constructor(io: socketio.Server, app: any) {
    console.log('Server started ********************************');
    console.log('Number of Cores:', os.cpus().length)

    this.app = app;

    // Register RedisServiceClient in container
    const redisServiceClient = new RedisServiceClient({ hasSubscriber: true });
    DI_container.bind(DI_TOKENS.redisServiceClient).toConstant(redisServiceClient);
    redisServiceClient.initClient();

    // Register DiscoveryRedisClient in container
    const discoveryRedisClient = new DiscoveryRedisClient();
    DI_container.bind(DI_TOKENS.discoveryRedisClient).toConstant(discoveryRedisClient);
    discoveryRedisClient.init();

    // Register SymbolAllocator
    this.symbolAllocator = new SymbolAllocator();
    DI_container.bind(DI_TOKENS.symbolAllocator).toConstant(this.symbolAllocator);

    // Register SecurityDatastore in container
    this.securityDatastore = new SecurityDatastore();
    DI_container.bind(DI_TOKENS.datastore).toConstant(this.securityDatastore);

    // Register RedisMessageQueue in container
    this.redisMessageQueue = new RedisMessageQueue();
    DI_container.bind(DI_TOKENS.redisMessageQueue).toConstant(this.redisMessageQueue);

    // Init Event streamer
    // this.eventStreamer = new KafkaStreamer();

    // Init DiscoveryRedisHandler
    this.discoveryRedisHandler = new DiscoveryRedisHandler();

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
      res.send('OK');
    });

    this.app.get('/api/discovery', async (req, res) => {
      const timeframe = req.query?.tf;
      const data = await this.getDiscoveryData(timeframe);
      res.send(data);
    });

    // TODO: to be removed
    this.app.get('/api/sector/symbols/cnt', async (req, res) => {
      const industries = await this.discoveryRedisHandler.getSymbolCountPerIndustry();
      res.send(industries);
    });

    this.app.get('/api/symbol_with_options', (req, res) => {
      res.send(this.securityDatastore.getSymbolsWithOptions());
    });

    this.app.get('/api/stats/symbol/cnt', async (req, res) => {
      // console.info('GET stats symbol count:', req.params.symbol)
      const totalCount = await this.discoveryRedisHandler.getTotalSymbolCount();
      res.send({
        total: totalCount
      });
    });

    // TODO: to be removed
    this.app.get('/api/real-volume/:symbol/:timeframe', async (req, res) => {
      const { symbol, timeframe } = req.params;
      console.info('GET symbol real volume:', symbol)
      const response = {
        success: false
      }
      try {
        const data = await this.discoveryRedisHandler.getExtraData(symbol, timeframe, 'realvolume');
        response.success = true;
        response['data'] = data;
      } catch (e) {}
      res.send(response);
    });

    // TODO: to be removed
    this.app.get('/api/money-flow/:symbol/:timeframe', async (req, res) => {
      const { symbol, timeframe } = req.params;
      console.info('GET symbol money flow:', symbol)
      const response = {
        success: false
      }
      try {
        const data = await this.discoveryRedisHandler.getExtraData(symbol, timeframe, 'moneyflow');
        response.success = true;
        response['data'] = data;
      } catch (e) {}
      res.send(response);
    });

    // TODO: to be removed
    this.app.get('/api/trade-count/:symbol/:timeframe', async (req, res) => {
      const { symbol, timeframe } = req.params;
      console.info('GET symbol trade count:', symbol)
      const response = {
        success: false
      }
      try {
        const data = await this.discoveryRedisHandler.getExtraData(symbol, timeframe, 'tradecount');
        response.success = true;
        response['data'] = data;
      } catch (e) {}
      res.send(response);
    });

    // TEST API to check agg saving
    this.app.post('/api/test_agg', (req, res) => {
      // TODO:
      res.send('OK')
    });

    // TEST API to check trade saving
    this.app.post('/api/test_trade', (req, res) => {
      // TODO:
      res.send('OK')
    });

    // TEST API to check Halt
    this.app.post('/api/test_halt', (req, res) => {
      // TODO:
      res.send('OK')
    });

    // TEST API to check LULD
    this.app.post('/api/test_luld', (req, res) => {
      // TODO:
      res.send('OK')
    });

    // TEST API to send Test alert
    this.app.post('/api/test_alert', (req, res) => {
      // TODO:
      res.send('OK')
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
      res.send('OK')
    })

    setTimeout(() => {
      this.init();
    }, 10 * 1000);
  }

  async dailyReset() {
    this.resetDate = new Date()
    try {
      this.symbolAllocator.reset();
      this.securityDatastore.reset();
      this.securityDatastore.fetch52wkData();

      await this.symbolAllocator.allocate();
      if (this.symbolAllocator.isNewlyAllocated) {
        await this.discoveryRedisHandler.resetStore();
        await this.redisMessageQueue.publishWorkerInit();
      }

      // this.cleanDiscoveryFiles();
    } catch (e) {
      console.info('Daily Reset Failed', e)
    }
  }

  async init() {
    this.resetDate = new Date()

    // const numWorkers = config.get('numWorkers');
    // this.eventStreamer.prepareChannels(numWorkers);

    await this.symbolAllocator.allocate();
    if (this.symbolAllocator.isNewlyAllocated) {
      await this.discoveryRedisHandler.resetStore();
      await this.redisMessageQueue.publishWorkerInit();
    }

    await this.loadDiscoveryBaseData();

    // this.initPolygon();
    this.listenTradeCountUpdate();

    // this.cleanDiscoveryFiles();
    this.scheduleDiscoveryBackup();
  }

  initPolygon() {
    console.log('STARTED LISTENING POLYGON');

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
        let channelId;
        let key;
        if (message.t === 'Status') {
          handleStatus(message.c);
          key = 'Status';
        } else if (message.t === 'T' || message.t === 'A') {
          channelId = this.symbolAllocator.getWorkerId(message.c.sym);
          key = message.c.sym;
        } else if (message.t === 'S' || message.t === 'L') {
          channelId = this.symbolAllocator.getWorkerId(message.c.S);
          key = message.c.S;
        }
        this.eventStreamer.emit(channelId, message, key);
      });
    }

    forkProcess();
  }

  listenTradeCountUpdate() {
    this.redisMessageQueue.onTradeCountUpdate(content => {
      this.securityDatastore.updateTradeCountForLastMonth(content);
    })
  }

  async getDiscoveryData(timeframe = null) {
    return this.discoveryRedisHandler.getDiscoveryData();
  }

  async loadDiscoveryBaseData() {
    const folder = DISCOVERY_FOLDER || 'discovery';

    try {
      const listCommand = new ListObjectsV2Command({
        Bucket: '52highandlows',
        Prefix: folder + '/' + 'discovery-2'
      })
      const data = await s3.send(listCommand);
      if (data.Contents.length === 0) {
        return;
      }

      const contents = data.Contents.sort((a, b) => {
        if (a.Key < b.Key)  return 1;
        if (a.Key > b.Key)  return -1;
        return 0;
      });

      const monthlyBaseTime = moment().tz('America/New_York').subtract(30, 'days').format('YYYY-MM-DD');
      const weeklyBaseTime = moment().tz('America/New_York').subtract(7, 'days').format('YYYY-MM-DD');
      let weeklyBaseItemIndex = null;
      let monthlyBaseItemIndex = null;

      const regex = new RegExp(`^${folder}/discovery-(.+)[.]json$`);

      for (let i = 0 ; i < contents.length ; i ++) {
        const item = contents[i];
        const m = regex.exec(item.Key);
        if (m) {
          if (m[1] <= weeklyBaseTime && !weeklyBaseItemIndex) {
            weeklyBaseItemIndex = i;
          }
          if (m[1] <= monthlyBaseTime && !monthlyBaseItemIndex) {
            monthlyBaseItemIndex = i;
          }
        }
      }
      if (!weeklyBaseItemIndex) {
        weeklyBaseItemIndex = contents.length - 1;
      }
      if (!monthlyBaseItemIndex) {
        monthlyBaseItemIndex = contents.length - 1;
      }

      const today = moment().tz('America/New_York').format('YYYY-MM-DD');
      for (let i = 0 ; i <= monthlyBaseItemIndex ; i ++) {
        const item = contents[i];

        // exclude today's discovery file
        const m = regex.exec(item.Key);
        if (m && m[1] < today) {
          const getCommand = new GetObjectCommand({
            Bucket: "52highandlows",
            Key: item.Key
          })
          try {
            const data1 = await s3.send(getCommand);
            if (i == weeklyBaseItemIndex) this.securityDatastore._weeklyBaseKey = item.Key;
            if (i == monthlyBaseItemIndex) this.securityDatastore._monthlyBaseKey = item.Key;

            const json = JSON.parse(await data1.Body.transformToString());
            this.securityDatastore.addMonthlyBaseData(item.Key, json);
          } catch (err1) { /* empty */ }
        }
      }
    } catch (err) {
      console.log(err);
      return;
    }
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
    const forkProcess = () => {
      this.discoveryJsonUpdateProcess = fork(path.resolve(__dirname, 'DiscoveryJsonUpdater.js'));

      this.discoveryJsonUpdateProcess.on('exit', () => {
        this.discoveryJsonUpdateProcess = null;
        forkProcess();
      });
    }

    forkProcess();
  }

  scheduleDiscoveryJsonUpdate() {
    this.hasChangesForDiscoveryJsonUpdate = false;
  }

  async backupDiscoveryJson() {
    if (!marketWatcher.marketOpen && !this.hasChangesForDiscoveryJsonUpdate) {
      return;
    }

    this.hasChangesForDiscoveryJsonUpdate = marketWatcher.marketOpen;

    try {
      const data = await this.getDiscoveryData();
      const command: DiscoveryJsonUpdateCommand = {
        data,
        dailyS3: true,
        dailyCdn: true,
        dailyCdnInvalidation: config.get('cdnInvalidation')
      }

      const now = moment().tz('America/New_York');
      const nowInMinutes = now.get('hour') * 60 + now.get('minute');
      if (this.lastCDNInvalidationTimeStamp && nowInMinutes - this.lastCDNInvalidationTimeStamp < config.get('cdnInvalidationInterval')) {
        command.dailyCdn = false;
      } else {
        command.dailyCdn = true;
        this.lastCDNInvalidationTimeStamp = nowInMinutes;
      }

      this.discoveryJsonUpdateProcess.send(command);
    } catch (err) {
      console.log('Error backupDiscoveryJson', err);
    }
  }

  scheduleMonthlyDiscoveryBackup() {
    // Are there data changes after last save?
    this.hasChangesForMonthlyDiscoveryBackup = false;
  }

  async backupMonthlyDiscovery() {
    if (!marketWatcher.marketOpen && !this.hasChangesForMonthlyDiscoveryBackup) {
      return;
    }
    this.hasChangesForMonthlyDiscoveryBackup = marketWatcher.marketOpen;
    for (const sset of this.securityDatastore._monthlyBaseData) {
      const command: DiscoveryJsonUpdateCommand = {
        data: Array.from(sset.data.values()),
        monthlyS3: true,
        monthlyS3Key: sset.s3Key
      }
      this.discoveryJsonUpdateProcess.send(command);
    }
  }

  async backupDiscoveryData() {
    const folder = DISCOVERY_FOLDER || 'discovery';
    const backupFolder = `${folder}-bak-${moment().tz('America/New_York').format('YYMMDD')}`;

    try {
      const listCommand = new ListObjectsV2Command({
        Bucket: '52highandlows',
        Prefix: folder + '/' + 'discovery'
      })
      const data = await s3.send(listCommand);
      if (data.Contents.length === 0) {
        return;
      }

      for (const item of data.Contents) {
        const param = {
          Bucket: '52highandlows',
          CopySource: '52highandlows' + '/' + item.Key,
          Key: item.Key.replace(folder, backupFolder)
        }
        const copyCommand = new CopyObjectCommand(param)
        s3.send(copyCommand)
          .then(() => {
            console.log('Copied: ', param.Key);
          })
          .catch(copyErr => {
            console.log(copyErr);
          })
      }
    } catch (err) {
      console.log(err);
    }
  }

  async cleanDiscoveryFiles() {
    const folder = DISCOVERY_FOLDER || 'discovery';

    try {
      const listCommand = new ListObjectsV2Command({
        Bucket: '52highandlows',
        Prefix: folder + '/' + 'discovery-2'
      })
      const data = await s3.send(listCommand);

      const deleteList = [];
      const regex = new RegExp(`^${folder}/discovery-(.+)[.]json$`);
      for (const item of data.Contents) {
        const m = regex.exec(item.Key);
        if (!m) {
          deleteList.push(item.Key);
        } else {
          const timestamp = moment.tz(m[1], 'America/New_York');
          if (!timestamp.isValid()) {
            deleteList.push(item.Key);
          } else {
            const diff = moment.duration(moment().diff(timestamp))
            if (diff.asDays() > 31) {
              deleteList.push(item.Key);
            }
          }
        }
      }

      if (deleteList.length > 0) {
        const deleteCommand = new DeleteObjectsCommand({
          Bucket: '52highandlows',
          Delete: {
            Objects: [
              ...deleteList.map(key => {
                return {
                  Key: key
                }
              })
            ],
            Quiet: false
          }
        })
        await s3.send(deleteCommand);
      }
    } catch(err) {
      console.log(err);
    }
  }
}

export = Server;
