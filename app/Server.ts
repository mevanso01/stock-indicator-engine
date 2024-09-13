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

import SecurityDatastore = require('./SecurityDatastore');
import SiccodeMap = require('./SiccodeMap');
import SymbolSeeder = require('./SymbolSeeder');
import SymbolFetcher = require('./SymbolFetcher');
import SiccodeFetcher = require('./SiccodeFetcher');
import IndicesFetcher = require('./IndicesFetcher');
import YearHighLowFetcher = require('./YearHighLowFetcher');
import SnapShotFetcher = require('./SnapShotFetcher');

import config = require('../config/Config');
import marketWatcher from './MarketWatcher';

import Trade = require('../types/Trade');
import Aggregate = require('../types/Aggregate');
import TradePrice = require('../types/TradePrice');
import Security = require('../types/Security');
import AlpacaLULD = require('../types/AlpacaLULD');
import AlpacaHalt = require('../types/AlpacaHalt');
import { PolygonCommand, PolygonEvent } from './PolygonProcessor';
import { DiscoveryJsonUpdateCommand } from '../types/DiscoveryJsonUpdateMsg';

import TrendingFetcher = require('./TrendingFetcher');
import NewsFetcher = require('./NewsFetcher');
import NewsFilterClient from './NewsFilterClient';
import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisClient from '../services/DiscoveryRedisClient';
import ClosePriceFetcher = require('./ClosePriceFetcher');

import SignificanceFilter = require('../datastream/SignificanceFilter');
import TrendingRecorder = require('../datastream/TrendingRecorder');
import YearHighLowRecorder = require('../datastream/YearHighLowRecorder');
import TradeCounter = require('../datastream/TradeCounter');
import AggFilter = require('../datastream/AggFilter');
import TradePriceFilter = require('../datastream/TradePriceFilter');
import MissingSymbolSupplier = require('../datastream/MissingSymbolSupplier');
import RealtimeUpdateBatcher from '../datastream/RealtimeUpdateBatcher';
import RealtimeUpdateCompressor from '../datastream/RealtimeUpdateCompressor';
import HaltLULDParser = require('../datastream/HaltLULDParser');

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';


const s3          = new S3({ region: 'us-east-1' });

const TEST_SYMBOLS        = process.env.TEST_SYMBOLS;
const DISCOVERY_FOLDER    = process.env.DISCOVERY_FOLDER;


class Server {
  securityDatastore: SecurityDatastore;
  siccodeMap: SiccodeMap;
  snapShotFetcher: SnapShotFetcher;
  trendingFetcher: TrendingFetcher;
  chunkSize = 8000;
  symbolSeeder: SymbolSeeder;
  symbolFetcher: SymbolFetcher;
  siccodeFetcher: SiccodeFetcher;
  newsFetcher: NewsFetcher;
  aws;
  polygonClient: ChildProcess = null;
  newsFilterClient: NewsFilterClient;
  st: Stream.Transform; // Process T(Trade) event from Polygon
  agStream: Stream.Transform; // Process AM(Aggregate) event 
  priceStream: Stream.Transform;
  rtStream: Stream.Transform;
  haltLULDStream: Stream.Transform;   // Process Alpaca Halt | LULD events
  app: any;
  marketOpen = false;
  polygonStatus = null;
  indicesFetcher: IndicesFetcher;
  yearHighLowFetcher: YearHighLowFetcher;
  aggFilter: AggFilter;
  priceFilter: TradePriceFilter;
  closePriceFetcher: ClosePriceFetcher;
  resetDate: Date;
  streamBackup: Array<any> = [];
  streamBkResetDate: Date;

  discoveryJsonUpdateProcess: ChildProcess = null;
  hasChangesForDiscoveryJsonUpdate = false;
  hasChangesForMonthlyDiscoveryBackup = false;

  constructor(io: socketio.Server, app: any) {
    console.log('Server started ********************************');
    console.log('Number of Cores:', os.cpus().length)

    this.app = app;

    // Register rtStream in container
    this.rtStream = new Stream.Transform({ objectMode: true });
    DI_container.bind(DI_TOKENS.rtStream).toConstant(this.rtStream);

    // Register RedisServiceClient in container
    const redisServiceClient = new RedisServiceClient();
    DI_container.bind(DI_TOKENS.redisServiceClient).toConstant(redisServiceClient);
    redisServiceClient.initClient();

    // Register DiscoveryRedisClient in container
    const discoveryRedisClient = new DiscoveryRedisClient();
    DI_container.bind(DI_TOKENS.discoveryRedisClient).toConstant(discoveryRedisClient);
    discoveryRedisClient.init();

    this.securityDatastore = new SecurityDatastore();
    this.securityDatastore.loadDefaultSymbols(config);

    this.newsFilterClient = new NewsFilterClient(this.securityDatastore);
    this.newsFilterClient.connect();

    this.siccodeMap = new SiccodeMap();

    this.app.get('/status', async (req, res) => {
      const polygon_status = await marketWatcher.checkMarket()
      OS.cpuUsage((v) => {
        const free_memory = OS.freememPercentage()
        res.send({
          cpu_usage: v,
          free_memory,
          polygon: this.polygonStatus,
          market_open: this.marketOpen,
          polygon_status,
          reset_date: this.resetDate ? this.resetDate.toUTCString() : 'null',
          ds_reset_date: this.securityDatastore._resetDate ? this.securityDatastore._resetDate.toUTCString() : 'null',
        })
      });
    })

    this.app.get('/stats/:symbol', (req, res) => {
      console.info('GET symbol stats:', req.params.symbol)
      res.send(
        `<textarea style='width:100%;height:100%; font-size: 1.2em; resize: none;' disabled>${JSON.stringify(this.securityDatastore.getSecurity(req.params.symbol), null, 2)}</textarea>`
      );
    });

    this.app.get('/stats', (req, res) => {
      const securities = [];
      this.securityDatastore.forEach(s => {
        const item = {
          ...s
        };
        delete item['lastHistory'];
        delete item['volAggHistory'];
        delete item['volAggStatus'];
        delete item['volAvgData'];
        delete item['last1MHistory'];
        delete item['v6MHistory'];
        delete item['vw1MHistory'];
        delete item['vw1WHistory'];
        delete item['aggHistory'];
        delete item['splitHistory'];
        securities.push(item);
      });
      res.render('stats', { securities, title: 'Stats | Datasource' });
    });

    // Rest API to return stats
    this.app.get('/api/stats', (req, res) => {
      const securities = [];
      this.securityDatastore.forEach(s => {
        const item = {
          ...s
        };
        delete item['lastHistory'];
        delete item['volAggHistory'];
        delete item['volAggStatus'];
        delete item['volAvgData'];
        delete item['last1MHistory'];
        delete item['v6MHistory'];
        delete item['vw1MHistory'];
        delete item['vw1WHistory'];
        delete item['aggHistory'];
        delete item['splitHistory'];
        securities.push(item);
      });
      res.send(securities)
    });

    this.app.get('/api/discovery', async (req, res) => {
      const timeframe = req.query?.tf;
      const data = await this.getDiscoveryData(timeframe);
      res.send(data);
    });

    this.app.get('/api/sector/symbols/cnt', async (req, res) => {
      const industries = {};
      this.securityDatastore.forEach(s => {
        if (!industries[s.industry]) {
          industries[s.industry] = 0;
        }
        industries[s.industry] ++;
      });
      res.send(industries);
    });

    this.app.get('/api/symbol_with_options', (req, res) => {
      res.send(this.securityDatastore.getSymbolsWithOptions());
    })

    this.app.get('/api/stream_bk', (req, res) => {
      res.send({
        data: this.streamBackup || [],
        reset_date: this.streamBkResetDate ? this.streamBkResetDate.toUTCString() : 'null'
      });
    })

    this.app.delete('/api/stream_bk', (req, res) => {
      this.streamBkResetDate = new Date()
      this.streamBackup = [];
      res.send({
        success: true
      })
    })

    this.app.get('/api/stats/:symbol/summary', (req, res) => {
      // console.info('GET symbol stats summary:', req.params.symbol)
      const security = this.securityDatastore.getSecurity(req.params.symbol)
      if (!security) {
        return res.send({})
      }
      const obj = {
        ...security
      };
      obj['hasTradeToday'] = security.hasTradeToday();
      delete obj['lastHistory'];
      delete obj['volAggHistory'];
      delete obj['volAggStatus'];
      delete obj['last1MHistory'];
      delete obj['v6MHistory'];
      delete obj['vw1MHistory'];
      delete obj['vw1WHistory'];
      delete obj['aggHistory'];
      res.send(obj)
    });

    this.app.get('/api/stats/:symbol', (req, res) => {
      // console.info('GET stats symbol:', req.params.symbol)
      res.send(this.securityDatastore.getSecurity(req.params.symbol))
    });

    this.app.get('/api/stats/symbol/cnt', (req, res) => {
      // console.info('GET stats symbol count:', req.params.symbol)
      res.send({
        total: this.securityDatastore.getTotalCount()
      });
    });

    this.app.get('/api/real-volume/:symbol/:timeframe', (req, res) => {
      const { symbol, timeframe } = req.params;
      console.info('GET symbol real volume:', symbol)
      const response = {
        success: false
      }
      const security = this.securityDatastore.getSecurity(symbol);
      if (security && security.aggHistory) {
        response.success = true;
        response['data'] = security.getMoneyFlowExtraData(timeframe, true);
      }
      res.send(response);
    });

    this.app.get('/api/money-flow/:symbol/:timeframe', (req, res) => {
      const { symbol, timeframe } = req.params;
      console.info('GET symbol money flow:', symbol)
      const response = {
        success: false
      }
      const security = this.securityDatastore.getSecurity(symbol);
      if (security && security.aggHistory) {
        response.success = true;
        response['data'] = security.getMoneyFlowExtraData(timeframe);
      }
      res.send(response);
    });

    this.app.get('/api/trade-count/:symbol/:timeframe', (req, res) => {
      const { symbol, timeframe } = req.params;
      console.info('GET symbol trade count:', symbol, timeframe);
      const response = {
        success: false
      }
      const security = this.securityDatastore.getSecurity(req.params.symbol);
      if (security) {
        response.success = true;
        response['data'] = security.getTradeCountExtraData(timeframe);
      }
      res.send(response);
    });

    // TEST API to check agg saving
    this.app.post('/api/test_agg', (req, res) => {
      console.info('Test Create Agg:', req.body)
      this.receiveAggregate(Aggregate.create(req.body))
      res.send('OK')
    });

    // TEST API to check trade saving
    this.app.post('/api/test_trade', (req, res) => {
      console.info('Test Create Trade:', req.body)
      const tradeSignal = req.body
      this.receiveTradeMessage(new Trade(tradeSignal.sym, tradeSignal.p, Date.now()))
      res.send('OK')
    });

    // TEST API to check Halt
    this.app.post('/api/test_halt', (req, res) => {
      console.info('Test Create Halt:', req.body)
      const haltSignal = req.body
      this.haltLULDStream.push(new AlpacaHalt(haltSignal))
      res.send('OK')
    });

    // TEST API to check LULD
    this.app.post('/api/test_luld', (req, res) => {
      console.info('Test Create LULD:', req.body)
      const luldSignal = req.body
      this.haltLULDStream.push(new AlpacaLULD(luldSignal))
      res.send('OK')
    });

    // TEST API to save security
    this.app.post('/api/securities/:symbol', (req, res) => {
      let security = this.securityDatastore.getSecurity(req.params.symbol)
      if (!security) {
        // create a new security
        security = new Security(req.body.symbol)
      }
      for (const key in req.body) {
        security[key] = req.body[key]
      }
      this.securityDatastore.setSecurity(security)
      res.send(security)
    });

    // TEST API to send Test alert
    this.app.post('/api/test_alert', (req, res) => {
      let status = 'OK';
      let stock = this.securityDatastore.getSecurity('TEST')
      if (!stock) {
        status = 'created-Test-OK';
        stock = new Security('TEST')
        stock.highCount = 0
        stock.lowCount = 0
        stock.avgVolume = 1000000
        stock.VWAP['1d'] = 10
        stock.UV = 200
        stock.AV = 10000
        stock.VWAP_DIST['1d'] = 0.01
        stock.lastTradePrice = 10
        stock.name = 'MOMO Test',
        stock.sector = 'Technology'
        stock.sic_code = '3570';
        stock.industry = 'Computer Manufacturing'
        stock.ipoYear = 2020
        stock.exchange = 'nasdaq'
        stock.indices = ['nasdaq']
        stock.priorDayLast = 9
        this.securityDatastore.setSecurity(stock)
      }
      this.receiveTradeMessage(new Trade('TEST', stock.lastTradePrice + 0.2, Date.now()));
      res.send(status)
    });

    this.app.get('/api/iex_hl', async (req, res) => {
      const fetcher = new YearHighLowFetcher(this.securityDatastore)
      if (req.query.symbol) {
        fetcher.fetchOne(req.query.symbol, () => {
          res.send(JSON.stringify(this.securityDatastore.getSecurity(req.query.symbol), null, 2))
        })
      } else {
        await fetcher.fetchAll()
        res.send('Symbol fetch started')
      }
    })

    this.app.post('/api/backup', async (req, res) => {
      await this.securityDatastore.saveAll()
      res.send({
        status: 'success'
      })
    })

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

    this.app.post('/api/last/all', async (req, res) => {
      this.closePriceFetcher.fetchAll()
      res.send('Last Prices Synced!')
    })

    this.app.post('/api/last/:symbol', async (req, res) => {
      await this.closePriceFetcher.single(req.params.symbol)
      res.send(this.securityDatastore.getSecurity(req.params.symbol))
    })

    this.app.post('/api/filtered-alert', async (req, res) => {
      const { user_id, symbols } = req.body;
      if (!isNaN(user_id) && Array.isArray(symbols)) {
        io.in('user_' + user_id).emit('filteredAlerts', symbols)
        io.in('streamer').emit('filteredAlerts', {
          user_id,
          symbols
        })
      }
      res.send('OK')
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

    this.snapShotFetcher = new SnapShotFetcher(this.securityDatastore);
    this.trendingFetcher = new TrendingFetcher(this.securityDatastore, config);
    this.symbolFetcher = new SymbolFetcher(this.securityDatastore, this.siccodeMap, config);
    this.symbolSeeder = new SymbolSeeder(this.securityDatastore);
    this.siccodeFetcher = new SiccodeFetcher(this.siccodeMap);
    this.indicesFetcher = new IndicesFetcher(this.securityDatastore);
    this.yearHighLowFetcher = new YearHighLowFetcher(this.securityDatastore);
    this.closePriceFetcher = new ClosePriceFetcher(this.securityDatastore);
    this.newsFetcher = new NewsFetcher(this.securityDatastore, config);


    // Discovery Realtime update handling
    const rtUpdateBatcher = new RealtimeUpdateBatcher(this.securityDatastore, config);
    const rtUpdateCompressor = new RealtimeUpdateCompressor();
    this.rtStream
      .pipe(rtUpdateBatcher)
      .pipe(rtUpdateCompressor);

    rtUpdateCompressor.on('readable', () => {
      let updates;
      while ((updates = rtUpdateCompressor.read()) != null) {
        io.in('streamer').emit('discovery', updates);
      }
    })

    // Process Trade event from Polygon
    this.st = new Stream.Transform({ objectMode: true });
    this.st
      .pipe(new MissingSymbolSupplier(this.securityDatastore, this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher))
      .pipe(new SignificanceFilter(this.securityDatastore))
      .pipe(new TrendingRecorder(this.securityDatastore, config))
      .pipe(new TradeCounter(this.securityDatastore, this.rtStream))
      .pipe(new YearHighLowRecorder(this.securityDatastore))

    // Process Aggregate Event from Polygon
    this.aggFilter = new AggFilter(this.securityDatastore, this.rtStream)
    this.agStream = new Stream.Transform({ objectMode: true });
    this.agStream
      .pipe(new MissingSymbolSupplier(this.securityDatastore, this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher))
      .pipe(this.aggFilter)

    this.priceStream = new Stream.Transform({ objectMode: true });
    this.priceFilter = new TradePriceFilter(this.securityDatastore);
    this.priceStream
      .pipe(new MissingSymbolSupplier(this.securityDatastore, this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher))
      .pipe(this.priceFilter)

    // Process Halt | LULD events from Alpaca
    this.haltLULDStream = new Stream.Transform({ objectMode: true });
    this.haltLULDStream
      .pipe(new HaltLULDParser(this.securityDatastore, this.rtStream));

    if (process.env.NODE_ENV === 'production') {
      this.init();
      this.watchMarketStatus()
    }
  }

  async dailyReset() {
    this.resetDate = new Date()
    try {
      this.securityDatastore.reset();
      this.securityDatastore.fetch52wkData();

      await this.loadDiscoveryBaseData();

      await this.siccodeFetcher.fetchAll()
      await this.symbolSeeder.fetchAll()
      await this.symbolFetcher.fetchAggregates()
      await this.symbolFetcher.fetchDetails()
      await this.symbolFetcher.fetchAggHistoryDetails()
      await this.symbolFetcher.fetchStockSplits()
      await this.indicesFetcher.fetchAll()
      await this.yearHighLowFetcher.fetchAll()
      await this.closePriceFetcher.fetchAll()
      await this.newsFetcher.fetchAll()
      this.snapShotFetcher.fetchAll()

      // this.cleanDiscoveryFiles();
    } catch (e) {
      console.info('Daily Reset Failed', e)
    }
  }

  async init() {
    this.resetDate = new Date()

    await this.loadDiscoveryBaseData();

    await this.siccodeFetcher.fetchAll()
    await this.symbolFetcher.fetchAll()
    await this.symbolSeeder.fetchAll()
    await this.symbolFetcher.fetchAggregates()
    await this.symbolFetcher.fetchDetails()
    await this.symbolFetcher.fetchAggHistoryDetails()
    await this.symbolFetcher.fetchStockSplits()
    this.symbolFetcher.scheduleSplitFetch();

    await this.indicesFetcher.fetchAll()
    await this.yearHighLowFetcher.fetchAll()
    await this.closePriceFetcher.fetchAll()
    await this.newsFetcher.fetchAll()

    this.snapShotFetcher.fetchAll();
    this.snapShotFetcher.schedule();

    // TODO: seed symbols again using https://polygon.io/docs/#get_v1_meta_symbols__symbol__company_anchor

    this.initPolygon();

    // this.cleanDiscoveryFiles();
    this.scheduleDiscoveryBackup();
  }

  watchMarketStatus() {
    marketWatcher.on('market-status', status => {
      this.marketOpen = status;
    })
  }

  initPolygon() {
    console.log('STARTED LISTENING POLYGON');

    let trades: Array<any> = [];
    let tradeCount: {
      [sym: string]: number
    } = {};

    setInterval(() => {
      const uniqTrades = uniqBy(trades, t => [t.sym, t.p].join());
      uniqTrades
        .filter(json => json.p > 0)
        .forEach(json => {
          const trade = new Trade(json.sym, json.p, json.t)
          trade.price = Math.round(trade.price * 100) / 100
          this.receiveTradeMessage(trade);
        });

      trades = [];
    }, 1000);

    setInterval(() => {
      for (const sym in tradeCount) {
        const security = this.securityDatastore.getSecurity(sym);
        if (security) {
          security.onReceiveTradeUnfiltered(tradeCount[sym]);
        }
      }

      tradeCount = {};
    }, 5000);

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

      // Buffer trade count values
      if (!tradeCount[trade.sym]) {
        tradeCount[trade.sym] = 0;
      }
      tradeCount[trade.sym] ++;

      // Filter out x: 4 trades
      if (trade?.x == 4) {
        return;
      }

      // https://polygon.io/glossary/us/stocks/conditions-indicators
      // https://www.polygon.io/glossary/us/stocks/trade-conditions
      if ((!Array.isArray(trade.c) || !trade.c.includes(37)) && trade.s >= 100) {
        trades.push(trade);
      }
    }

    const handleAggMessage = (agg) => {
      if (this.marketOpen) { // receive only market open
        this.receiveAggregate(Aggregate.create(agg))
      }
    }

    const handleHaltMessage = (data) => {
      this.haltLULDStream.push(new AlpacaHalt(data));
    }

    const handleLULDMessage = (data) => {
      this.haltLULDStream.push(new AlpacaLULD(data));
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
    const security = this.securityDatastore.getSecurity(trade.symbol)
    if (security && security.avgVolume) {
      trade.avgVolume = security.avgVolume
    }
    if (security && security.sector) {
      trade.sector = security.sector
    }
    if (security) {
      const tradePrice = new TradePrice(trade.symbol, trade.price, null, trade.timestamp.getTime())
      this.priceStream.push(tradePrice)
      this.rtStream.push(tradePrice)
      if (security.halt && security.halt.isHalt()) {
        if (security.halt.timestamp < trade.timestamp) {
          // Push resume 
          this.haltLULDStream.push(new AlpacaHalt({
            S: trade.symbol,
            sc: "3",
            t: new Date().getTime()
          }))
        }
      }
      if (security.luld) {
        this.haltLULDStream.push(tradePrice);
      }
    }
    this.st.push(trade);
    // this.priceStream.push(trade);
  }

  receiveAggregate(agg: Aggregate) {
    this.agStream.push(agg);
  }

  async getDiscoveryData(timeframe = null) {
    const securities = [];
    const test_symbols = (TEST_SYMBOLS || 'TEST').split(',')

    // Filter securities with the valid volumes
    this.securityDatastore.forEach(s => {
      let should_include = false
      if (test_symbols.indexOf(s.symbol) < 0 &&
        !s.symbol.includes("=") &&
        !s.symbol.includes("+") &&
        !s.symbol.includes("-")) {
        if (!this.marketOpen) { // Only return symbols with the valid avgVolume
          should_include = true
        } else if (s.avgVolume > 0 || s.hasTradeToday()) {
          should_include = true;
        } else {
          if (s.list_date) {
            if (moment(new Date()).subtract(1, 'month').isBefore(moment.utc(s.list_date))) {
              should_include = true;
            }
          }
        }
      }
      if (should_include) {
        securities.push(s);
      }
    });

    const data = await Promise.all(securities.map(async (security: Security) => {
      const priceDistList = await security.getPriceDistList(timeframe);
      return {
        s: security.symbol,
        c: security.marketCap && !isNaN(security.marketCap) ? parseFloat(security.marketCap.toFixed(0)) : security.marketCap,
        l: security.lastTradePrice || 0,
        p: priceDistList,
        v: security.AV || 0,                                // Accumulated Volume
        av: security.avgVolume || 0,                        // Avg Volumne
        hc: security.highCount || 0,                        // high count
        lc: security.lowCount || 0,                         // low count
        lh: (security.latestHigh || {}).price || 0,         // latest high price
        ll: (security.latestLow || {}).price || 0,          // latest low price
        pl: security.priorDayLast,                          // prior day last
        ...security.getMomentumList(this.securityDatastore, timeframe),
        // ...security.getUVolList(timeframe),
        ...security.getVWapList(timeframe),
        e: security.sector,
        f: security.float || this.securityDatastore.getFloat(security.symbol),
        sr: this.securityDatastore.getShortRatio(security.symbol),
        t: security.isTrending(config),
        n: security.lastNewsAt || "",
        g: security.gapFilled ? 0 : parseFloat((security.gap || 0).toFixed(2)),           // Gap $
        z: security.getSqueeze(timeframe),                           // squeeze
        tr: security.getATR(timeframe),                              // ATR%
        st: security.getTrend(timeframe),                            // super trend
        mf: security.getMoneyFlow(timeframe),                        // money flow
        rv: security.getMoneyFlow(timeframe, true),                  // real volume
        h: !!security.halt,                                          // is Halt
        lht: security.lastHaltAt,                                    // last halt timestamp
        ud: security.luld ? [security.luld.up, security.luld.down] : null,    // LULD
        // o: this.securityDatastore.hasOptions(security.symbol),
        tc: security.getTradeCount(timeframe),                        // trade count
      }
    }));

    return data;
    // return data.sort((a, b) => {
    //   return b.p[5][0] - a.p[5][0]
    // });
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
    if (!this.marketOpen && !this.hasChangesForDiscoveryJsonUpdate) {
      return;
    }

    this.hasChangesForDiscoveryJsonUpdate = this.marketOpen;

    try {
      const data = await this.getDiscoveryData();
      const command: DiscoveryJsonUpdateCommand = {
        data,
        dailyS3: true,
        dailyCdn: true,
        dailyCdnInvalidation: config.get('cdnInvalidation')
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
    if (!this.marketOpen && !this.hasChangesForMonthlyDiscoveryBackup) {
      return;
    }

    this.hasChangesForMonthlyDiscoveryBackup = this.marketOpen;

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
