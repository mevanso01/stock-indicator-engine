import OS = require('os-utils')
import {
  S3,
  GetObjectCommand,
  ListObjectsV2Command
} from '@aws-sdk/client-s3';
import os = require('os');
import moment = require('moment-timezone');
import Stream = require('stream');
import { uniqBy } from 'lodash';
import { ChildProcess, fork } from 'child_process';
import path = require('path');

import Polygon from './Polygon';
import SecurityDatastore = require('./SecurityDatastore');
import SiccodeMap = require('./SiccodeMap');
import SymbolSeeder = require('./SymbolSeeder');
import SymbolFetcher = require('./SymbolFetcher');
import SiccodeFetcher = require('./SiccodeFetcher');
import IndicesFetcher = require('./IndicesFetcher');
import SnapShotFetcher = require('./SnapShotFetcher');
import TrendingFetcher = require('./TrendingFetcher');
import NewsHandler from './news-handler';
import UVCalculator = require('./UVCalculator');

import config = require('../config/Config');

import Trade = require('../types/Trade');
import Aggregate = require('../types/Aggregate');
import TradePrice = require('../types/TradePrice');
import Security = require('../types/Security');
import AlpacaLULD = require('../types/AlpacaLULD');
import AlpacaHalt = require('../types/AlpacaHalt');
import { UVCommand, UVResult } from '../types/UVCalcMsg';

import DiscoveryRedisUpdater from './DiscoveryRedisUpdater';
import RedisMessageQueue from './redis-message-queue';
import RedisServiceClient from '../services/RedisServiceClient';
import DiscoveryRedisClient from '../services/DiscoveryRedisClient';
import marketWatcher from '../services/MarketWatcher';
import SymbolAllocator from '../services/SymbolAllocator';

import SignificanceFilter = require('../datastream/SignificanceFilter');
import TrendingRecorder = require('../datastream/TrendingRecorder');
import YearHighLowRecorder = require('../datastream/YearHighLowRecorder');
import YearHighLowFetcher = require('../datastream/YearHighLowFetcher');
import ClosePriceFetcher = require('../datastream/ClosePriceFetcher');
import TradeCounter = require('../datastream/TradeCounter');
import AggFilter = require('../datastream/AggFilter');
import TradePriceFilter = require('../datastream/TradePriceFilter');
import MissingSymbolSupplier = require('../datastream/MissingSymbolSupplier');
import RealtimeDiscoveryUpdateBatcher from '../datastream/RealtimeDiscoveryUpdateBatcher';
import RealtimeDiscoveryUpdateCompressor from '../datastream/RealtimeDiscoveryUpdateCompressor';
import RealtimeAlertUpdateBatcher from '../datastream/RealtimeAlertUpdateBatcher';
import RealtimeAlertUpdateCompressor from '../datastream/RealtimeAlertUpdateCompressor';
import HaltLULDParser = require('../datastream/HaltLULDParser');

import { getMinuteOffsetESTBased } from '../utils/Helper';

// import EventReceiver from './event-receiver';
// import KafkaListener from './event-receiver/KafkaReceiver';

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';


const s3          = new S3({ region: 'us-east-1' });

const TEST_SYMBOLS        = process.env.TEST_SYMBOLS;
const DISCOVERY_FOLDER    = process.env.DISCOVERY_FOLDER;


class Server {
  app: any;
  symbolAllocator: SymbolAllocator;
  securityDatastore: SecurityDatastore;
  siccodeMap: SiccodeMap;
  symbolSeeder: SymbolSeeder;
  snapShotFetcher: SnapShotFetcher;
  trendingFetcher: TrendingFetcher;
  symbolFetcher: SymbolFetcher;
  siccodeFetcher: SiccodeFetcher;
  indicesFetcher: IndicesFetcher;
  yearHighLowFetcher: YearHighLowFetcher;
  aggFilter: AggFilter;
  priceFilter: TradePriceFilter;
  closePriceFetcher: ClosePriceFetcher;
  newsHandler: NewsHandler;
  UV: UVCalculator;
  UVCalcProcesss: Array<ChildProcess> = [];

  st: Stream.Transform; // Process T(Trade) event from Polygon
  agStream: Stream.Transform; // Process AM(Aggregate) event 
  priceStream: Stream.Transform;
  rtStream: Stream.Transform;
  rtAlertStream: Stream.Transform;
  haltLULDStream: Stream.Transform;   // Process Alpaca Halt | LULD events

  polygonClient: Polygon;
  polygonStatus = null;
  resetDate: Date;

  redisMessageQueue: RedisMessageQueue;
  // eventReceiver: EventReceiver;


  constructor(app: any) {
    console.log('Server started ********************************');
    console.log('Number of Cores:', os.cpus().length)

    this.app = app;

    // Register RedisServiceClient in container
    const redisServiceClient = new RedisServiceClient({ hasSubscriber: true });
    DI_container.bind(DI_TOKENS.redisServiceClient).toConstant(redisServiceClient);
    redisServiceClient.initClient();

    // Register SymbolAllocator
    this.symbolAllocator = new SymbolAllocator();
    DI_container.bind(DI_TOKENS.symbolAllocator).toConstant(this.symbolAllocator);

    // Register rtStream in container
    this.rtStream = new Stream.Transform({ objectMode: true });
    DI_container.bind(DI_TOKENS.rtStream).toConstant(this.rtStream);

    // Register rtAlertStream in container
    this.rtAlertStream = new Stream.Transform({ objectMode: true });
    DI_container.bind(DI_TOKENS.rtAlertStream).toConstant(this.rtAlertStream);

    // Register DiscoveryRedisClient in container
    const discoveryRedisClient = new DiscoveryRedisClient();
    DI_container.bind(DI_TOKENS.discoveryRedisClient).toConstant(discoveryRedisClient);
    discoveryRedisClient.init();

    // Register DiscoveryRedisUpdater in container
    const discoveryRedisUpdater = new DiscoveryRedisUpdater();
    DI_container.bind(DI_TOKENS.discoveryRedisUpdater).toConstant(discoveryRedisUpdater);
    discoveryRedisUpdater.init();

    // Register SecurityDatastore in container
    this.securityDatastore = new SecurityDatastore();
    DI_container.bind(DI_TOKENS.datastore).toConstant(this.securityDatastore);
    this.securityDatastore.loadDefaultSymbols(config);

    // Register RedisMessageQueue in container
    this.redisMessageQueue = new RedisMessageQueue();
    DI_container.bind(DI_TOKENS.redisMessageQueue).toConstant(this.redisMessageQueue);

    this.newsHandler = new NewsHandler();
    // this.newsHandler.addNewsClient(new NewsFilterClient(config));
    // this.newsHandler.addNewsClient(new TiingoClient(config));

    this.siccodeMap = new SiccodeMap();

    this.UV = new UVCalculator(this.securityDatastore, null, config)

    // // Init Polygon Event Listener
    // this.eventReceiver = new KafkaListener();

    // Init Polygon Event Listener
    this.polygonClient = new Polygon();

    this.app.get('/status', async (req, res) => {
      const polygon_status = await marketWatcher.checkMarket()
      OS.cpuUsage((v) => {
        const free_memory = OS.freememPercentage()
        res.send({
          cpu_usage: v,
          free_memory,
          polygon: this.polygonClient.getStatus(),
          market_open: marketWatcher.marketOpen,
          polygon_status,
          reset_date: this.resetDate ? this.resetDate.toUTCString() : 'null',
          ds_reset_date: this.securityDatastore._resetDate ? this.securityDatastore._resetDate.toUTCString() : 'null',
        })
      });
    })

    this.app.get('/api/discovery', async (req, res) => {
      const timeframe = req.query?.tf;
      const data = await this.getDiscoveryData(timeframe);
      res.send(data);
    });

    this.app.post('/api/discovery/update/uv', async (req, res) => {
      this.calculateUV();
      res.send({
        success: true
      })
    })

    // TODO: to be removed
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

    this.app.get('/api/stats/:symbol', (req, res) => {
      // console.info('GET stats symbol:', req.params.symbol)
      res.send(this.securityDatastore.getSecurity(req.params.symbol))
    });

    this.app.get('/api/stats/:symbol/summary', (req, res) => {
      // console.info('GET symbol stats summary:', req.params.symbol)
      const security = this.securityDatastore.getSecurity(req.params.symbol)
      if (!security) {
        return res.send({})
      }
      const obj = {
        ...security
      };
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
        stock.uVol['1d'] = 200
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

    this.app.post('/api/last/all', async (req, res) => {
      this.closePriceFetcher.fetchAll()
      res.send('Last Prices Synced!')
    })

    this.app.post('/api/last/:symbol', async (req, res) => {
      await this.closePriceFetcher.single(req.params.symbol)
      res.send(this.securityDatastore.getSecurity(req.params.symbol))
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

    this.snapShotFetcher = new SnapShotFetcher(this.securityDatastore);
    this.trendingFetcher = new TrendingFetcher(this.securityDatastore, config);
    this.symbolFetcher = new SymbolFetcher(this.securityDatastore, this.siccodeMap, config);
    this.symbolSeeder = new SymbolSeeder(this.securityDatastore);
    this.siccodeFetcher = new SiccodeFetcher(this.siccodeMap);
    this.indicesFetcher = new IndicesFetcher(this.securityDatastore);
    this.yearHighLowFetcher = new YearHighLowFetcher(this.securityDatastore);
    this.closePriceFetcher = new ClosePriceFetcher(this.securityDatastore);


    // Discovery Realtime update handling
    const rtUpdateBatcher = new RealtimeDiscoveryUpdateBatcher(config);
    const rtUpdateCompressor = new RealtimeDiscoveryUpdateCompressor();
    this.rtStream
      .pipe(rtUpdateBatcher)
      .pipe(rtUpdateCompressor);

    rtUpdateCompressor.on('readable', () => {
      let updates;
      while ((updates = rtUpdateCompressor.read()) != null) {
        this.redisMessageQueue.publishRealtimeDiscovery(updates);
      }
    })

    // Alert Realtime update handling
    const rtAlertUpdateBatcher = new RealtimeAlertUpdateBatcher(config);
    const rtAlertUpdateCompressor = new RealtimeAlertUpdateCompressor();
    this.rtAlertStream
      .pipe(rtAlertUpdateBatcher)
      .pipe(rtAlertUpdateCompressor);

    rtAlertUpdateCompressor.on('readable', () => {
      let updates;
      while ((updates = rtAlertUpdateCompressor.read()) != null) {
        this.redisMessageQueue.publishRealtimeAlertData(updates);
      }
    })

    // Process Trade event from Polygon
    this.st = new Stream.Transform({ objectMode: true });
    this.st
      .pipe(new MissingSymbolSupplier(this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher, this.UV))
      .pipe(new SignificanceFilter())
      .pipe(new TrendingRecorder(config))
      .pipe(new TradeCounter())
      .pipe(new YearHighLowRecorder())

    // Process Aggregate Event from Polygon
    this.aggFilter = new AggFilter()
    this.agStream = new Stream.Transform({ objectMode: true });
    this.agStream
      .pipe(new MissingSymbolSupplier(this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher, this.UV))
      .pipe(this.aggFilter)

    this.priceStream = new Stream.Transform({ objectMode: true });
    this.priceFilter = new TradePriceFilter();
    this.priceStream
      .pipe(new MissingSymbolSupplier(this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher, this.UV))
      .pipe(this.priceFilter)

    // Process Halt | LULD events from Alpaca
    this.haltLULDStream = new Stream.Transform({ objectMode: true });
    this.haltLULDStream.pipe(new HaltLULDParser());

    setTimeout(() => {
      this.init();

      this.redisMessageQueue.onSymbolAllocation(() => {
        this.init();
      })
    }, 10 * 1000);
  }

  async dailyReset() {
    this.resetDate = new Date()
    try {
      this.symbolAllocator.reset();
      this.securityDatastore.reset();
      this.securityDatastore.fetch52wkData();

      await this.symbolAllocator.loadFromRedis();
      if (!this.symbolAllocator.isLoaded) {
        console.log('Symbol allocation info not found. Exiting...');
        return;
      }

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
      await this.newsHandler.fetchAll()
      this.snapShotFetcher.fetchAll()
    } catch (e) {
      console.info('Daily Reset Failed', e)
    }
  }

  async init() {
    this.resetDate = new Date()

    await this.symbolAllocator.loadFromRedis();
    if (!this.symbolAllocator.isLoaded) {
      console.log('Symbol allocation info not found. Exiting...');
      return;
    }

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
    await this.newsHandler.fetchAll()
    this.newsHandler.configureLiveFetch()

    await this.UV.allWeekMonthly();

    this.snapShotFetcher.fetchAll();
    this.snapShotFetcher.schedule();

    this.initUVCalcProcesses();

    // TODO: seed symbols again using https://polygon.io/docs/#get_v1_meta_symbols__symbol__company_anchor

    this.listenTrade()
    this.listenAgg()
    this.listenHalt()
    this.listenLULD()

    this.securityDatastore.initScheduledUpdate();
  }

  listenAgg() {
    const eventHandler = agg => {
      if (!this.symbolAllocator.isMySymbol(agg.sym)) {
        return;
      }
      // console.info('New Aggregate:', agg)
      if (marketWatcher.marketOpen) { // receive only market open
        this.receiveAggregate(Aggregate.create(agg))
      }
    }; 
    // this.polygonClient.on('AM', eventHandler)
    this.polygonClient.on('A', eventHandler)
  }

  listenTrade() {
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

    this.polygonClient.on('T', trade => {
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
      if (!this.symbolAllocator.isMySymbol(trade.sym)) {
        return;
      }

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
    });

    // // TEST trade to test alerts
    // setInterval(() => {
    //   const stock = this.securityDatastore.getSecurity('TEST')
    //   const trade = {
    //     ev: 'T',
    //     sym: stock.symbol,
    //     i: 67401404,
    //     x: 12,
    //     p: stock.lastTradePrice + 0.2,
    //     s: 150,
    //     c: [14, 41],
    //     t: new Date().getTime(),
    //     z: 1
    //   }
    //   trades.push(trade)
    // }, 1000 * 60)
  }

  listenHalt() {
    /**
     * {
        "T": "s",
        "S": "AAPL",
        "sc": "H",
        "sm": "Trading Halt",
        "rc": "T12",
        "rm": "Trading Halted; For information requested by NASDAQ",
        "t": "2021-02-22T19:15:00Z",
        "z": "C"
      }
     */
    const eventHandler = data => {
      if (!this.symbolAllocator.isMySymbol(data.S)) {
        return;
      }
      this.haltLULDStream.push(new AlpacaHalt(data));
    };
    this.polygonClient.on('s', eventHandler)
  }

  listenLULD() {
    /**
     * {
        "T": "l",
        "S": "IONM",
        "u": 3.24,
        "d": 2.65,
        "i": "B",
        "t": "2023-04-06T13:34:45.565004401Z",
        "z": "C"
      }
     */
    const eventHandler = data => {
      if (!this.symbolAllocator.isMySymbol(data.S)) {
        return;
      }
      this.haltLULDStream.push(new AlpacaLULD(data));
    };
    this.polygonClient.on('l', eventHandler)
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

  initUVCalcProcesses() {
    const forkProcess = () => {
      const childP = fork(path.resolve(__dirname, './UVCalculatorHandler.js'));

      childP.on('exit', () => {
        const index = this.UVCalcProcesss.findIndex((value, index) => value === childP);
        if (index > -1) {
          this.UVCalcProcesss.splice(index, 1);
        }
        forkProcess();
      });

      childP.on('message', (message: UVResult) => {
        const { type, symbol, result } = message;
        if (type === 'calc') {
          const security = this.securityDatastore.getSecurity(symbol);
          security && security.onReceiveUVCalcResult(result);
        }
      });

      this.UVCalcProcesss.push(childP);
    }

    forkProcess();
  }

  calculateUV() {
    if (!this.UVCalcProcesss.length) {
      return;
    }

    const now = new Date();
    const mnow = moment(now);
    const marketOpen = moment(now).tz('America/New_York').set('hour', 4).set('minute', 0).set('second', 0).set('millisecond', 0);
    const marketClose = moment(now).tz('America/New_York').set('hour', 20).set('minute', 0).set('second', 0).set('millisecond', 0);

    if (marketWatcher.marketOpen && mnow.isBetween(marketOpen, marketClose)) {
      console.log('DISCOVERY UV Calculate:', 'started', new Date());

      let processPointer = 0;
      this.securityDatastore.forEach((security: Security) => {
        const timestamp = new Date();
        const minuteOffset = getMinuteOffsetESTBased(timestamp);
        const command: UVCommand = {
          type: 'calc',
          symbol: security.symbol,
          volAggHistory: security.volAggHistory['1m'],
          volAvgData: security.volAvgData[minuteOffset],
          timestamp
        }
        this.UVCalcProcesss[processPointer].send(command);
        processPointer = (processPointer + 1) % this.UVCalcProcesss.length;
      })

      console.log('DISCOVERY UV Calculate:', 'done', new Date());
    }
  }

  async getDiscoveryData(timeframe = null) {
    const securities = [];
    const test_symbols = (TEST_SYMBOLS || 'TEST').split(',')

    // Filter securities with the valid volumes
    this.securityDatastore.forEach(s => {
      let should_include = false
      if (test_symbols.indexOf(s.symbol) < 0 &&
        s.symbol &&
        !s.symbol.includes("=") &&
        !s.symbol.includes("+") &&
        !s.symbol.includes("-")) {
        if (!marketWatcher.marketOpen) { // Only return symbols with the valid avgVolume
          should_include = true
        } else if (s.avgVolume > 0 || s.hasTradeToday) {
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

    const data = await Promise.all(securities.map((security: Security) => {
      return {
        s: security.symbol,
        c: security.marketCap && !isNaN(security.marketCap) ? parseFloat(security.marketCap.toFixed(0)) : security.marketCap,
        l: security.lastTradePrice || 0,
        p: security.getPriceDistList(timeframe),
        v: security.AV || 0,                                // Accumulated Volume
        av: security.avgVolume || 0,                        // Avg Volumne
        hc: security.highCount || 0,                        // high count
        lc: security.lowCount || 0,                         // low count
        lh: (security.latestHigh || {}).price || 0,         // latest high price
        ll: (security.latestLow || {}).price || 0,          // latest low price
        pl: security.priorDayLast,                          // prior day last
        ...security.getMomentumList(timeframe),
        ...security.getUVolList(timeframe),
        ...security.getVWapList(timeframe),
        vws: security.getVWapSlopeList(timeframe),
        e: security.sector,
        f: security.float || this.securityDatastore.getFloat(security.symbol),
        sr: security.shortRatio,
        t: security.isTrending,
        n: security.lastNewsAt || "",
        g: security.gap,           // Gap $
        z: security.getSqueeze(timeframe),                           // squeeze
        tr: security.getATR(timeframe),                              // ATR%
        st: security.getTrend(timeframe),                            // super trend
        mf: security.getMoneyFlow(timeframe),                        // money flow
        rv: security.getMoneyFlow(timeframe, true),                  // real volume
        h: !!security.halt,                                          // is Halt
        lha: security.lastHaltAt,                                    // last halt timestamp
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
}

export = Server;
