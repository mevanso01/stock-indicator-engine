import '../mongoose'

import OS = require('os-utils')
import rp = require('request-promise');
import {
  S3,
  CopyObjectCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand
} from '@aws-sdk/client-s3';
import {
  CloudFront,
  CreateInvalidationCommand
} from '@aws-sdk/client-cloudfront';
import os = require('os')

import TradeMeterStream = require('../datastream/TradeMeterStream');
import SecurityDatastore = require('./SecurityDatastore');
import SiccodeMap = require('./SiccodeMap');
import SymbolSeeder = require('./SymbolSeeder');
import SymbolFetcher = require('./SymbolFetcher');
import SiccodeFetcher = require('./SiccodeFetcher');
import IndicesFetcher = require('./IndicesFetcher');
import YearHighLowFetcher = require('./YearHighLowFetcher');
import SqueezeRecorder = require('./SqueezeRecorder');
import MoneyFlowRecorder = require('./MoneyFlowRecorder');
import SuperTrendRecorder = require('./SuperTrendRecorder');
import VwapRecorder = require('./VwapRecorder');
import SnapShotFetcher = require('./SnapShotFetcher');

import config = require('../config/Config');

import Trade = require('../types/Trade');
import Aggregate = require('../types/Aggregate');
import UV = require('../types/UV');

import UpdateBatcher = require('../datastream/UpdateBatcher');
import UpdateCompressor = require('../datastream/UpdateCompressor');
import TrendingFetcher = require('./TrendingFetcher');
import NewsFetcher = require('./NewsFetcher');

import ActiveTickDoctor = require('./ActiveTickDoctor');
import SignificanceFilter = require('../datastream/SignificanceFilter');
import TrendingRecorder = require('../datastream/TrendingRecorder');
import YearHighLowRecorder = require('../datastream/YearHighLowRecorder');
import TradeCounter = require('../datastream/TradeCounter');
import Stream = require('stream');
import { uniqBy } from 'lodash';
import Polygon from './Polygon';
import NewsFilterClient from './NewsFilterClient';
import AggFilter = require('../datastream/AggFilter');
import TradePriceFilter = require('../datastream/TradePriceFilter');
import UVCalculator = require('../datastream/UVCalculator');
import MissingSymbolSupplier = require('../datastream/MissingSymbolSupplier');
import ClosePriceFetcher = require('./ClosePriceFetcher');
import TradePrice = require('../types/TradePrice');
import Security = require('../types/Security');
import moment = require('moment-timezone');
import socketio = require('socket.io');
import Halt = require('../types/Halt');

const s3          = new S3({ region: 'us-east-1' });
const cloudfront  = new CloudFront({ region: 'us-east-1' });

const POLYGON_API_KEY     = process.env.POLYGON_API_KEY;
const TEST_SYMBOLS        = process.env.TEST_SYMBOLS;
const DISCOVERY_FOLDER    = process.env.DISCOVERY_FOLDER;
const DISCOVERY_CDN_PATH  = process.env.DISCOVERY_CDN_PATH;
const CDN_DISTRIBUTION_ID = process.env.CDN_DISTRIBUTION_ID;
let DISCOVERY_DELAY = Number(process.env.DISCOVERY_DELAY);
if (DISCOVERY_DELAY && !isNaN(DISCOVERY_DELAY) && DISCOVERY_DELAY > 0) {
  DISCOVERY_DELAY = DISCOVERY_DELAY * 1000;
} else {
  DISCOVERY_DELAY = 3 * 60 * 1000;  // 3 min
}
let DISCOVERY_CDN_DELAY = Number(process.env.DISCOVERY_CDN_DELAY);
if (DISCOVERY_CDN_DELAY && !isNaN(DISCOVERY_CDN_DELAY) && DISCOVERY_CDN_DELAY > 0) {
  DISCOVERY_CDN_DELAY = DISCOVERY_CDN_DELAY * 1000;
} else {
  DISCOVERY_CDN_DELAY = 3 * 60 * 1000;  // 3 min
}

class Server {
  securityDatastore: SecurityDatastore;
  siccodeMap: SiccodeMap;
  snapShotFetcher: SnapShotFetcher;
  squeezeRecorder: SqueezeRecorder;
  vwapRecorder: VwapRecorder;
  superTrendRecorder: SuperTrendRecorder;
  moneyFlowRecorder: MoneyFlowRecorder;
  tradeMeterStream: TradeMeterStream;
  updateBatcher: UpdateBatcher;
  updateCompressor: UpdateCompressor;
  trendingFetcher: TrendingFetcher;
  mergedStream: Stream.Readable;
  chunkSize = 8000;
  symbolSeeder: SymbolSeeder;
  symbolFetcher: SymbolFetcher;
  siccodeFetcher: SiccodeFetcher;
  newsFetcher: NewsFetcher;
  aws;
  activeTickDoctor: ActiveTickDoctor;
  polygonClient: Polygon;
  newsFilterClient: NewsFilterClient;
  st: Stream.Transform; // Process T(Trade) event from Polygon
  agStream: Stream.Transform; // Process AM(Aggregate) event 
  haltStream: Stream.Transform; // Process Halt events
  app: any;
  marketOpen = false;
  indicesFetcher: IndicesFetcher;
  yearHighLowFetcher: YearHighLowFetcher;
  aggFilter: AggFilter;
  priceStream: Stream.Transform;
  priceFilter: TradePriceFilter;
  UV: UVCalculator;
  closePriceFetcher: ClosePriceFetcher;
  resetDate: Date;
  streamBackup: Array<any> = [];
  streamBkResetDate: Date;

  constructor(io: socketio.Server, app: any) {
    console.log('Server started ********************************');
    console.log('Number of Cores:', os.cpus().length)

    this.polygonClient = new Polygon();
    this.polygonClient.subscribe(['T.*'/*, 'AM.*'*/]);

    this.app = app;
    // this.redisClient = createClient();
    this.securityDatastore = new SecurityDatastore();
    this.securityDatastore.loadDefaultSymbols(config);

    this.newsFilterClient = new NewsFilterClient(this.securityDatastore);
    this.newsFilterClient.connect();

    this.siccodeMap = new SiccodeMap();

    this.app.get('/status', async (req, res) => {
      const polygon_status = await this.checkMarket()
      OS.cpuUsage((v) => {
        const free_memory = OS.freememPercentage()
        res.send({
          cpu_usage: v,
          free_memory,
          polygon: this.polygonClient.getStatus(),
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
        delete item['last1MHistory'];
        delete item['v6MHistory'];
        delete item['vw1MHistory'];
        delete item['vw1WHistory'];
        delete item['moneyFlowHistory'];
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
        delete item['last1MHistory'];
        delete item['v6MHistory'];
        delete item['vw1MHistory'];
        delete item['vw1WHistory'];
        delete item['moneyFlowHistory'];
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
      delete obj['moneyFlowHistory'];
      res.send(obj)
    });

    this.app.get('/api/stats/:symbol', (req, res) => {
      console.info('GET symbol stats:', req.params.symbol)
      res.send(this.securityDatastore.getSecurity(req.params.symbol))
    });

    this.app.get('/api/real-volume/:symbol', (req, res) => {
      console.info('GET symbol real volume:', req.params.symbol)
      const response = {
        success: false
      }
      const security = this.securityDatastore.getSecurity(req.params.symbol);
      if (security && security.moneyFlowHistory) {
        response.success = true;
        response['data'] = security.getMoneyFlowExtraData(true);
      }
      res.send(response);
    });

    this.app.get('/api/money-flow/:symbol', (req, res) => {
      console.info('GET symbol money flow:', req.params.symbol)
      const response = {
        success: false
      }
      const security = this.securityDatastore.getSecurity(req.params.symbol);
      if (security && security.moneyFlowHistory) {
        response.success = true;
        response['data'] = security.getMoneyFlowExtraData();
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
      tradeSignal.t = Date.now()
      this.receiveTradeMessage(new Trade(tradeSignal.sym, tradeSignal.p))
      res.send('OK')
    });

    // TEST API to check agg saving
    this.app.post('/api/test_uv', (req, res) => {
      console.info('Test Create UV:', req.body)
      const { symbol, prev_uv, uv } = req.body
      const uvSignal = new UV(symbol, prev_uv, uv)
      this.UV.push(uvSignal)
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
      this.receiveTradeMessage(new Trade('TEST', stock.lastTradePrice + 0.2));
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
      this.polygonClient.connect()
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

    this.app.post('/api/halt', async (req, res) => {
      const { halts } = req.body;
      for (const item of halts || []) {
        const { symbol, type, reasonCode } = item;
        this.receiveHaltMessage(new Halt(symbol, type, reasonCode))
      }
      res.send('OK')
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

    this.snapShotFetcher = new SnapShotFetcher(this.securityDatastore);
    this.squeezeRecorder = new SqueezeRecorder(this.securityDatastore, this.snapShotFetcher);
    this.superTrendRecorder = new SuperTrendRecorder(this.securityDatastore, this.snapShotFetcher);
    this.moneyFlowRecorder = new MoneyFlowRecorder(this.securityDatastore, this.snapShotFetcher);
    this.vwapRecorder = new VwapRecorder(this.securityDatastore, this.snapShotFetcher);
    this.trendingFetcher = new TrendingFetcher(this.securityDatastore, config);
    this.symbolFetcher = new SymbolFetcher(this.securityDatastore, this.siccodeMap, config);
    this.symbolSeeder = new SymbolSeeder(this.securityDatastore);
    this.siccodeFetcher = new SiccodeFetcher(this.siccodeMap);
    this.indicesFetcher = new IndicesFetcher(this.securityDatastore);
    this.yearHighLowFetcher = new YearHighLowFetcher(this.securityDatastore);
    this.closePriceFetcher = new ClosePriceFetcher(this.securityDatastore);
    this.newsFetcher = new NewsFetcher(this.securityDatastore, config);

    this.tradeMeterStream = new TradeMeterStream(
      this.securityDatastore,
      config
    );
    this.updateBatcher = new UpdateBatcher(this.securityDatastore);
    // this.mergedStream = mergeStream(this.tradeMeterStream);
    // this.mergedStream.pipe(this.updateBatcher);

    this.tradeMeterStream.pipe(this.updateBatcher);

    this.updateCompressor = new UpdateCompressor(this.siccodeMap);
    this.updateBatcher.pipe(this.updateCompressor);

    this.updateCompressor.on('readable', () => {
      let updates;

      const extendedHoursEnd = moment(new Date()).tz('America/New_York').set('h', 18).set('m', 30).set('s', 0);
      const timeNow = moment(new Date());

      while ((updates = this.updateCompressor.read()) != null) {
        const compressedUpdate = updates.map((u) => {
          const item = [u[0], u[1], u[2], u[6]];
          // u[0]: momo meters
          // u[1]: highs
          // u[2]: lows
          // u[6]: halts
          for (let i = 0 ; u[1] && i < u[1].length ; i ++) {
            // add Float & lastNewsAt to the end
            u[1][i].push(this.securityDatastore.getFloat(u[1][i][0]))
            u[1][i].push(this.securityDatastore.getLastNewsAt(u[1][i][0]))
            const security = this.securityDatastore.getSecurity(u[1][i][0])
            u[1][i].push(security.getATRForTimeframe('1d'))
            u[1][i].push((security.gapFilled || !security.priorDayLast) ? 0 : (security.gap / security.priorDayLast * 100).toFixed(2))
          }
          for (let i = 0 ; u[2] && i < u[2].length ; i ++) {
            // add Float & lastNewsAt to the end
            u[2][i].push(this.securityDatastore.getFloat(u[2][i][0]))
            u[2][i].push(this.securityDatastore.getLastNewsAt(u[2][i][0]))
            const security = this.securityDatastore.getSecurity(u[2][i][0])
            u[2][i].push(security.getATRForTimeframe('1d'))
            u[2][i].push((security.gapFilled || !security.priorDayLast) ? 0 : (security.gap / security.priorDayLast * 100).toFixed(2))
          }
          if (this.streamBackup && timeNow.isAfter(extendedHoursEnd)) {
            this.streamBackup.push(item);
          }

          return item;
        })

        io.in('client').emit('compressedUpdate', compressedUpdate);
        io.in('streamer').emit('compressedUpdate', compressedUpdate);
        io.in('worker').emit('alert', updates)
      }
    });

    this.updateCompressor.on('error', error => {
      console.log('Server.updateCompressor encountered an error: ', error);
    });

    this.UV = new UVCalculator(this.securityDatastore, this.snapShotFetcher, config)
    this.UV.pipe(this.updateBatcher)

    // Process Trade event from Polygon
    this.st = new Stream.Transform({ objectMode: true });
    this.st
      .pipe(new MissingSymbolSupplier(this.securityDatastore, this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher, this.UV))
      .pipe(new SignificanceFilter(this.securityDatastore))
      .pipe(new TrendingRecorder(this.securityDatastore, config))
      // .pipe(new ConsistencyFilter(this.securityDatastore))
      .pipe(new TradeCounter(this.securityDatastore))
      .pipe(new YearHighLowRecorder(this.securityDatastore))
      .pipe(this.updateBatcher);

    // Process Aggregate Event from Polygon
    this.aggFilter = new AggFilter(this.securityDatastore)
    this.agStream = new Stream.Transform({ objectMode: true });
    this.agStream
      .pipe(new MissingSymbolSupplier(this.securityDatastore, this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher, this.UV))
      .pipe(this.aggFilter)
      .pipe(this.updateBatcher)

    this.priceStream = new Stream.Transform({ objectMode: true });
    this.priceFilter = new TradePriceFilter(this.securityDatastore);
    this.priceStream
      .pipe(new MissingSymbolSupplier(this.securityDatastore, this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher, this.UV))
      .pipe(this.priceFilter)
      .pipe(this.updateBatcher)

    // Process Halt Events from momo backend
    this.haltStream = new Stream.Transform({ objectMode: true });
    this.haltStream
      .pipe(new MissingSymbolSupplier(this.securityDatastore, this.symbolFetcher, this.yearHighLowFetcher, this.closePriceFetcher, this.UV))
      .pipe(this.updateBatcher);

    this.UV.init();
    this.squeezeRecorder.init();
    this.moneyFlowRecorder.init();
    this.superTrendRecorder.init();
    this.vwapRecorder.init();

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
      await this.snapShotFetcher.fetchAll()

      // this.cleanDiscoveryFiles();
    } catch (e) {
      console.info('Daily Reset Failed', e)
    }
  }

  async checkMarket() {
    const response = await rp(`https://api.polygon.io/v1/marketstatus/now?apiKey=${POLYGON_API_KEY}`)
    const data = JSON.parse(response)
    // console.info('Makret Status:', data)
    if (data && (data.market === 'open' || data.market === 'extended-hours')) {
      this.marketOpen = true
    } else {
      this.marketOpen = false
    }
    return data
  }

  watchMarketStatus() {

    // Make Request every 5 mins to see if market is open
    setInterval(async () => {
      try {
        this.checkMarket()
      } catch (e) {
        console.error('Failed to watch market status:', e)
      }
    }, 1000 * 60 * 1)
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
    await this.UV.allWeekMonthly();

    await this.snapShotFetcher.fetchAll();
    this.snapShotFetcher.schedule();

    // TODO: seed symbols again using https://polygon.io/docs/#get_v1_meta_symbols__symbol__company_anchor

    this.listenTrade()
    this.listenAgg()

    // this.cleanDiscoveryFiles();
    this.scheduleDiscoveryBackup();
  }

  /** */
  listenAgg() {
    this.polygonClient.on('AM', agg => {
      // console.info('New Aggregate:', agg)
      if (this.marketOpen) { // receive only market open
        this.receiveAggregate(Aggregate.create(agg))
      }
    })
  }

  listenTrade() {
    console.log('STARTED LISTENING POLYGON');

    let trades: Array<any> = [];

    setInterval(() => {
      const uniqTrades = uniqBy(trades, t => [t.sym, t.p].join());
      uniqTrades
        .filter(json => json.p > 0)
        .forEach(json => {
          const trade = new Trade(json.sym, json.p)
          trade.price = Math.round(trade.price * 100) / 100
          this.receiveTradeMessage(trade);
        });

      trades = [];
    }, 1000);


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

  receiveTradeMessage(trade: Trade) {
    const security = this.securityDatastore.getSecurity(trade.symbol)
    if (security && security.avgVolume) {
      trade.avgVolume = security.avgVolume
    }
    if (security && security.sector) {
      trade.sector = security.sector
    }
    if (security) {
      const tradePrice = new TradePrice(trade.symbol, trade.price, null)
      this.priceStream.push(tradePrice)
    }
    this.st.push(trade);
    // this.priceStream.push(trade);
  }

  receiveAggregate(agg: Aggregate) {
    this.agStream.push(agg);
  }

  receiveHaltMessage(halt: Halt) {
    this.haltStream.push(halt);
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
        l: security.lastTradePrice || 0,
        p: priceDistList,
        v: security.AV || 0,                                // No Volume
        av: security.avgVolume || 0,                        // Avg Volumne
        hc: security.highCount || 0,                        // high count
        lc: security.lowCount || 0,                         // low count
        lh: (security.latestHigh || {}).price || 0,         // latest high price
        ll: (security.latestLow || {}).price || 0,          // latest low price
        pl: security.priorDayLast,                          // prior day last
        ...security.getMomentumList(this.securityDatastore, timeframe),
        ...security.getUVolList(timeframe),
        ...security.getVWapList(timeframe),
        e: security.sector,
        f: this.securityDatastore.getFloat(security.symbol),
        sr: this.securityDatastore.getShortRatio(security.symbol),
        t: security.isTrending(config),
        n: security.lastNewsAt || "",
        g: security.gapFilled ? 0 : parseFloat((security.gap || 0).toFixed(2)),           // Gap $
        z: security.getSqueeze(timeframe),                           // squeeze
        tr: security.getATR(timeframe),                              // ATR%
        st: security.getTrend(timeframe),                            // super trend
        mf: security.getMoneyFlow(timeframe),                        // money flow
        rv: security.getMoneyFlow(timeframe, true)                     // real volume
        // o: this.securityDatastore.hasOptions(security.symbol)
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
        Prefix: folder + '/' + 'discovery'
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
    this.scheduleTodayDiscoveryBackup();
    this.scheduleCDNUpdate();
    this.scheduleMonthlyDiscoveryBackup();

    // Clean old disovery files every 24 hours
    // setInterval(() => {
    //   this.cleanDiscoveryFiles();
    // }, 24 * 60 * 60 * 1000);
  }

  scheduleTodayDiscoveryBackup() {
    const folder = DISCOVERY_FOLDER || 'discovery';
    const delay = DISCOVERY_DELAY;

    // Are there data changes after last save?
    let hasChanges = false;

    setInterval(async () => {
      if (!this.marketOpen && !hasChanges) {
        return;
      }

      hasChanges = this.marketOpen;

      try {
        const data = await this.getDiscoveryData();

        const s3obj_key = `${folder}/discovery-${moment().tz('America/New_York').format("YYYY-MM-DD")}.json`;

        const putCommand = new PutObjectCommand({
          Bucket: "52highandlows",
          Key: s3obj_key,
          Body: JSON.stringify(data),
          ContentType: "application/json"
        })
        await s3.send(putCommand);
      } catch (err) {
        console.log(err)
      }
    }, delay);
  }

  scheduleCDNUpdate() {
    const cdn_path = DISCOVERY_CDN_PATH;
    const cdn_distribution_id = CDN_DISTRIBUTION_ID;

    if (cdn_path && cdn_distribution_id) {
      const delay = DISCOVERY_CDN_DELAY

      // Are there data changes after last save?
      let hasChanges = false;

      setInterval(async () => {
        if (!this.marketOpen && !hasChanges) {
          return;
        }

        hasChanges = this.marketOpen;

        const timeframes = ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo'];

        Promise.all(timeframes.map(async (tf) => {
          try {
            const data = await this.getDiscoveryData(tf);

            const cdn_s3obj_key = `${cdn_path}/discovery-${tf}.json`;
            const putCommand = new PutObjectCommand({
              Bucket: "momo-cdn-data",
              Key: cdn_s3obj_key,
              Body: JSON.stringify(data),
              ContentType: "application/json"
            })

            await s3.send(putCommand);
            // console.log('>>>>>>>>>>>>>', tf, 'CDN Discovery S3 updated');
          } catch (e) {
            console.log('Error CDN Discovery S3 update', tf, e);
          }
        })).then(async () => {
          const params = {
            DistributionId: cdn_distribution_id, /* required */
            InvalidationBatch: { /* required */
              CallerReference: `${(new Date()).getTime()}`, /* required */
              Paths: { /* required */
                Quantity: 1, /* required */
                Items: [
                  `/${cdn_path}/*`,
                  /* more items */
                ]
              }
            }
          };
          try {
            const invalidationCommand = new CreateInvalidationCommand(params);
            await cloudfront.send(invalidationCommand);
            // console.log('>>>>>>>>>>>>>', 'CDN Invalidated')
          } catch (err1) {
            console.log('Error CDN Invalidation', err1);
          }
        })
      }, delay);
    }
  }

  scheduleMonthlyDiscoveryBackup() {
    const delay = DISCOVERY_DELAY;

    // Are there data changes after last save?
    let hasChanges = false;

    setInterval(() => {
      if (!this.marketOpen && !hasChanges) {
        return;
      }

      hasChanges = this.marketOpen;

      for (const sset of this.securityDatastore._monthlyBaseData) {
        const putCommand = new PutObjectCommand({
          Bucket: "52highandlows",
          Key: sset.s3Key,
          Body: JSON.stringify(Array.from(sset.data.values())),
          ContentType: "application/json"
        })
        s3.send(putCommand)
          .then()
          .catch(err => {
            console.log(err);
          })
      }
    }, 3 * 60 * 1000);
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
        Prefix: folder + '/' + 'discovery'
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
