import { EventEmitter } from "stream";
import moment = require("moment-timezone");

import { SFCommand } from "../types/SnapshotFetcherMsg";
import { SnapshotDataProcessResult, SnapshotFetchEvent, SnapshotFetchSubscriber, SnapshotFetchTimeframe } from "../types/SnapshotFetchSubscriber";
import { getSnapshotTickers, getSnapshotBars } from "../services/Api";

import SqueezeRecorder = require("./SqueezeRecorder");
import SuperTrendRecorder = require("./SuperTrendRecorder");
import AggHistoryRecorder = require("./AggHistoryRecorder");
import VwapRecorder = require("./VwapRecorder");

class SnapshotFetcherHandler {
  symbols: Array<string> = [];
  subscribers: Array<EventEmitter & SnapshotFetchSubscriber> = [];

  constructor () {
    console.log('Child Process running for SnapshotFetcher');

    this.init();
  }

  init () {
    process.on('message', (message: SFCommand) => {
      if (message.type === 'fetch') {
        if (Array.isArray(message.data)) {
          this.symbols = message.data;
        }
        this.handleFetch(message.invokeCnt);
      } else if (message.type === 'fetch-all') {
        if (Array.isArray(message.data)) {
          this.symbols = message.data;
        }
        this.fetchAll();
      }
    })
  }

  async handleFetch (invokeCnt: number) {
    let timeframes = [];
    if (invokeCnt % 3 === 0) {
      timeframes = ['15m', '30m', '1h', '2h', '4h', '1d']
    }

    try {
      console.log('SnapshotFetcher cron invoked', invokeCnt);
      await this.fetchAll(timeframes, invokeCnt);
    } catch (e) {
      console.log(e)
    }
  }

  /**
   * 
   * @param timeframes Array of timeframes to fetch
   * @param invokeCnt An integer that shows current cron job invoke count
   */
  async fetchAll(timeframes: Array<string> = null, invokeCnt = 0) {
    let tickers = []
    try {
      tickers = await getSnapshotTickers()
    } catch (e) {
      tickers = []
    }

    const groups = []
    let index = 0
    const STEP = 20
    let group = []
    this.symbols.forEach(symbol => {
      if (index >= STEP) {
        groups.push(group)
        index = 0
        group = []
      }
      index = index + 1
      group.push(symbol)
    })
    if (group.length > 0) groups.push(group);

    for (const group of groups) {
      await Promise.all(group.map(symbol => {
        const tickerBaseData = tickers.find(item => item.ticker === symbol)
        return this.fetchOne(symbol, tickerBaseData, timeframes, invokeCnt);
      }))
    }
  }

  async fetchOne(symbol, tickerBaseData, tf: Array<string> = null, invokeCnt = 0) {
    const timeframes: Array<SnapshotFetchTimeframe> = [{
      val: '15m',
      delta_time: 30,
      interval: 'minute',
      multiplier: 15
    }, {
      val: '30m',
      delta_time: 15,
      interval: 'minute',
      multiplier: 30
    }, {
      val: '1h',
      delta_time: 15,
      interval: 'hour',
      multiplier: 1
    }, {
      val: '2h',
      delta_time: 15,
      interval: 'hour',
      multiplier: 2
    }, {
      val: '4h',
      delta_time: 15,
      interval: 'hour',
      multiplier: 4
    }, {
      val: '1d',
      delta_time: 200,
      interval: 'day',
      multiplier: 1
    }, {
      val: '1w',
      delta_time: 600,
      interval: 'week',
      multiplier: 1
    }, {
      val: '1mo',
      delta_time: 1200,
      interval: 'month',
      multiplier: 1
    }]

    for (const timeframe of timeframes) {
      if (tf && !tf.includes(timeframe.val)) {
        continue;
      }

      const delta_time = timeframe['delta_time'];
      const interval = timeframe['interval'];
      const multiplier = timeframe['multiplier'];

      const from_date = moment().subtract(delta_time, 'days').tz('America/New_York').format('YYYY-MM-DD');
      const to_date = moment().tz('America/New_York').format('YYYY-MM-DD');
      try {
        let aggs = await getSnapshotBars({
          symbol,
          from_date,
          to_date,
          interval: interval,
          multipler: multiplier,
          sort: 'desc'
        })
        if (!Array.isArray(aggs) || aggs.length === 0) {
          throw "empty data retrieved"
        }

        // if 4h, get more data, for next 15 days
        if (timeframe.val === '4h') {
          const from_date1 = moment().subtract(delta_time * 2, 'days').tz('America/New_York').format('YYYY-MM-DD');
          const to_date1 = moment().subtract(delta_time + 1, 'days').tz('America/New_York').format('YYYY-MM-DD');
          const aggs1 = await getSnapshotBars({
            symbol,
            from_date: from_date1,
            to_date: to_date1,
            interval: interval,
            multipler: multiplier,
            sort: 'desc'
          })
          if (Array.isArray(aggs1) && aggs1.length > 0) {
            aggs = [
              ...aggs,
              ...aggs1
            ]
          }
        }

        for (const module of this.subscribers) {
          module.onFetchComplete(symbol,tickerBaseData, timeframe, aggs, invokeCnt);
        }
      } catch (err) {
        // console.log(`SnapShotFetcher err ${symbol} ${timeframe['val']}:`, err);
      }
    }
  }

  subscribe(module: EventEmitter & SnapshotFetchSubscriber) {
    this.subscribers.push(module);
    module.on(SnapshotFetchEvent.ProcessCompleteEvent, (data: SnapshotDataProcessResult) => {
      process.send && process.send(data);
    });
  }
}

const handler = new SnapshotFetcherHandler();
handler.subscribe(new SqueezeRecorder());
handler.subscribe(new SuperTrendRecorder());
handler.subscribe(new AggHistoryRecorder());
handler.subscribe(new VwapRecorder());
