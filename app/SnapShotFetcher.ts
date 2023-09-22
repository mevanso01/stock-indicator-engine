import os = require('os');
import { ChildProcess, fork } from 'child_process';
import path = require('path')
import moment = require("moment-timezone");

import SecurityDatastore = require("./SecurityDatastore");
import { getSnapshotBars, getSnapshotTickers } from './Api';
import marketWatcher from './MarketWatcher';
import { SFCommand, SFResult } from '../types/SnapshotFetcherMsg';

class SnapShotFetcher {
  _securityDatastore: SecurityDatastore;
  _callbacks: Array<any>;
  childP: ChildProcess = null;

  constructor(securityDatastore: SecurityDatastore) {
    this._securityDatastore = securityDatastore;
    this._callbacks = [];
    this.initChildProcess();
  }

  isMultiProcessMode() {
    return os.cpus().length > 1
  }

  initChildProcess() {
    if (this.isMultiProcessMode()) {
      console.log('SnapshotFetcher child process creating ...');

      this.childP = fork(path.resolve(__dirname, 'SnapshotFetcherHandler.js'));

      this.childP.on('exit', () => {
        this.initChildProcess();
      })

      this.childP.on('message', (message: SFResult) => {
        for (const func of this._callbacks) {
          try {
            func(message.symbol, message.baseData, message.timeframe, message.aggs, message.invokeCnt);
          } catch (err) { /* empty */ }
        }
      })
    }
  }

  subscribe(func) {
    this._callbacks.push(func);
  }

  async fetchOne(symbol, tickerBaseData, tf: Array<string> = null, invokeCnt = 0) {
    const timeframes = [{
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

        for (const func of this._callbacks) {
          try {
            func(symbol, tickerBaseData, timeframe, aggs, invokeCnt);
          } catch (err) { /* empty */ }
        }
      } catch (err) {
        // console.log(`SnapShotFetcher err ${symbol} ${timeframe['val']}:`, err);
      }
    }
  }

  /**
   * 
   * @param timeframe Array of timeframes to fetch
   * @param invokeCnt An integer that shows current cron job invoke count
   */
  async fetchAll(timeframe: Array<string> = null, invokeCnt = 0) {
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
    this._securityDatastore.forEach(({ symbol }) => {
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
        return this.fetchOne(symbol, tickerBaseData, timeframe, invokeCnt);
      }))
    }
  }


  schedule() {
    let invokeCnt = 0;

    // Are there data changes after last save?
    let hasChanges = false;

    setInterval(() => {
      if (!marketWatcher.marketOpen && !hasChanges) {
        return;
      }

      hasChanges = marketWatcher.marketOpen;

      invokeCnt ++;

      console.log('SnapshotFetcher cron invoked', invokeCnt);

      if (this.isMultiProcessMode()) {
        const symbols = [];
        this._securityDatastore.forEach(s => {
          symbols.push(s.symbol)
        })
        const command: SFCommand = {
          type: 'fetch',
          invokeCnt,
          data: symbols
        }
        this.childP && this.childP.send(command)
      } else {
        (async (cnt) => {
          let timeframes = ['15m'];
          if (cnt % 3 === 0) {
            timeframes = ['15m', '30m', '1h', '2h', '4h', '1d']
          }

          try {
            console.log('SnapshotFetcher cron invoked');
            await this.fetchAll(timeframes, cnt);
          } catch (e) {
            console.log(e)
          }
        })(invokeCnt)
      }
    }, 5 * 60 * 1000)
  }
}

export = SnapShotFetcher;