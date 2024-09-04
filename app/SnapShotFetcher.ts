import { ChildProcess, fork } from 'child_process';
import path = require('path')

import SecurityDatastore = require("./SecurityDatastore");
import marketWatcher from './MarketWatcher';
import { SFCommand } from '../types/SnapshotFetcherMsg';
import { SnapshotDataProcessResult } from '../types/SnapshotFetchSubscriber';


class SnapShotFetcher {
  _securityDatastore: SecurityDatastore;
  childP: ChildProcess = null;

  constructor(securityDatastore: SecurityDatastore) {
    this._securityDatastore = securityDatastore;
    this.initChildProcess();
  }

  initChildProcess() {
    console.log('SnapshotFetcher child process creating ...');

    this.childP = fork(path.resolve(__dirname, 'SnapshotFetcherHandler.js'));

    this.childP.on('exit', () => {
      this.initChildProcess();
    })

    this.childP.on('message', (message: SnapshotDataProcessResult) => {
      const { type, timeframe, data } = message;
      const { symbol } = data;
      const security = this._securityDatastore.getSecurity(symbol);
      if (security) {
        if (type === 'squeeze') {
          const { squeeze, atr} = data;
          security.squeezeTF(timeframe, squeeze);
          security.atrTF(timeframe, atr);
          this._securityDatastore.setSecurity(security);
        } else if (type === 'supertrend') {
          const { trend } = data;
          security.trendTF(timeframe, trend);
          this._securityDatastore.setSecurity(security);
        } else if (type === 'agg') {
          const { agg } = data;
          security.aggHistory[timeframe] = agg;
          this._securityDatastore.setSecurity(security);
        } else if (type === 'vwap') {
          const { vwap } = data;
          let vwap_dist = (security.lastTradePrice - vwap) / vwap * 100;
          if (!isNaN(vwap_dist)) {
            vwap_dist = parseFloat(vwap_dist.toFixed(2))
          }
          security.VWAPTF(timeframe, vwap);
          security.VWAP_DISTTF(timeframe, vwap_dist);
          this._securityDatastore.setSecurity(security);
        }
      }
    })
  }

  subscribe(func) {
  }

  fetchAll() {
    const symbols = [];
    this._securityDatastore.forEach(s => {
      symbols.push(s.symbol)
    })

    const command: SFCommand = {
      type: 'fetch-all',
      invokeCnt: 0,
      data: symbols
    }
    this.childP && this.childP.send(command)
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

      invokeCnt += 3;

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
    }, 15 * 60 * 1000)
  }
}

export = SnapShotFetcher;