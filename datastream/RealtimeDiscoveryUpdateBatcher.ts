import * as Stream from 'stream';
import SecurityDatastore = require('../app-worker/SecurityDatastore');
import TradePrice = require('../types/TradePrice');
import AlpacaHalt = require('../types/AlpacaHalt');
import AlpacaLULD = require('../types/AlpacaLULD');
import { RealtimeDiscoveryUpdateChunk, RealtimeDiscoveryUpdateItem } from '../types/RealtimeDiscoveryUpdateItem';

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

class RealtimeDiscoveryUpdateBatcher extends Stream.Transform {
  _config;
  securityDatastore: SecurityDatastore;
  buffer: Map<string, RealtimeDiscoveryUpdateItem>;

  constructor(config: any) {
    super({ objectMode: true });

    this._config = config;
    this.securityDatastore = DI_container.get(DI_TOKENS.datastore);
    this.buffer = new Map();

    setInterval(() => this.flushBuffer(), this._config.get('realtimeEmitFrequency'));
  }

  getUpdateItem(symbol: string): RealtimeDiscoveryUpdateItem {
    if (!this.buffer.has(symbol)) {
      this.buffer.set(symbol, {
        symbol
      });
    }
    return this.buffer.get(symbol);
  }

  _transform(
    chunk: TradePrice | AlpacaHalt | AlpacaLULD | RealtimeDiscoveryUpdateChunk,
    encoding: BufferEncoding,
    callback: Stream.TransformCallback): void {
    /** not empty */
    if (chunk instanceof TradePrice) {
      const updateItem = this.getUpdateItem(chunk.symbol);
      updateItem.price = chunk.price;
    } else if (chunk instanceof AlpacaHalt) {
      const updateItem = this.getUpdateItem(chunk.symbol);
      if (chunk.isHalt()) {
        updateItem.halt = 1;
        updateItem.luld = -1;
      } else if (chunk.isResume()) {
        updateItem.halt = -1;
      }
    } else if (chunk instanceof AlpacaLULD) {
      const updateItem = this.getUpdateItem(chunk.symbol);
      if (chunk.isRelease()) {
        updateItem.luld = -1;
      } else {
        updateItem.luld = [chunk.up, chunk.down];
      }
    } else {
      const updateItem = this.getUpdateItem(chunk.symbol);
      if (chunk.type === 'momentum') {
        updateItem.momentum = []         // This means to populate momentum for this symbol in the buffer
      } else if (chunk.type === 'tradecount') {
        updateItem.tradecount = [];
      } else if (chunk.type === 'moneyflow') {
        updateItem.moneyflow = [];
      } else if (chunk.type === 'realvol') {
        updateItem.volume = [];
      } else if (chunk.type === 'uvol') {
        updateItem.uvol = [];
      } else if (chunk.type === 'squeeze') {
        if (!updateItem.squeeze) {
          updateItem.squeeze = {};
        }
        updateItem.squeeze[chunk.timeframe] = chunk.value;
      } else if (chunk.type === 'atr') {
        if (!updateItem.atr) {
          updateItem.atr = {};
        }
        updateItem.atr[chunk.timeframe] = chunk.value;
      } else if (chunk.type === 'trend') {
        if (!updateItem.trend) {
          updateItem.trend = {};
        }
        updateItem.trend[chunk.timeframe] = chunk.value;
      } else if (chunk.type === 'vwap_dist') {
        if (!updateItem.vwap_dist) {
          updateItem.vwap_dist = {};
        }
        updateItem.vwap_dist[chunk.timeframe] = chunk.value;
      } else if (chunk.type === 'gap') {
        updateItem.gap = chunk.value;
      } else if (chunk.type === 'news') {
        updateItem.lastNewsAt = chunk.value;
      } else if (chunk.type === 'trending') {
        updateItem.trending = chunk.value;
      } else if (chunk.type === 'vwap_slope') {
        updateItem.vwap_slope = [];
      }
    }

    callback();
  }

  _flush(callback: Stream.TransformCallback): void {
    callback();
  }

  flushBuffer() {
    const batch: Array<RealtimeDiscoveryUpdateItem> = [];
    const iterator = this.buffer.values();
    let record = iterator.next();
    while (!record.done) {
      const updateItem: RealtimeDiscoveryUpdateItem = record.value;
      const security = this.securityDatastore.getSecurity(updateItem.symbol);
      if (security) {
        if (updateItem.price) {
          const priceDist = security.getPriceDistList();
          updateItem.price_dist = priceDist as Array<Array<number>>;
        }
        if (updateItem.momentum) {
          const momentum = security.getMomentumList();
          updateItem.momentum = [
            momentum['m15'],
            momentum['m30'],
            momentum['m60'],
            momentum['m120'],
            momentum['m240'],
            momentum['m'],
            momentum['m1w'],
            momentum['m1m'],
            momentum['m1'],
            momentum['m5']
          ]
        }
        if (updateItem.tradecount) {
          updateItem.tradecount = security.getTradeCount();
        }
        if (updateItem.volume) {
          updateItem.volume = security.getMoneyFlow(null, true);
        }
        if (updateItem.moneyflow) {
          updateItem.moneyflow = security.getMoneyFlow(null);
        }
        if (updateItem.uvol) {
          const uvol = security.getUVolList();
          updateItem.uvol = [
            uvol['u15m'],
            uvol['u30m'],
            uvol['u1h'],
            uvol['u2h'],
            uvol['u4h'],
            uvol['u'],
            uvol['u1W'],
            uvol['u1M'],
            uvol['u1m'],
            uvol['u5m']
          ]
        }
        if (updateItem.vwap_slope) {
          updateItem.vwap_slope = security.getVWapSlopeList();
        }

        batch.push(updateItem);
      } else {
        updateItem.momentum = null;
      }

      record = iterator.next();
    }

    this.push(batch);

    this.buffer.clear();
  }
}

export default RealtimeDiscoveryUpdateBatcher;
