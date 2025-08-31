import * as Stream from 'stream';
import SecurityDatastore = require('../app-worker/SecurityDatastore');
import { RealtimeAlertUpdateChunk, RealtimeAlertUpdateItem } from '../types/RealtimeAlertUpdateItem';

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

class RealtimeAlertUpdateBatcher extends Stream.Transform {
  _config;
  securityDatastore: SecurityDatastore;
  buffer: Map<string, RealtimeAlertUpdateItem>;

  constructor(config: any) {
    super({ objectMode: true });

    this._config = config;
    this.securityDatastore = DI_container.get(DI_TOKENS.datastore);
    this.buffer = new Map();

    setInterval(() => this.flushBuffer(), this._config.get('realtimeEmitFrequency'));
  }

  getUpdateItem(symbol: string): RealtimeAlertUpdateItem {
    if (!this.buffer.has(symbol)) {
      this.buffer.set(symbol, {
        symbol
      });
    }
    return this.buffer.get(symbol);
  }

  _transform(
    chunk: RealtimeAlertUpdateChunk,
    encoding: BufferEncoding,
    callback: Stream.TransformCallback): void {

    const updateItem = this.getUpdateItem(chunk.symbol);
    if (chunk.type === 'uvol') {
      if (!updateItem.uvol) {
        updateItem.uvol = {};
      }
      if (!updateItem.uvol[chunk.timeframe]) {
        updateItem.uvol[chunk.timeframe] = [];
      }
      updateItem.uvol[chunk.timeframe].push({
        prev_uv: chunk.value.prev_uv,
        uv: chunk.value.uv
      });
    } else if (chunk.type === 'vwap_dist') {
      if (!updateItem.vwap_dist) {
        updateItem.vwap_dist = {};
      }
      if (!updateItem.vwap_dist[chunk.timeframe]) {
        updateItem.vwap_dist[chunk.timeframe] = [];
      }
      updateItem.vwap_dist[chunk.timeframe].push({
        prev_vwap_dist: chunk.value.prev_vwap_dist,
        vwap_dist: chunk.value.vwap_dist,
        vwap: chunk.value.vwap
      })
    }

    callback();
  }

  _flush(callback: Stream.TransformCallback): void {
    callback();
  }

  flushBuffer() {
    const batch: Array<RealtimeAlertUpdateItem> = [];
    const iterator = this.buffer.values();
    let record = iterator.next();
    while (!record.done) {
      const updateItem: RealtimeAlertUpdateItem = record.value;
      batch.push(updateItem);
      record = iterator.next();
    }

    this.push(batch);

    this.buffer.clear();
  }
}

export default RealtimeAlertUpdateBatcher;
