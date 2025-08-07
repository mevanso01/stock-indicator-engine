import * as Stream from 'stream';
import { RealtimeUpdateItem } from '../types/RealtimeUpdateItem';

class RealtimeDiscoveryUpdateCompressor extends Stream.Transform {
  constructor() {
    super({ objectMode: true });
  }

  compressItem(item: RealtimeUpdateItem) {
    return [
      item.symbol,
      item.price,
      item.price_dist || null,
      item.momentum || null,
      item.volume || null,
      item.moneyflow || null,
      item.halt || null,
      item.luld || null,
      item.squeeze || null,
      item.atr || null,
      item.trend || null,
      item.vwap_dist || null,
      item.tradecount || null,
      item.gap || null,
      item.uvol || null,
      item.lastNewsAt || null,
      item.trending || null,
      item.vwap_slope || null
    ]
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    const batch: Array<RealtimeUpdateItem> = chunk;

    const compressed = batch.map(item => this.compressItem(item));

    this.push(compressed);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export default RealtimeDiscoveryUpdateCompressor;
