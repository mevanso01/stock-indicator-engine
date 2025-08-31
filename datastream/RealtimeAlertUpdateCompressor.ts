import * as Stream from 'stream';
import { RealtimeAlertUpdateItem } from '../types/RealtimeAlertUpdateItem';

class RealtimeAlertUpdateCompressor extends Stream.Transform {
  constructor() {
    super({ objectMode: true });
  }

  compressItem(item: RealtimeAlertUpdateItem) {
    return [
      item.symbol,
      item.vwap_dist?.['1d'] || null,
      item.uvol?.['1d'] || null,
    ]
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    const batch: Array<RealtimeAlertUpdateItem> = chunk;

    const compressed = batch.map(item => this.compressItem(item));

    this.push(compressed);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export default RealtimeAlertUpdateCompressor;
