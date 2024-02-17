import Stream = require("stream");
import Trade = require("../types/Trade");

class TradeMessageParser extends Stream.Transform {
  regex: RegExp;

  constructor() {
    super({ objectMode: true });
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    const chunkString: string = chunk.toString();
    const matches = this.regex.exec(chunkString);
    let trade;

    if (matches == null || matches[10].length != 17) {
      // TODO: FIXME: XXX: log this
      done();
      return;
    }

    // eslint-disable-next-line prefer-const
    trade = new Trade(matches[1], parseFloat(matches[8]), Date.now());

    this.push(trade);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}
TradeMessageParser.prototype.regex = /^T,([^,]*),([^,]*),([^,]*),([^,]*),([^,]*),([^,]*),([^,]*),([^,]*),([^,]*),([^,]*)$/;

export = TradeMessageParser;
