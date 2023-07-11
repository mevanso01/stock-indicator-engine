import Stream = require("stream");

class TradeMessageFilter extends Stream.Transform {
  constructor() {
    super({ objectMode: true });
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    const chunkString: string = chunk.toString();

    /* Trade messages start with a 'T', and we don't care about
		 * other kinds of messages.
		 */
    if (chunkString.length > 0 && chunkString[0] == "T") {
      this.push(chunk);
    }

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = TradeMessageFilter;
