import Stream = require("stream");

class CsvParser extends Stream.Transform {
  _skipHeaders = false;
  _rowCount = 0;

  constructor(options?: any) {
    super({ objectMode: true });

    if (options && options.skipHeaders) {
      this._skipHeaders = true;
    }
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    if (++this._rowCount == 1 && this._skipHeaders) {
      done();
      return;
    }

    const chunkString: string = chunk.toString();
    const pieces: Array<string> = chunkString.split(/,/);

    this.push(pieces);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = CsvParser;
