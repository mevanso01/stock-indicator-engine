import Stream = require("stream");

class QuotedCsvParser extends Stream.Transform {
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
    let chunkString: string;
    let pieces: Array<string>;

    if (++this._rowCount == 1 && this._skipHeaders) {
      done();
      return;
    }

    chunkString = chunk.toString();

    if (chunkString.length > 0 && chunkString[0] == '"') {
      // If the string starts with a leading double-quote,
      // then remove the leading double-quote.
      chunkString = chunkString.substring(1, chunkString.length - 1);
    }

    /* Split the quoted CSV whenever there's a doublequote-comma-doublequote
		 * boundary, but if we find a doublequote-comma boundary that doesn't
		 * have a trailing doublequote then that's okay, split on that too.
		 */
    // eslint-disable-next-line prefer-const
    pieces = chunkString.split(/","?/);

    this.push(pieces);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = QuotedCsvParser;
