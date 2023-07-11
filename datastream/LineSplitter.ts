import Stream = require("stream");

class LineSplitter extends Stream.Transform {
  _leftoverStringData = "";

  constructor() {
    super({ objectMode: true });
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    let lines: Array<string>;
    chunk = this._leftoverStringData + chunk.toString();

    // eslint-disable-next-line prefer-const
    lines = chunk.split(/\r?\n/);

    if (lines.length > 0) {
      this._leftoverStringData = lines[lines.length - 1];

      lines.splice(0, lines.length - 1).forEach(this.push.bind(this));
    }

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    const lines = this._leftoverStringData.split(/\r?\n/);

    if (lines.length > 0) {
      if (lines[lines.length - 1] != "") {
        // TODO: FIXME: XXX: perhaps log this?
      }

      lines.splice(0, lines.length - 1).forEach(this.push.bind(this));
    } else {
      this.emit(
        "error",
        "LineSplitter has leftover data that doesn't end on a line boundary: " +
          this._leftoverStringData
      );
    }

    done();
  }
}

export = LineSplitter;
