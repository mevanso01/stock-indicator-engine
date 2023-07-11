import Stream = require("stream");
import Security = require("../types/Security");

class SecurityParser extends Stream.Transform {
  _exchange;
  _fields = null;

  constructor(exchange) {
    super({ objectMode: true });

    this._exchange = exchange;
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
    let ipoYear;
    let security;

    if (!(chunk instanceof Array)) {
      this.emit(
        "error",
        new Error("SecurityParser encountered: '" + chunk.toString() + "'")
      );
      done();
      return;
    } else if (this._fields == null) {
      this._fields = {
        symbol: chunk.indexOf("Symbol"),
        name: chunk.indexOf("Name"),
        sector: chunk.indexOf("Sector"),
        industry: chunk.indexOf("industry"),
        ipoYear: chunk.indexOf("IPOyear")
      };
      done();
      return;
    }

    // eslint-disable-next-line prefer-const
    ipoYear =
      chunk[this._fields["ipoYear"]] == "n/a"
        ? -1
        : parseInt(chunk[this._fields["ipoYear"]]);

    // eslint-disable-next-line prefer-const
    security = new Security(
      chunk[this._fields["symbol"]],
      chunk[this._fields["name"]],
      chunk[this._fields["sector"]],
      chunk[this._fields["industry"]],
      ipoYear,
      this._exchange
    );

    this.push(security);

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = SecurityParser;
