import Stream = require("stream");
import Security = require("../types/Security");
import SymbolAllocator from "../app-server/SymbolAllocator";

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

class SecurityParser extends Stream.Transform {
  _exchange;
  _fields = null;

  symbolAllocator: SymbolAllocator;

  constructor(exchange) {
    super({ objectMode: true });

    this._exchange = exchange;
    this.symbolAllocator = DI_container.get(DI_TOKENS.symbolAllocator);
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _transform(chunk, encoding, done: Function) {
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

    const symbol = chunk[this._fields["symbol"]];

    if (this.symbolAllocator.isMySymbol(symbol)) {
      const ipoYear =
        chunk[this._fields["ipoYear"]] == "n/a"
          ? -1
          : parseInt(chunk[this._fields["ipoYear"]]);
      const security = new Security(
        symbol,
        chunk[this._fields["name"]],
        chunk[this._fields["sector"]],
        chunk[this._fields["industry"]],
        ipoYear,
        this._exchange
      );

      this.push(security);
    }

    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = SecurityParser;
