import Stream = require("stream");
import SymbolAllocator from "../app-server/SymbolAllocator";
import SecurityDatastore = require("../app-worker/SecurityDatastore");
import SymbolFetcher = require("../app-worker/SymbolFetcher");
import YearHighLowFetcher = require('../app-worker/YearHighLowFetcher');
import ClosePriceFetcher = require("../app-worker/ClosePriceFetcher");
import Security = require("../types/Security");
import Trade = require("../types/Trade");
import TradePrice = require("../types/TradePrice");
import Aggregate = require("../types/Aggregate");

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';

class MissingSymbolSupplier extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  symbolAllocator: SymbolAllocator;
  symbolFetcher: SymbolFetcher;
  yearHighLowFetcher: YearHighLowFetcher;
  closePriceFetcher: ClosePriceFetcher;

  constructor(symbolFetcher: SymbolFetcher, yearHighLowFetcher: YearHighLowFetcher, closePriceFetcher: ClosePriceFetcher) {
    super({objectMode: true});

    this.securityDatastore = DI_container.get(DI_TOKENS.datastore);
    this.symbolAllocator = DI_container.get(DI_TOKENS.symbolAllocator);
    this.symbolFetcher = symbolFetcher;
    this.yearHighLowFetcher = yearHighLowFetcher;
    this.closePriceFetcher = closePriceFetcher;
  }

  _transform(chunk: any, encoding: BufferEncoding, callback: Stream.TransformCallback): void {
    if (chunk instanceof Trade || chunk instanceof TradePrice || chunk instanceof Aggregate) {
      if (this.securityDatastore.getSecurity(chunk.symbol)) {
        this.push(chunk);
        callback();
      } else {
        callback();
        this.process(chunk.symbol)
          .then(() => {
            this.push(chunk);
          })
          .catch(err => {
            console.log(
              "MissingSymbolSupplier._transform() encountered an error: ",
              err
            );
          })
      }
    } else {
      console.log(
        "MissingSymbolSupplier._transform() encountered an invalid symbol: ",
        chunk
      );
      callback();
    }
  }

  async process(symbol: string) {
    if (!this.symbolAllocator.isMySymbol(symbol)) {
      return;
    }
    let security: Security = this.securityDatastore.getSecurity(symbol);
    if (!security) {
      // console.log(
      //   "MissingSymbolSupplier.process triggered:",
      //   symbol
      // );
      try {
        security = new Security(symbol);
        this.securityDatastore.setSecurity(security);

        await this.yearHighLowFetcher.fetchOne(symbol);
        await this.symbolFetcher.fetchDetailsOne(symbol);
        await this.closePriceFetcher.single(symbol);

        security = this.securityDatastore.getSecurity(symbol);
        await security.fetchStockSplits();
        await security.fetchAggHistoryDetails();
      } catch (err) {
        console.log(
          "MissingSymbolSupplier.process() encountered an error: ",
          symbol,
          err
        );
      }
    }
  }

  _flush(callback: Stream.TransformCallback): void {
    callback();
  }
}

export = MissingSymbolSupplier;
