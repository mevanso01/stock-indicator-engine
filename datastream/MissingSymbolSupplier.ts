import Stream = require("stream");
import SecurityDatastore = require("../app/SecurityDatastore");
import SymbolFetcher = require("../app/SymbolFetcher");
import YearHighLowFetcher = require('../app/YearHighLowFetcher');
import ClosePriceFetcher = require("../app/ClosePriceFetcher");
import UVCalculator = require("./UVCalculator");
import Security = require("../types/Security");
import Trade = require("../types/Trade");
import TradePrice = require("../types/TradePrice");
import Aggregate = require("../types/Aggregate");

class MissingSymbolSupplier extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  symbolFetcher: SymbolFetcher;
  yearHighLowFetcher: YearHighLowFetcher;
  closePriceFetcher: ClosePriceFetcher;
  UV: UVCalculator;

  constructor(securityDatastore: SecurityDatastore, symbolFetcher: SymbolFetcher, yearHighLowFetcher: YearHighLowFetcher, closePriceFetcher: ClosePriceFetcher, UV: UVCalculator) {
    super({objectMode: true});

    this.securityDatastore = securityDatastore;
    this.symbolFetcher = symbolFetcher;
    this.yearHighLowFetcher = yearHighLowFetcher;
    this.closePriceFetcher = closePriceFetcher;
    this.UV = UV;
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
        // await this.UV.singleWeekMonthly(security);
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
