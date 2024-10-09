import fs = require("fs");
import LineSplitter = require("../datastream/LineSplitter");
import QuotedCsvParser = require("../datastream/QuotedCsvParser");
import SecurityParser = require("../datastream/SecurityParser");
import Security = require("../types/Security");
import SecurityDatastore = require("./SecurityDatastore");

class SymbolSeeder {
  _securityDatastore: SecurityDatastore;

  constructor(securityDatastore: SecurityDatastore) {
    this._securityDatastore = securityDatastore;
  }

  fetch(exchange: string) {
    return new Promise((resolve, reject) => {
      const sourceStream = fs.createReadStream(
        "./data/securities/" + exchange + ".csv"
      );
      const lineSplitter = new LineSplitter();
      const quotedCsvParser = new QuotedCsvParser({ skipHeaders: false });
      const securityParser = new SecurityParser(exchange);
  
      sourceStream
        .pipe(lineSplitter)
        .pipe(quotedCsvParser)
        .pipe(securityParser);
  
      securityParser.on("readable", () => {
        let security: Security;
  
        while ((security = securityParser.read())) {
          const s = this._securityDatastore.getSecurity(security.symbol)
          if (s) { // Set security info
            s.name = security.name
            s.sector = security.sector
            s.industry = security.industry
            s.ipoYear = security.ipoYear
            s.exchange = security.exchange
            this._securityDatastore.setSecurity(s)
          }
        }
      });
   
      securityParser.on("error", error => {
        console.log("SymbolSeeder encountered an error:", error);
        reject(error)
      });
  
      securityParser.on("end", () => {
        resolve(null)
      });
    })
  }

  async fetchAll() {
    await this.fetch('amex')
    await this.fetch('nasdaq')
    await this.fetch('nyse')
  }
}

export = SymbolSeeder;
