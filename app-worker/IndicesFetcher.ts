import fs = require("fs");

import LineSplitter = require("../datastream/LineSplitter");
import CsvParser = require("../datastream/CsvParser");
import IndexRecorder = require("../datastream/IndexRecorder");

import SecurityDatastore = require("./SecurityDatastore");

class IndicesFetcher {
  _securityDatastore: SecurityDatastore;

  constructor(securityDatastore: SecurityDatastore) {
    this._securityDatastore = securityDatastore;
  }

  fetch(indexName: string) {
    return new Promise((resolve, reject) => {
      const sourceStream = fs.createReadStream(
        "./data/indices/" + indexName + ".csv"
      );
      const lineSplitter = new LineSplitter();
      const csvParser = new CsvParser({ skipHeaders: true });
      const indexRecorder = new IndexRecorder(this._securityDatastore, indexName);

      sourceStream
        .pipe(lineSplitter)
        .pipe(csvParser)
        .pipe(indexRecorder);

      indexRecorder.on("readable", () => {
        while (indexRecorder.read()) { /* empty */ }
      });

      indexRecorder.on("error", error => {
        reject(error);
      });

      indexRecorder.on("end", () => {
        resolve(null)
      });
    })
  }

  async fetchAll() {
    console.log(this.constructor.name, "Fetching indices data...");
    await this.fetch('dow')
    await this.fetch('spy')
    console.log(this.constructor.name, "Fetching indices done");
  }
}

export = IndicesFetcher;
