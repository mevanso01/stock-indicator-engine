import fs = require("fs");
import LineSplitter = require("../datastream/LineSplitter");
import SiccodeMap = require("./SiccodeMap");
import LeveragedEtfService = require("./LeveragedEtfService");

class SiccodeFetcher {
  _siccodeMap: SiccodeMap;
  _leveragedEtfService: LeveragedEtfService;

  constructor(siccodeMap: SiccodeMap) {
    this._siccodeMap = siccodeMap;
    this._leveragedEtfService = new LeveragedEtfService();
  }

  fetchMain() {
    return new Promise((resolve, reject) => {
      const sourceStream = fs.createReadStream(
        "./data/siccode/siccode.csv"
      );
      const lineSplitter = new LineSplitter();

      sourceStream
        .pipe(lineSplitter)

      lineSplitter.on("readable", () => {
        let line = null;
        let industry = null;
        // let sector = null;
        let firstLinePassed = false;

        while ((line = lineSplitter.read())) {
          if (!firstLinePassed) {
            firstLinePassed = true;
            continue;
          }

          const arr = line.split(",");

          if (arr[0]) industry = arr[0]
          // if (arr[1]) sector = arr[1]
          if (arr[2]) {
            if (industry) {
              const sic_range = arr[2].trim();
              const m = /^(?<sic1>\d+)(-(?<sic2>\d+))?$/.exec(sic_range)
              if (m) {
                // eslint-disable-next-line prefer-const
                let { sic1, sic2 } = m.groups;
                if (!sic2) sic2 = sic1;
                for (let i = Number(sic1) ; i <= Number(sic2) ; i ++) {
                  this._siccodeMap.addSiccode(industry, i);
                }
              }
            }
          }
        }
      });

      lineSplitter.on("error", error => {
        console.log("Siccode Fetcher encountered an error:", error);
        reject(error)
      });

      lineSplitter.on("end", () => {
        resolve(null)
      });
    })
  }

  fetchADR() {
    return new Promise((resolve, reject) => {
      const sourceStream = fs.createReadStream(
        "./data/siccode/adr.csv"
      );
      const lineSplitter = new LineSplitter();

      sourceStream
        .pipe(lineSplitter)

      lineSplitter.on("readable", () => {
        let line = null;
        let firstLinePassed = false;

        while ((line = lineSplitter.read())) {
          if (!firstLinePassed) {
            firstLinePassed = true;
            continue;
          }

          const arr = line.split(",");
          const symbol = arr[0].trim();
          if (symbol) {
            this._siccodeMap.addADR(symbol.toUpperCase());
          }
        }
      });

      lineSplitter.on("error", error => {
        console.log("Siccode Fetcher encountered an error:", error);
        reject(error)
      });

      lineSplitter.on("end", () => {
        resolve(null)
      });
    })
  }

  fetchETF() {
    return new Promise((resolve, reject) => {
      const sourceStream = fs.createReadStream(
        "./data/siccode/etf.csv"
      );
      const lineSplitter = new LineSplitter();

      sourceStream
        .pipe(lineSplitter)

      lineSplitter.on("readable", () => {
        let line = null;
        let firstLinePassed = false;

        while ((line = lineSplitter.read())) {
          if (!firstLinePassed) {
            firstLinePassed = true;
            continue;
          }

          const arr = line.split(",");
          const symbol = arr[0].trim();
          if (symbol) {
            this._siccodeMap.addETF(symbol.toUpperCase());
          }
        }
      });

      lineSplitter.on("error", error => {
        console.log("Siccode Fetcher encountered an error:", error);
        reject(error)
      });

      lineSplitter.on("end", () => {
        resolve(null)
      });
    })
  }

  async fetchLeveragedETF() {
    const result = await this._leveragedEtfService.loadSymbols();
    this._siccodeMap.setLeveragedETFs(result.symbols);
    console.info(
      `Loaded ${result.symbols.length} leveraged ETFs from ${result.source}`
    );
  }

  async updateLeveragedETF() {
    const result = await this._leveragedEtfService.refresh();
    this._siccodeMap.setLeveragedETFs(result.symbols);
    return {
      bucket: result.bucket,
      key: result.key,
      count: result.count
    };
  }

  async fetchAll() {
    await this.fetchMain();
    await this.fetchADR();
    await this.fetchETF();
    await this.fetchLeveragedETF();
  }
}

export = SiccodeFetcher;
