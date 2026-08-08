import _Map = require("collections/map");

class SiccodeMap {
  data: _Map<string, any>;
  codeMap: _Map<string, string>;
  adrList: Array<string>;
  etfList: Array<string>;
  leveragedETFList: Array<string>;

  constructor() {
    this.data = new _Map<string, Array<any>>();
    this.codeMap = new _Map<string, string>();
    this.adrList = [];
    this.etfList = ["VXX","DJIA","SDS","SSO","SPX","SPY","IWN","FAS","FAZ","NDX","IXIC","NYA","MID","XAU","XOI","RUT","XLF","DIA","VIX","TNA","QLD","UPRO","ERX","DDM","UST","TLT"];
    this.leveragedETFList = [];
  }

  addSiccode(industry, siccode) {
    industry = industry.toUpperCase();
    siccode = `${siccode}`;

    if (!this.data.has(industry)) {
      this.data.set(industry, []);
    }

    const industryItem = this.data.get(industry);
    if (industryItem.indexOf(siccode) === -1) {
      industryItem.push(siccode);
      this.data.set(industry, industryItem);
      this.codeMap.set(siccode, industry);
    }
  }

  addADR(symbol) {
    if (symbol) {
      this.adrList.push(symbol.toUpperCase());
    }
  }

  addETF(symbol) {
    if (symbol) {
      this.etfList.push(symbol.toUpperCase());
    }
  }

  addLeveragedETF(symbol) {
    if (symbol) {
      this.leveragedETFList.push(symbol.toUpperCase());
    }
  }

  setLeveragedETFs(symbols: Array<string>) {
    this.leveragedETFList = symbols.map(symbol => symbol.toUpperCase());
  }

  getIndustry(siccode) {
    return this.codeMap.get(`${siccode}`);
  }

  isADR(symbol = "") {
    return this.adrList.includes(symbol.toUpperCase());
  }

  isETF(symbol = "") {
    return this.etfList.includes(symbol.toUpperCase());
  }

  isLeveragedETF(symbol = "") {
    return this.leveragedETFList.includes(symbol.toUpperCase());
  }

  compressIndustry(industry) {
    const map = {
      "CONSUMER GOODS": 1,
      "HEALTHCARE": 2,
      "BIOTECH": 16,
      "BASIC INDUSTRIES": 3,
      "ENERGY": 4,
      "PUBLIC UTILITIES": 5,
      "COMMUNICATIONS": 6,
      "CONSUMER SVC": 7,
      "BUSINESS SVC": 8,
      "TECHNOLOGY": 9,
      "TRANSPORTATION": 10,
      "CAPITAL GOODS": 11,
      "CONSUMER DISC": 12,
      "FINANCE": 13,
      "SPAC": 14,
      "REAL ESTATE": 15,
      "ADR": 81,
      "ETF": 82,
      "LEVERAGED ETF": 83,
      "OTHER": 98,
      "MISCELLANEOUS": 99
    }
    return map[industry] || 0;
  }
}

export = SiccodeMap;