const haltCodes = ["2", "E", "F", "H", "P"];
const resumeCodes = ["3", "Q", "T"];

class AlpacaHalt {
  symbol: string;
  statusCode: string;
  statusMsg: string;
  reasonCode: string;
  reasonMsg: string;
  timestamp: Date;
  tape: string;

  constructor(data) {
    this.symbol = data.S;
    this.statusCode = data.sc;
    this.statusMsg = data.sm;
    this.reasonCode = data.rc;
    this.reasonMsg = data.rm;
    this.timestamp = new Date(data.t);
    this.tape = data.z;
  }

  isHalt() {
    return haltCodes.includes(this.statusCode);
  }

  isResume() {
    return resumeCodes.includes(this.statusCode);
  }
}

export = AlpacaHalt;
