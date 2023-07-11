class Halt {
  symbol: string;
  type: string;       // 'halt', 'resume'
  reasonCode: string;

  constructor(symbol: string, type: string, reasonCode: string) {
    this.symbol = symbol;
    this.type = type;
    this.reasonCode = reasonCode;
  }
}

export = Halt;