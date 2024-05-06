class AlpacaLULD {
  symbol: string;
  up: number;
  down: number;
  indicator: string;
  timestamp: Date;
  tape: string;

  constructor(data) {
    this.symbol = data.S;
    this.up = data.u;
    this.down = data.d;
    this.indicator = data.i;
    this.timestamp = new Date(data.t);
    this.tape = data.z;
  }

  isRelease() {
    return !this.up && !this.down;
  }
}

export = AlpacaLULD;
