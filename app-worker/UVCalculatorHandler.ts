import UVCalculator = require("./UVCalculator");
import { UVCommand, UVResult } from "../types/UVCalcMsg";


class UVCalculatorHandler {

  constructor() {
    console.log('Child Process running for UVCalculator');

    this.init();
  }

  init() {
    process.on('message', (message: UVCommand) => {
      if (message.type === 'calc') {
        this.calculateUV(message);
      }
    });
  }

  calculateUV(message: UVCommand) {
    const { symbol, volAggHistory, volAvgData, timestamp } = message;
    const calcResult = UVCalculator.calc(volAggHistory, volAvgData, timestamp);
    if (calcResult) {
      const param: UVResult = {
        type: 'calc',
        symbol,
        result: calcResult
      }
      process.send && process.send(param);
    }
  }
}

new UVCalculatorHandler();
