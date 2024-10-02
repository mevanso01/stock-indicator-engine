import Polygon from './Polygon';

class PolygonProcessor {
  private polygonClient: Polygon;

  constructor() {
    this.polygonClient = new Polygon();
    this.polygonClient.subscribe(['T.*'/*, 'AM.*'*/]);

    this.init();
  
    this.listenStatus();
    this.listenTrade()
    this.listenAgg()
    this.listenHalt()
    this.listenLULD()
  }

  init() {
    process.on('message', (message: PolygonCommand) => {
      if (message.t === 'Connect') {
        this.polygonClient && this.polygonClient.connect();
      }
    })
  }

  listenStatus() {
    this.polygonClient.on('Status', status => {
      const message: PolygonEvent = {
        t: 'Status',
        c: status
      }
      process.send && process.send(message);
    });
  }

  listenTrade() {
    this.polygonClient.on('T', trade => {
      /**
        { ev: 'T',
          sym: 'KSS',
          i: 67401404,
          x: 12,
          p: 43.16,
          s: 50,
          c: [ 14, 37, 41 ],
          t: 1582572268791,
          z: 1 
        }
       */

      const message: PolygonEvent = {
        t: 'T',
        c: trade
      }
      process.send && process.send(message);
    });
  }

  listenAgg() {
    const eventHandler = agg => {
      const message: PolygonEvent = {
        t: 'A',
        c: agg
      }

      process.send && process.send(message);
    };

    // this.polygonClient.on('AM', eventHandler)
    this.polygonClient.on('A', eventHandler)
  }

  listenHalt() {
    /**
     * {
        "T": "s",
        "S": "AAPL",
        "sc": "H",
        "sm": "Trading Halt",
        "rc": "T12",
        "rm": "Trading Halted; For information requested by NASDAQ",
        "t": "2021-02-22T19:15:00Z",
        "z": "C"
      }
     */
    const eventHandler = data => {
      const message: PolygonEvent = {
        t: 'S',
        c: data
      }

      process.send && process.send(message);
    };

    this.polygonClient.on('s', eventHandler)
  }

  listenLULD() {
    /**
     * {
        "T": "l",
        "S": "IONM",
        "u": 3.24,
        "d": 2.65,
        "i": "B",
        "t": "2023-04-06T13:34:45.565004401Z",
        "z": "C"
      }
     */
    const eventHandler = data => {
      const message: PolygonEvent = {
        t: 'L',
        c: data
      }

      process.send && process.send(message);
    };

    this.polygonClient.on('l', eventHandler)
  }
}

export type PolygonCommand = {
  t: 'Connect'
};

export type PolygonEvent = {
  t: 'T' | 'A' | 'AM' | 'S' | 'L' | 'Status'
  c: any
};

export default new PolygonProcessor();
