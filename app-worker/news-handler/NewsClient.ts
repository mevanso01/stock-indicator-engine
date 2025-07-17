import { EventEmitter } from "stream";

class NewsClient extends EventEmitter {
  protected sourceList: Array<string>;
  protected _config: any;

  constructor(config: any) {
    super();

    this._config = config;
    this.sourceList = [];
  }

  async fetchAll () {
    this.log('fetchAll invoked');
  }

  fetchLive () {
    this.log('fetchLive invoked');
  }

  getRecencyInDays () {
    const recency = this._config.get("newsRecencyThreshold");
    let recencyInDays = 5;
    if (recency && !isNaN(recency)) {
      recencyInDays = Math.ceil(recency / 24 / 60 / 60 / 1000);
    }

    return recencyInDays;
  }

  log (...args) {
    console.log(this.constructor.name, ...args);
  }
}

export default NewsClient;
