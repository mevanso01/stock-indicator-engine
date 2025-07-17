import { EventEmitter } from "stream";

class NewsClient extends EventEmitter {
  protected sourceList: Array<string>;

  constructor() {
    super();

    this.sourceList = [];
  }

  async fetchAll () {
    this.log('fetchAll invoked');
  }

  fetchLive () {
    this.log('fetchLive invoked');
  }

  log (...args) {
    console.log(this.constructor.name, ...args);
  }
}

export default NewsClient;
