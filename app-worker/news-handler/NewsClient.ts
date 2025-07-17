import { EventEmitter } from "stream";

class NewsClient extends EventEmitter {
  protected sourceList: Array<string>;

  constructor() {
    super();

    this.sourceList = [];
  }

  fetchAll () {
    console.log(`fetchAll from ${this.constructor.name}`);
  }
}

export default NewsClient;
