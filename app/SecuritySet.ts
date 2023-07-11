import _Map = require("collections/map");

class SecuritySet {
  s3Key = "";
  data: _Map<string, any> = new _Map<string, any>();

  constructor(key: string, data: Array<any>) {
    this.s3Key = key;
    this.data = new _Map<string, any>();

    for (const item of data) {
      this.data.set(item.s, item);
    }

    console.info("SecuritySet: ", key, data.length);
  }

  getSecurity(symbol: string) {
    if (this.data.has(symbol)) {
      return this.data.get(symbol);
    } else {
      return null;
    }
  }

  setSecurity(data: any) {
    this.data.set(data.s, data);
  }

  getDate() {
    let res;
    const regex = /\d{4}-\d{2}-\d{2}/;
    const m = regex.exec(this.s3Key);
    if (m) {
      res = m[0];
    }
    return res;
  }
}

export = SecuritySet;