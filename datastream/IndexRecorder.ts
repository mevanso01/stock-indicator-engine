import Stream = require("stream");

import SecurityDatastore = require("../app-worker/SecurityDatastore");
import Security = require("../types/Security");

class IndexRecorder extends Stream.Transform {
  securityDatastore: SecurityDatastore;
  indexName: string;

  constructor(securityDatastore: SecurityDatastore, indexName: string) {
    super({ objectMode: true });

    this.securityDatastore = securityDatastore;
    this.indexName = indexName;
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  async _transform(chunk, encoding, done: Function) {
    if (
      false == chunk instanceof Array ||
      chunk.length < 1 ||
      typeof chunk[0] != "string"
    ) {
      this.emit("error", "IndexRecorder unable to process chunk: " + chunk[0]);
      done();
      return;
    }

    const security: Security = this.securityDatastore.getSecurity(chunk[0]);

    if (security) {
      const indices = security.indices || [] as string[];
      if (indices.indexOf(this.indexName) === -1) {
        indices.push(this.indexName)
      }
      security.indices = indices;
      this.securityDatastore.setSecurity(security);
    }
    done();
  }

  // eslint-disable-next-line @typescript-eslint/ban-types
  _flush(done: Function) {
    done();
  }
}

export = IndexRecorder;
