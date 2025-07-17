import moment = require("moment-timezone");
import { Promise as Bluebird } from "bluebird";

import SecurityDatastore = require("../SecurityDatastore");
import NewsClient from "./NewsClient";

import { TOKENS as DI_TOKENS, container as DI_container } from '../../di';

class NewsHandler {
  securityDatastore: SecurityDatastore;
  _newsClients: Array<NewsClient>;

  constructor() {
    this._newsClients = [];
    this.securityDatastore = DI_container.get(DI_TOKENS.datastore);
  }

  addNewsClient(client: NewsClient) {
    this._newsClients.push(client);

    client.on('updates', (updates: Array<NewsItem>) => {
      for (const update of updates) {
        const { symbols, publishedAt } = update;
        for (const symbol of symbols) {
          const security = this.securityDatastore.getSecurity(symbol)
          if (security) {
            if (!security.lastNewsAt ||
              moment(security.lastNewsAt).isBefore(moment(publishedAt))) {
              security.lastNewsAt = publishedAt;
              this.securityDatastore.setSecurity(security);
            }
          }
        }
      }
    });
  }

  async fetchAll() {
    try {
      await Bluebird.all(this._newsClients.map(client => client.fetchAll()));
    } catch (e) {
      console.log(this.constructor.name, "Error fetchAll", e);
    }
  }

  configureLiveFetch() {
    this._newsClients.forEach(client => client.fetchLive());
  }
}

export type NewsItem = {
  symbols: Array<string>;
  publishedAt: string
}

export default NewsHandler;
