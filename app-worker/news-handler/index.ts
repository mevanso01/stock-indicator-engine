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

    // client.on('updates', (updates: Array<NewsItem>) => {
    //   for (const update of updates) {
    //     const { symbols, publishedAt } = update;
    //     for (const symbol of symbols) {
    //       const security = this._securityDatastore.getSecurity(symbol)
    //       if (security) {
    //         if (!security.lastNewsAt ||
    //           moment(security.lastNewsAt).isBefore(moment(publishedAt))) {
    //           security.lastNewsAt = publishedAt;
    //           this._securityDatastore.setSecurity(security);

    //           console.log("News updated: ", symbol);
    //         }
    //       }
    //     }
    //   }
    // });
  }

  fetchAll() {
    this._newsClients.forEach(client => client.fetchAll());
  }
}

export type NewsItem = {
  symbols: Array<string>;
  publishedAt: string
}

export default NewsHandler;
