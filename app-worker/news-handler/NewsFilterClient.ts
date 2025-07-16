import io = require('socket.io-client')
import moment = require('moment-timezone')

import SecurityDatastore = require('../SecurityDatastore');

const NEWS_FILTER_KEY = process.env.NEWS_FILTER_KEY;

export default class NewsFilterClient {
  _securityDatastore: SecurityDatastore;

  constructor(securityDatastore: SecurityDatastore) {
    this._securityDatastore = securityDatastore;
  }

  connect() {
    const apiKey = NEWS_FILTER_KEY || '';
    const socket = io.connect('http://stream.newsfilter.io?apiKey=' + apiKey);

    socket.on('connect', function () {
      console.log('NewsFilter client connected');
    });

    socket.on('articles', (payload) => {
      try {
        const { articles } = payload;
        for (const article of articles) {
          const { symbols, publishedAt } = article;
          for (const symbol of symbols) {
            const security = this._securityDatastore.getSecurity(symbol)
            if (security) {
              if (!security.lastNewsAt ||
                moment(security.lastNewsAt).isBefore(moment(publishedAt))) {
                security.lastNewsAt = publishedAt;
                this._securityDatastore.setSecurity(security);

                console.log("News updated: ", symbol);
              }
            }
          }
        }
      } catch (error) {
        console.log(error);
      }
    });
  }
}