import SecurityDatastore = require('../SecurityDatastore');
import fetch from 'node-fetch';
import moment = require('moment-timezone')

import createHttpAgent from '../../utils/HttpAgent';

const NEWS_FILTER_KEY = process.env.NEWS_FILTER_KEY;

const agent = createHttpAgent();

class NewsFetcher {
  _securityDatastore: SecurityDatastore;
  _config;

  constructor(securityDatastore: SecurityDatastore, config: any) {
    this._securityDatastore = securityDatastore;
    this._config = config;
  }

  async fetchAll() {
    console.log("Fetching news ...");
    const recency = this._config.get("newsRecencyThreshold");
    let recencyInDays = 5;
    if (recency && !isNaN(recency)) {
      recencyInDays = Math.ceil(recency / 24 / 60 / 60 / 1000);
    }

    const payload = {
      "type": "filterArticles",
      "queryString": `publishedAt:[now-${recencyInDays}d/d TO *]`,
      "from": 0,
      "size": 1
    }

    try {
      const res = await fetch("https://api.newsfilter.io/public/actions", {
        method: 'post',
        body:    JSON.stringify(payload),
        headers: {
          'Content-Type': 'application/json',
          'Authorization': NEWS_FILTER_KEY
        },
        agent
      })
      const data = await res.json();
      const total = data.total.value;
      const promises = [];

      for (let i = 0 ; i < total; i += 50) {
        const payload1 = {...payload};
        payload1.from = i;
        payload1.size = Math.min(50, total - i);
        promises.push(new Promise((resolve) => {
          // Make 1 sec delays per 1 request
          const timeout = Math.floor(i / 50) * 1 * 1000;
          setTimeout(async () => {
            let txt = "";
            try {
              const res = await fetch("https://api.newsfilter.io/public/actions", {
                method: 'post',
                body:    JSON.stringify(payload1),
                headers: {
                  'Content-Type': 'application/json',
                  'Authorization': NEWS_FILTER_KEY
                },
                agent
              })
              txt = await res.text();
              const json = JSON.parse(txt);
              resolve(json);
            } catch (e) {
              console.log("orig response", txt);
              // console.log(e);
              resolve(null)
            }
          }, timeout)
        }))
      }

      let tot_res = await Promise.all(promises);
      tot_res = tot_res.filter(item => !!item)
      for (let i = 0 ; i < tot_res.length ; i ++) {
        const articles = tot_res[i].articles || [];
        for (let j = 0 ; j < articles.length ; j ++) {
          const { symbols, publishedAt } = articles[j];
          for (const symbol of symbols) {
            const security = this._securityDatastore.getSecurity(symbol)
            if (security) {
              if (!security.lastNewsAt ||
                moment(security.lastNewsAt).isBefore(moment(publishedAt))) {
                security.lastNewsAt = publishedAt;
                this._securityDatastore.setSecurity(security);
              }
            }
          }
        }
      }
    } catch (e) {
      console.log('News Fetcher error:', e);
    }

    console.log("Fetching news done");
  }
}

export = NewsFetcher;