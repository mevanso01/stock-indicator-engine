import io = require('socket.io-client')
import fetch from 'node-fetch'

import NewsClient from './NewsClient';
import { NewsItem } from '.';
import createHttpAgent from '../../utils/HttpAgent';

const NEWS_FILTER_KEY = process.env.NEWS_FILTER_KEY;

const agent = createHttpAgent();

export default class NewsFilterClient extends NewsClient {
  _config;

  constructor(config: any) {
    super();

    this._config = config;

    this.sourceList = [
      "sandpGlobal",
      "earningsCallTranscripts",
      "clinicaltrials",
      "usSam",
      "sec-api",
      "fccFilings",
      "uspto",
      "usptoTrialAndAppeal",
      "usDod",
      "usFda",
      "usEconomicIndicators",
    ]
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
            // const security = this._securityDatastore.getSecurity(symbol)
            // if (security) {
            //   if (!security.lastNewsAt ||
            //     moment(security.lastNewsAt).isBefore(moment(publishedAt))) {
            //     security.lastNewsAt = publishedAt;
            //     this._securityDatastore.setSecurity(security);

            //     console.log("News updated: ", symbol);
            //   }
            // }
          }
        }
      } catch (error) {
        console.log(error);
      }
    });
  }

  async fetchAll() {
    console.log(this.constructor.name + " Fetching news ...");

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
      tot_res = tot_res.filter(item => !!item);

      const filteredResult = [];
      for (let i = 0 ; i < tot_res.length ; i ++) {
        const articles = tot_res[i].articles || [];
        for (let j = 0 ; j < articles.length ; j ++) {
          const { symbols, source, publishedAt } = articles[j];
          if (this.sourceList.includes(source?.id)) {
            filteredResult.push({
              symbols,
              publishedAt
            } as NewsItem);
          }
          // for (const symbol of symbols) {
            // const security = this._securityDatastore.getSecurity(symbol)
            // if (security) {
            //   if (!security.lastNewsAt ||
            //     moment(security.lastNewsAt).isBefore(moment(publishedAt))) {
            //     security.lastNewsAt = publishedAt;
            //     this._securityDatastore.setSecurity(security);
            //   }
            // }
          // }
        }
      }

      this.emit("updates", filteredResult);
    } catch (e) {
      console.log('News Fetcher error:', e);
    }

    console.log("Fetching news done");
  }
}