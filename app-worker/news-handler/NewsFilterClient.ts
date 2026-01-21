import io = require('socket.io-client')
import fetch from 'node-fetch'

import { NewsItem } from '.';
import NewsClient from './NewsClient';
import createHttpAgent from '../../utils/HttpAgent';

const NEWS_FILTER_KEY = process.env.NEWS_FILTER_KEY || '';

const agent = createHttpAgent();

export default class NewsFilterClient extends NewsClient {
  constructor(config: any) {
    super(config);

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
      "analystUpgrades"
    ]
  }

  async fetchAll() {
    this.log("fetchAll news ...");

    const recencyInDays = this.getRecencyInDays();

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
              publishedAt: Date.parse(publishedAt)
            } as NewsItem);
          }
        }
      }

      this.log("fetchAll updates", filteredResult.length);

      this.emit("updates", filteredResult);
    } catch (e) {
      this.log('fetchAll Error', e);
    }

    this.log("fetchAll news done");
  }

  fetchLive() {
    const socket = io.connect('http://stream.newsfilter.io?apiKey=' + NEWS_FILTER_KEY);

    socket.on('connect', () => {
      this.log('Socket client connected');
    });

    socket.on('articles', (payload) => {
      try {
        const { articles } = payload;
        const filteredResult = [];
        for (const article of articles) {
          const { symbols, source, publishedAt } = article;
          if (this.sourceList.includes(source?.id)) {
            filteredResult.push({
              symbols,
              publishedAt: Date.parse(publishedAt)
            } as NewsItem);
          }
        }

        this.log("fetchLive updates", filteredResult.length);

        this.emit("updates", filteredResult);
      } catch (error) {
        console.log(error);
      }
    });
  }
}