import moment = require('moment-timezone')
import fetch from 'node-fetch'

import marketWatcher from '../../services/MarketWatcher';
import { NewsItem } from '.';
import NewsClient from './NewsClient';
import createHttpAgent from '../../utils/HttpAgent';

const TIINGO_KEY = process.env.TIINGO_KEY;

const agent = createHttpAgent();

export default class TiingoClient extends NewsClient {
  private lastPublishedDate: string;
  private lastArticleID: number;
  private prevFetchTimestamp: string;

  constructor(config: any) {
    super(config);

    this.lastPublishedDate = null;
    this.lastArticleID = 0;
  }

  async fetchAll() {
    this.log("fetchAll news ...");

    const recencyInDays = this.getRecencyInDays();

    let fetchCount = 0;
    let offset = 0;
    let pageLimit = 1000;
    const startDate = moment(new Date()).subtract(recencyInDays, 'days').utc().format("YYYY-MM-DD");
    do {
      let url = `https://api.tiingo.com/tiingo/news?startDate=${startDate}&limit=${pageLimit}&offset=${offset}&sortBy=publishedDate&token=${TIINGO_KEY}`;
      try {
        fetchCount = 0;
        const res = await fetch(url, {
          method: 'GET',
          agent
        });
        const json = await res.json();

        if (Array.isArray(json)) {
          fetchCount = json.length;

          if (!this.lastPublishedDate) {
            this.lastPublishedDate = json[0].publishedDate;
            this.lastArticleID = json[0].id;
          }

          const filteredResult = json
            .filter(item => Array.isArray(item.tickers) && item.tickers.length > 0)
            .map(({ id, tickers, publishedDate, source }) => {
              return {
                symbols: tickers.map(ticker => ticker.toUpperCase()),
                publishedAt: Date.parse(publishedDate)
              } as NewsItem
            });

          this.log("fetchAll updates", filteredResult.length);

          this.emit("updates", filteredResult);
        }
      } catch (e) {
        this.log('fetchAll Error', e);
      }

      offset += fetchCount;
    } while (fetchCount === pageLimit)

    this.log("fetchAll news done");
  }

  fetchLive() {
    let frequency = this._config.get("tiingoFetchFrequency");
    if (!frequency || isNaN(frequency)) {
      frequency = 3000;  // 3 seconds
    }

    setInterval(async () => {
      const nowTimestamp = moment(new Date()).format('YYYY-MM-DD HH:mm');
      if (!marketWatcher.marketOpen && this.prevFetchTimestamp === nowTimestamp) {
        // when market closed, fetch 1x per minute
        return;
      }

      this.prevFetchTimestamp = nowTimestamp;

      let updatedLastPublishedDate = null;
      let updatedLastArticleID = null;

      let pageLimit = 100;

      if (!this.lastPublishedDate) {
        const recencyInDays = this.getRecencyInDays();
        this.lastPublishedDate = moment(new Date()).subtract(recencyInDays, 'days').toISOString();
        this.lastArticleID = 0;
        pageLimit = 1000;
      }

      const startDate = this.lastPublishedDate.split("T")[0];

      let fetchCount = 0;
      let offset = 0;

      do {
        let url = `https://api.tiingo.com/tiingo/news?startDate=${startDate}&limit=${pageLimit}&offset=${offset}&sortBy=publishedDate&token=${TIINGO_KEY}`;
        try {
          fetchCount = 0;
          const res = await fetch(url, {
            method: 'GET',
            agent
          });
          const json = await res.json();

          if (Array.isArray(json)) {
            fetchCount = json.length;

            if (!updatedLastPublishedDate && !updatedLastArticleID) {
              updatedLastPublishedDate = json[0].publishedDate;
              updatedLastArticleID = json[0].id;
            }

            const filteredResult = [];
            let reachedLastTop = false;
            const mLastPublishedDate = moment(this.lastPublishedDate);
            for (const { id, tickers, publishedDate, source } of json) {
              const mPublishedDate = moment(publishedDate);
              if (mLastPublishedDate.isAfter(mPublishedDate) || (mLastPublishedDate.isSame(mPublishedDate) && this.lastArticleID >= id)) {
                reachedLastTop = true;
                break;
              } else {
                if (Array.isArray(tickers) && tickers.length > 0) {
                  filteredResult.push({
                    symbols: tickers.map(ticker => ticker.toUpperCase()),
                    publishedAt: Date.parse(publishedDate)
                  } as NewsItem)
                }
              }
            }

            this.log("fetchLive updates", filteredResult.length);

            this.emit("updates", filteredResult);

            if (reachedLastTop) {
              break;
            }
          }
        } catch (e) {
          this.log('fetchAll Error', e);
        }

        offset += fetchCount;
      } while (fetchCount === pageLimit);

      if (updatedLastPublishedDate && updatedLastArticleID) {
        this.lastPublishedDate = updatedLastPublishedDate;
        this.lastArticleID = updatedLastArticleID;
      }
    }, frequency);
  }
}