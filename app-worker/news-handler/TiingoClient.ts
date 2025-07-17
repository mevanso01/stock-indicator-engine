import moment = require('moment-timezone')
import fetch from 'node-fetch'

import NewsClient from './NewsClient';
import createHttpAgent from '../../utils/HttpAgent';

const TIINGO_KEY = process.env.TIINGO_KEY;

const agent = createHttpAgent();

export default class TiingClient extends NewsClient {
  _config;

  constructor(config: any) {
    super();
    this._config = config;
  }

  async fetchAll() {
    console.log(this.constructor.name + " Fetching news ...");

    const recency = this._config.get("newsRecencyThreshold");
    let recencyInDays = 5;
    if (recency && !isNaN(recency)) {
      recencyInDays = Math.ceil(recency / 24 / 60 / 60 / 1000);
    }

    let fetchCount = 0;
    let offset = 0;
    let pageLimit = 1000;
    const startDate = moment(new Date()).subtract(recencyInDays, 'days').tz('America/New_York').format("YYYY-MM-DD");
    do {
      let url = `https://api.tiingo.com/tiingo/news?startDate=${startDate}&limit=${pageLimit}&offset=${offset}&token=${TIINGO_KEY}`;
      try {
        fetchCount = 0;
        const res = await fetch(url, {
          method: 'GET',
          agent
        });
        const json = await res.json();
        if (Array.isArray(json)) {
          fetchCount = json.length;
          for (const item of json) {
            const { tickers, publishedDate, source } = item;
          }
        }
      } catch (e) {
        console.log('Error fetching Tiingo', e);
      }
      offset += fetchCount;
    } while (fetchCount === pageLimit)

    console.log("Fetching news done");
  }
}