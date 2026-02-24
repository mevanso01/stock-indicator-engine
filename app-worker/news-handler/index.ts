import moment = require("moment-timezone");
import { Promise as Bluebird } from "bluebird";
import fetch from 'node-fetch';
import io = require('socket.io-client');

import SecurityDatastore = require("../SecurityDatastore");
import NewsClient from "./NewsClient";

import { TOKENS as DI_TOKENS, container as DI_container } from '../../di';
import { NewsArticle } from "../../types/NewsArticle";

const NEWS_DATASOURCE = process.env.NEWS_DATASOURCE;
const NEWS_SOCKET_AUTH_KEY = process.env.NEWS_SOCKET_AUTH_KEY;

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

  async fetchAllOld() {
    try {
      await Bluebird.all(this._newsClients.map(client => client.fetchAll()));
    } catch (e) {
      console.log(this.constructor.name, "Error fetchAll", e);
    }
  }

  configureLiveFetchOld() {
    this._newsClients.forEach(client => client.fetchLive());
  }

  async fetchAll() {
    console.log(this.constructor.name, "Fetching news all last timestamp data...");
    try {
      const url = NEWS_DATASOURCE + '/api/last-ts';
      const response = await fetch(url);
      const json = await response.json();

      if (json.success && Array.isArray(json.result)) {
        for (const item of json.result) {
          const { symbol, publishedAt } = item;
          const security = this.securityDatastore.getSecurity(symbol);
          if (security) {
            if (!security.lastNewsAt ||
              moment(security.lastNewsAt).isBefore(moment(publishedAt))) {
              security.lastNewsAt = publishedAt;
              this.securityDatastore.setSecurity(security);
            }
          }
        }
      }
    } catch (e) {
      console.log(this.constructor.name, "Error fetchAll", e);
    }
    console.log(this.constructor.name, "Fetching news all last timestamp done");
  }

  configureLiveFetch() {
    console.log(this.constructor.name, "News livefetch triggered...");

    const socket = io.connect(NEWS_DATASOURCE, {
      transports: ['websocket'],
      timeout: 30000,
      reconnection: true,
      reconnectionDelay: 1000,
      reconnectionDelayMax: 5000,
      randomizationFactor: 0.5,
    });

    socket.on('connect', async () => {
      console.log('[NewsHandler] Socket connected to', NEWS_DATASOURCE, 'id:', socket.id);
      socket.emit('auth', NEWS_SOCKET_AUTH_KEY);

      await Bluebird.delay(3000);

      socket.emit('live_subscribe');
    });

    socket.on('disconnect', (reason: string) => {
      console.log('[NewsHandler] Socket disconnected from', NEWS_DATASOURCE, 'reason:', reason);
    });

    socket.on('connect_error', (err: Error) => {
      console.error('[NewsHandler] Socket connect error to', NEWS_DATASOURCE, err.message, err);
    });

    socket.on('error', (err: Error) => {
      console.error('[NewsHandler] Socket error', err.message, err);
    });

    socket.io.on('reconnect_attempt', (attempt: number) => {
      console.log('[NewsHandler] Reconnect attempt', attempt, 'to', NEWS_DATASOURCE);
    });

    socket.io.on('reconnect', () => {
      console.log('[NewsHandler] Reconnected to', NEWS_DATASOURCE, 'id:', socket.id);
    });

    socket.io.on('reconnect_failed', () => {
      console.error('[NewsHandler] Reconnect failed after max attempts to', NEWS_DATASOURCE);
    });

    socket.on('live-news', (data: NewsArticle[]) => {
      if (Array.isArray(data)) {
        for (const item of data) {
          const { symbols, publishedAt } = item;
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
      }
    });

    console.log(this.constructor.name, "News livefetch configured.");
  }
}

export type NewsItem = {
  symbols: Array<string>;
  publishedAt: number
}

export default NewsHandler;
