import moment = require('moment-timezone');
import _ = require('lodash');

import { getGroupedDailyBars } from "./Api";

import config = require('../config/Config');

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';


export default class SymbolAllocator {
  private assignInfo: {
    [key: string]: number;
  }
  private myCategories: Array<string>;
  public isLoaded = false;
  public isNewlyAllocated = false;

  constructor() {
    this.assignInfo = {};
    this.myCategories = [];
  }

  reset() {
    this.assignInfo = {};
    this.myCategories = [];
  }

  async loadFromRedis(): Promise<boolean> {
    let loaded = false;

    const numWorkers = config.get('numWorkers');

    // Load data from Redis
    const redisServiceClient = DI_container.get(DI_TOKENS.redisServiceClient);
    if (redisServiceClient.connected) {
      try {
        const data = JSON.parse(await redisServiceClient.cluster.GET('_sym_alloc'));

        // Validate data
        if (data) {
          // Validate date
          const today = moment().tz('America/New_York').format('YYYY-MM-DD');
          if (data.date === today) {
            // Validate info
            if (data.info && Object.keys(data.info).length === 26) {
              let infoValid = true;
              for (const key in data.info) {
                if (key < 'A' || key > 'Z') {
                  infoValid = false;
                  break;
                }
                const workerId = parseInt(data.info[key]);
                if (isNaN(workerId) || workerId < 0 || workerId >= numWorkers) {
                  infoValid = false;
                  break;
                }
              }
              if (infoValid) {
                this.assignInfo = data.info;
                loaded = true;
              }
            }
          }
        }
      } catch (e) {
        console.log(this.constructor.name, 'loadFromRedis Error:', e);
      }
    } else {
      console.log(this.constructor.name, 'loadFromRedis Error:', 'failed due to Redis connection not ready.');
    }

    this.isLoaded = loaded;
    this.updateMyCategories();

    return loaded;
  }

  async persistToRedis() {
    const today = moment().tz('America/New_York').format('YYYY-MM-DD');
    const data = {
      date: today,
      info: this.assignInfo
    }
    const redisServiceClient = DI_container.get(DI_TOKENS.redisServiceClient);
    if (redisServiceClient.connected) {
      try {
        await redisServiceClient.cluster.SET('_sym_alloc', JSON.stringify(data));
        console.log(this.constructor.name, 'Symbol allocation info persisted in Redis.');
      } catch (e) {
        console.log(this.constructor.name, 'persistToRedis Error:', e);
      }
    } else {
      console.log(this.constructor.name, 'persistToRedis Error:', 'failed due to Redis connection not ready.');
    }
  }

  async allocate() {
    const loadedFromRedis = await this.loadFromRedis();
    if (loadedFromRedis) {
      console.log(this.constructor.name, 'Info loaded from Redis');
      this.isNewlyAllocated = false;
      return;
    }

    console.log(this.constructor.name, 'Reassigning symbol categories...');

    const numWorkers = config.get('numWorkers');

    let tradeCountInfo: Array<any>;

    // Fetch symbol list with transaction count for previous market open day
    const currentDate = moment().tz('America/New_York').subtract(1, 'd');
    const tryLimit = 7;
    let tryCnt = 0;
    while (tryCnt < tryLimit) {
      const dateStr = currentDate.format('YYYY-MM-DD');
      const groupedBars = await getGroupedDailyBars({ date: dateStr });
      if (Array.isArray(groupedBars?.results) && groupedBars.results.length) {
        tradeCountInfo = groupedBars.results;
        break;
      }
      tryCnt ++;
      currentDate.subtract(1, 'd');
    }

    const symbolCategory: {
      [key: string]: AlphaBetInfo;
    } = {}
    for (let letter = 'A'.charCodeAt(0) ; letter <= 'Z'.charCodeAt(0) ; letter ++) {
      symbolCategory[String.fromCharCode(letter)] = {
        symbolCnt: 0,
        transactionCnt: 0
      };
    }

    // Categorize symbols into first alphabet and assign to workers
    if (tradeCountInfo) {
      for (const item of tradeCountInfo) {
        const symbol = item.T.toUpperCase();
        const transactionCnt = typeof item.n === "number" ? item.n : 0;
        symbolCategory[symbol.charAt(0)].symbolCnt += 1;
        symbolCategory[symbol.charAt(0)].transactionCnt += transactionCnt;
      }
    }
    const alphaBetList = Object.keys(symbolCategory).map(key => {
      return {
        alphaBet: key,
        ...symbolCategory[key]
      } as AlphaBetInfo
    });
    const chunks = this.weightedChunk(alphaBetList, numWorkers);
    for (let i = 0 ; i < chunks.length ; i ++) {
      for (const item of chunks[i]) {
        this.assignInfo[item.alphaBet] = i;
      }
    }

    this.isLoaded = true;
    this.isNewlyAllocated = true;

    // Persist to Redis
    await this.persistToRedis();
  }

  weightedChunk (list: Array<AlphaBetInfo> , chunkCnt: number): Array<Array<AlphaBetInfo>> {
    const chunks = Array(chunkCnt).fill(null).map(() => ([]));
    const chunksTotWeight = Array(chunkCnt).fill(0);

    const sortedList = _.sortBy(list, ['symbolCnt', 'transactionCnt', 'alphaBet']).reverse();
    for (let i = 0 ; i < sortedList.length ; i ++) {
      let minChunkId = -1, minChunkWeight = Infinity, minChunkSize = Infinity;
      for (let j = 0 ; j < chunkCnt ; j ++) {
        if (chunksTotWeight[j] < minChunkWeight || (chunksTotWeight[j] === minChunkWeight && chunks[j].length < minChunkSize)) {
          minChunkId = j;
          minChunkWeight = chunksTotWeight[j];
          minChunkSize = chunks[j].length;
        }
      }
      if (minChunkId !== -1) {
        chunks[minChunkId].push(sortedList[i]);
        chunksTotWeight[minChunkId] += sortedList[i].symbolCnt;
      }
    }

    return chunks;
  }

  updateMyCategories() {
    const instanceType = config.get('instanceType');
    const workerId = config.get('workerId');
    if (instanceType === 'worker') {
      for (const category in this.assignInfo) {
        if (this.assignInfo[category] === workerId) {
          this.myCategories.push(category);
        }
      }
    }
  }

  isMySymbol(symbol: string) {
    const alphaBet = (symbol || "").charAt(0).toUpperCase();
    return this.myCategories.includes(alphaBet);
  }

  getWorkerId(symbol: string) {
    return this.assignInfo[(symbol || "").toUpperCase().charAt(0)];
  }
}

interface AlphaBetInfo {
  alphaBet?: string;
  symbolCnt: number;
  transactionCnt: number;
}