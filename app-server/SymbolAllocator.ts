import moment = require('moment-timezone');
import _ = require('lodash');

import { getGroupedDailyBars } from "../services/Api";

import config = require('../config/Config');

export default class SymbolAllocator {
  private assignInfo: {
    [key: string]: number;
  }

  constructor() {
    this.assignInfo = {};
  }

  async allocate() {
    const numWorkers = config.get('numWorkers');

    let tradeCountInfo: Array<any>;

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
}

interface AlphaBetInfo {
  alphaBet?: string;
  symbolCnt: number;
  transactionCnt: number;
}