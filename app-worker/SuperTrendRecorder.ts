import { EventEmitter } from "stream";
import * as z from "zebras";

import ZebraExtended = require("../utils/ZebraExtended");
import { checkInvokeCountForTimeframe, getTimepointForTimeframe } from '../utils/Helper';
import { SnapshotDataProcessResult, SnapshotFetchEvent, SnapshotFetchSubscriber, SnapshotFetchTimeframe } from "../types/SnapshotFetchSubscriber";

const ze = new ZebraExtended();

class SuperTrendRecorder extends EventEmitter implements SnapshotFetchSubscriber {

  constructor() {
    super();
  }

  fetchOne(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    if (!checkInvokeCountForTimeframe(timeframe.val, invokeCnt)) {
      return;
    }

    let result = null;
    let pricePoint = null;
    let timepoint = null;

    const atrPeriod = 10;
    const multiplier = 3.0;
    // const changeATR = true;
    // const showsignals = true;

    try {
      aggs = JSON.parse(JSON.stringify(aggs));

      // Create DataFrame
      let df: any = aggs.reverse();

      // Calculates TR, ATR (average true range)
      const ac = [ ...z.getCol('c', df) ];
      ac.pop(); ac.unshift(NaN);

      df = z.addCol("h-l", ze.colAbs(ze.colSub(z.getCol("h", df), z.getCol("l", df))), df);
      df = z.addCol("h-pc", ze.colAbs(ze.colSub(z.getCol("h", df), ac)), df);
      df = z.addCol("l-pc", ze.colAbs(ze.colSub(z.getCol("l", df), ac)), df);
      df = z.addCol("tr", ze.colMax([z.getCol("h-l", df), z.getCol("h-pc", df), z.getCol("l-pc", df)]), df);
      df = z.addCol("atr", ze.ema(z.getCol("tr", df), null, 1 / atrPeriod), df);

      // HL2 is simply the average of high and low prices
      const hl2 = ze.colMul(ze.colAdd(z.getCol("h", df), z.getCol("l", df)), 1/2);

      // upperband and lowerband calculation
      // notice that final bands are set to be equal to the respective bands
      const mul_atr = ze.colMul(z.getCol("atr", df), multiplier);
      const final_upperband = ze.colAdd(hl2, mul_atr);
      const final_lowerband = ze.colSub(hl2, mul_atr);

      // initialize Supertrend column to True
      const supertrend = [];
      for (let i = 0 ; i < df.length ; i ++) {
        supertrend.push(true);
      }

      for (let i = 1 ; i < df.length ; i ++) {
        const curr = i;
        const prev = i - 1;

        const row_curr = df[curr];
        // const row_prev = df[prev];

        // if current close price crosses above upperband
        if (row_curr["c"] > final_upperband[prev]) {
          supertrend[curr] = true;
        }
        // if current close price crosses below lowerband
        else if (row_curr["c"] < final_lowerband[prev]) {
          supertrend[curr] = false;
        }
        // else, the trend continues
        else {
          supertrend[curr] = supertrend[prev];

          // adjustment to the final bands
          if (supertrend[curr] && final_lowerband[curr] < final_lowerband[prev]) {
            final_lowerband[curr] = final_lowerband[prev]
          }
          if (!supertrend[curr] && final_upperband[curr] > final_upperband[prev]) {
            final_upperband[curr] = final_upperband[prev]
          }
        }

        // to remove bands according to the trend direction
        if (supertrend[curr]) {
          final_upperband[curr] = NaN
        } else {
          final_lowerband[curr] = NaN
        }
      }

      result = supertrend[df.length - 1];
      if (result) {
        pricePoint = final_lowerband[df.length - 1];
      } else {
        pricePoint = final_upperband[df.length - 1];
      }
      timepoint = getTimepointForTimeframe(timeframe.val, df[df.length - 1]['t']);

      // For testing
      // let res = [];
      // const timeSeries = z.getCol('t', df);
      // for (let i = 0 ; i < timeSeries.length ; i ++) {
      //   timeSeries[i] = moment(timeSeries[i]).format('YYYY-MM-DD HH:mm');
      //   res.push({});
      // }
      // res = z.addCol("t", timeSeries, res);
      // res = z.addCol("s", supertrend, res);
      // res = z.addCol("fu", final_upperband, res);
      // res = z.addCol("fl", final_lowerband, res);
    } catch (err) {
      // console.log(`SuperTrend Calculation err ${symbol} ${timeframe['val']}:`, err);
    }

    // console.log(`supertrend ${symbol} ${timeframe['val']}`, result, pricePoint);

    if (!isNaN(pricePoint)) {
      pricePoint = parseFloat(pricePoint.toFixed(3))
    }

    const event: SnapshotDataProcessResult = {
      type: 'supertrend',
      timeframe: timeframe.val,
      data: {
        symbol,
        trend: [
          result ? 1 : 0, pricePoint, timepoint
        ]
      }
    }
    this.emit(SnapshotFetchEvent.ProcessCompleteEvent, event);
  }

  onFetchComplete(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    this.fetchOne(symbol, tickerBaseData, timeframe, aggs, invokeCnt);
  }
}

export = SuperTrendRecorder;