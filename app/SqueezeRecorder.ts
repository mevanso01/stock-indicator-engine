import { EventEmitter } from "stream";
import moment = require("moment-timezone");
// const dfd = require("danfojs-node")
// eslint-disable-next-line @typescript-eslint/no-var-requires
const z = require("zebras")

import ZebraExtended = require("../utils/ZebraExtended");
import { checkInvokeCountForTimeframe } from '../utils/Helper';
import { SnapshotDataProcessResult, SnapshotFetchEvent, SnapshotFetchSubscriber, SnapshotFetchTimeframe } from "../types/SnapshotFetchSubscriber";


const ze = new ZebraExtended();

class SqueezeRecorder extends EventEmitter implements SnapshotFetchSubscriber {

  constructor() {
    super();
  }

  // async fetchOne(symbol) {
  //   const security = this._securityDatastore.getSecurity(symbol);
  //   if (!security) {
  //     return;
  //   }

  //   let squeeze = null;

  //   const short_window = 20;
  //   const delta_time = 365;
  //   const interval = 'day';
  //   const multiplier = 1;

  //   const from_date = moment().subtract(delta_time, 'days').tz('America/New_York').format('YYYY-MM-DD');
  //   const to_date = moment().tz('America/New_York').format('YYYY-MM-DD');
  //   try {
  //     const aggs = await getSnapshotBars({
  //       symbol,
  //       from_date,
  //       to_date,
  //       interval: interval,
  //       multipler: multiplier,
  //       sort: 'asc'
  //     })
  //     if (!Array.isArray(aggs) || aggs.length === 0) {
  //       throw "empty data retrieved"
  //     }

  //     // Create DataFrame
  //     let df = new dfd.DataFrame(aggs);

  //     // Calculates ATR (average true range)
  //     const ac = [ ...df['c'].values ];
  //     ac.pop(); ac.unshift(NaN);
  //     const s_ac = new dfd.Series(ac);

  //     df.addColumn({
  //       "column": "h-l",
  //       "values": df.column("h").sub(df.column("l")).abs(),
  //       inplace: true
  //     });
  //     df.addColumn({
  //       "column": "h-pc",
  //       "values": df.column("h").sub(s_ac).abs(),
  //       inplace: true
  //     });
  //     df.addColumn({
  //       "column": "l-pc",
  //       "values": df.column("l").sub(s_ac).abs(),
  //       inplace: true
  //     });

  //     let df_tr = new dfd.DataFrame({
  //       'h-l': df['h-l'].values,
  //       'h-pc': df['h-pc'].values,
  //       'l-pc': df['l-pc'].values,
  //     })
  //     df_tr.addColumn({
  //       "column": "tr",
  //       "values": df_tr.max({axis: 0}),
  //       inplace: true
  //     })
  //     df_tr.addColumn({
  //       "column": "atr",
  //       "values": this.ema(df_tr['tr'].values, short_window),
  //       inplace: true
  //     })

  //     // Calculate simple moving Avg
  //     df_tr.addColumn({
  //       "column": "20sma",
  //       "values": z.rolling(z.mean, short_window, df['c'].values).map(item => item === 'NotANumber' ? NaN : item),
  //       inplace: true
  //     })

  //     // Standard deviation
  //     df_tr.addColumn({
  //       "column": "stddev",
  //       "values": z.rolling(z.std, short_window, df['c'].values).map(item => item === 'NotANumber' ? NaN : item),
  //       inplace: true
  //     })

  //     // Bollinger bands standard formula
  //     const s_lower_band = df_tr['20sma'].sub(df_tr['stddev'].mul(2))
  //     const s_upper_band = df_tr['20sma'].add(df_tr['stddev'].mul(2))

  //     // 3 parameters for levels of keltner channels
  //     const factorhigh = 1.2;
  //     const factormid = 1.5;
  //     const factorlow = 1.8;

  //     // Keltner band calculation
  //     const s_lower_keltner_low = df_tr['20sma'].sub(df_tr['atr'].mul(factorlow))
  //     const s_upper_keltner_low = df_tr['20sma'].add(df_tr['atr'].mul(factorlow))
  //     const s_lower_keltner_mid = df_tr['20sma'].sub(df_tr['atr'].mul(factormid))
  //     const s_upper_keltner_mid = df_tr['20sma'].add(df_tr['atr'].mul(factormid))
  //     const s_lower_keltner_high = df_tr['20sma'].sub(df_tr['atr'].mul(factorhigh))
  //     const s_upper_keltner_high = df_tr['20sma'].add(df_tr['atr'].mul(factorhigh))

  //     const df_bbks = new dfd.DataFrame({
  //       'lower_band': s_lower_band.values,
  //       'upper_band': s_upper_band.values,
  //       'lower_keltner_low': s_lower_keltner_low.values,
  //       'upper_keltner_low': s_upper_keltner_low.values,
  //       'lower_keltner_mid': s_lower_keltner_mid.values,
  //       'upper_keltner_mid': s_upper_keltner_mid.values,
  //       'lower_keltner_high': s_lower_keltner_high.values,
  //       'upper_keltner_high': s_upper_keltner_high.values,
  //     })

  //     // if bollinger band goes inside Keltner channels it is considered as squeeze
  //     const in_squeeze_low = (row) => row[0] > row[2] && row[1] < row[3]
  //     const in_squeeze_mid = (row) => row[0] > row[4] && row[1] < row[5]
  //     const in_squeeze_high = (row) => row[0] > row[6] && row[1] < row[7]

  //     df_bbks.addColumn({
  //       "column": "squeeze_on_low",
  //       "values": df_bbks.apply(in_squeeze_low, { axis: 0 }).values,
  //       inplace: true
  //     })
  //     df_bbks.addColumn({
  //       "column": "squeeze_on_mid",
  //       "values": df_bbks.apply(in_squeeze_mid, { axis: 0 }).values,
  //       inplace: true
  //     })
  //     df_bbks.addColumn({
  //       "column": "squeeze_on_high",
  //       "values": df_bbks.apply(in_squeeze_high, { axis: 0 }).values,
  //       inplace: true
  //     })
  //     df_bbks.addColumn({
  //       "column": "dt",
  //       "values": df['t'].values,
  //       inplace: true
  //     })

  //     df_bbks.dropna(0, {inplace: true})

  //     if (df_bbks['squeeze_on_low'].values.length === 0) {
  //       throw 'empty data to calculate'
  //     }

  //     const squeeze_on_low_shifted = [ ...df_bbks['squeeze_on_low'].values ];
  //     squeeze_on_low_shifted.pop(); squeeze_on_low_shifted.unshift(false);
  //     const s_squeeze_on_low_shifted = new dfd.Series(squeeze_on_low_shifted);

  //     df_bbks.addColumn({
  //       "column": "start_of_squeeze",
  //       "values": df_bbks['squeeze_on_low'].ne(s_squeeze_on_low_shifted),
  //       inplace: true
  //     })
  //     df_bbks.addColumn({
  //       "column": "squeeze_id",
  //       "values": df_bbks['start_of_squeeze'].cumsum(),
  //       inplace: true
  //     })

  //     const squeeze_id_values = df_bbks['squeeze_id'].values;
  //     const squeeze_counter = [];
  //     let prev_value = squeeze_id_values[0];
  //     let counter = -1;
  //     for (const cur_item of squeeze_id_values) {
  //       if (cur_item == prev_value) counter ++;
  //       else counter = 0;
  //       squeeze_counter.push(counter);
  //       prev_value = cur_item;
  //     }
  //     df_bbks.addColumn({
  //       "column": "squeeze_counter",
  //       "values": squeeze_counter,
  //       inplace: true
  //     })

  //     let distance_from_squeeze = 0;
  //     let last_squeeze_val = null;
  //     for (const row of df_bbks.values) {
  //       let val = '-';
  //       let counter = row[row.length - 1];
  //       let dt = row[11];
  //       if (row[10] || row[9] || row[8]) {
  //         val = counter;
  //         last_squeeze_val = val;
  //         distance_from_squeeze = 0;
  //       } else {
  //         if (distance_from_squeeze <= 5 && last_squeeze_val > 0) {
  //           val = `${-distance_from_squeeze}`;
  //         }
  //         distance_from_squeeze ++;
  //       }
  //       squeeze = val;
  //       // console.log(moment(dt).tz('America/New_York').format('YYYY-MM-DD HH:mm:ss'), squeeze);
  //     }
  //   } catch (err) {
  //     squeeze = '-';
  //     console.log(`${symbol} Fetching squeeze:`, err);
  //   }

  //   console.log(`squeeze ${symbol}`, squeeze);

  //   security.squeeze['1d'] = squeeze;
  //   this._securityDatastore.setSecurity(security);
  // }

  async fetchOneZ(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    if (!checkInvokeCountForTimeframe(timeframe.val, invokeCnt)) {
      return;
    }

    const short_window = 20;
    let squeeze = null;
    let atr = null;

    try {
      aggs = JSON.parse(JSON.stringify(aggs));

      // Remove extended hours data if timeframe is under 1d
      if (timeframe.val === '15m' || timeframe.val === '30m' ||
          timeframe.val === '1h' || timeframe.val === '2h' ||
          timeframe.val === '4h') {
        aggs = aggs.filter(item => {
          const t = moment(item.t);
          const market_begin = moment(item.t).tz('America/New_York').set('hours', 9).set('minutes', 25).set('seconds', 0);
          const market_end = moment(item.t).tz('America/New_York').set('hours', 16).set('minutes', 5).set('seconds', 0);
          return t.isBetween(market_begin, market_end);
        })
      }

      // Create DataFrame
      let df = aggs.reverse();

      // Calculates TR, ATR (average true range)
      const ac = [ ...z.getCol('c', df) ];
      ac.pop(); ac.unshift(NaN);

      df = z.addCol("h-l", ze.colAbs(ze.colSub(z.getCol("h", df), z.getCol("l", df))), df);
      df = z.addCol("h-pc", ze.colAbs(ze.colSub(z.getCol("h", df), ac)), df);
      df = z.addCol("l-pc", ze.colAbs(ze.colSub(z.getCol("l", df), ac)), df);
      df = z.addCol("tr", ze.colMax([z.getCol("h-l", df), z.getCol("h-pc", df), z.getCol("l-pc", df)]), df);
      // df = z.addCol("atr", ze.ema(z.getCol("tr", df), short_window), df);
      const atr_arr = ze.ema(z.getCol("tr", df), short_window);
      atr = atr_arr[atr_arr.length - 1];

      // Calculate simple moving Avg
      df = z.addCol(
        "20sma",
        z.rolling(z.mean, short_window, z.getCol("c", df)).map(item => item === 'NotANumber' ? NaN : item),
        df);

      // Standard deviation
      df = z.addCol(
        "stddev",
        z.rolling(z.std, short_window, z.getCol("c", df)).map(item => item === 'NotANumber' ? NaN : item),
        df);

      // Bollinger bands standard formula
      const s_lower_band = ze.colSub(z.getCol('20sma', df), ze.colMul(z.getCol('stddev', df), 2));
      const s_upper_band = ze.colAdd(z.getCol('20sma', df), ze.colMul(z.getCol('stddev', df), 2));

      // 3 parameters for levels of keltner channels
      // const factorhigh = 1.2;
      const factormid = 1.5;
      const factorlow = 1.8;

      // Keltner band calculation
      df = z.addCol(
        "20smaTR",
        z.rolling(z.mean, short_window, z.getCol("tr", df)).map(item => item === 'NotANumber' ? NaN : item),
        df);
      // const s_lower_keltner_low = ze.colSub(z.getCol('20sma', df), ze.colMul(z.getCol('20smaTR', df), factorlow));
      const s_upper_keltner_low = ze.colAdd(z.getCol('20sma', df), ze.colMul(z.getCol('20smaTR', df), factorlow));
      // const s_lower_keltner_mid = ze.colSub(z.getCol('20sma', df), ze.colMul(z.getCol('20smaTR', df), factormid));
      const s_upper_keltner_mid = ze.colAdd(z.getCol('20sma', df), ze.colMul(z.getCol('20smaTR', df), factormid));
      // const s_lower_keltner_high = ze.colSub(z.getCol('20sma', df), ze.colMul(z.getCol('20smaTR', df), factorhigh));
      // const s_upper_keltner_high = ze.colAdd(z.getCol('20sma', df), ze.colMul(z.getCol('20smaTR', df), factorhigh));

      df = z.addCol('lower_band', s_lower_band, df);
      df = z.addCol('upper_band', s_upper_band, df);
      // df = z.addCol('lower_keltner_low', s_lower_keltner_low, df);
      df = z.addCol('upper_keltner_low', s_upper_keltner_low, df);
      // df = z.addCol('lower_keltner_mid', s_lower_keltner_mid, df);
      df = z.addCol('upper_keltner_mid', s_upper_keltner_mid, df);
      // df = z.addCol('lower_keltner_high', s_lower_keltner_high, df);
      // df = z.addCol('upper_keltner_high', s_upper_keltner_high, df);

      // if bollinger band goes inside Keltner channels it is considered as squeeze
      const in_squeeze_low = (row) => row['upper_band'] < row['upper_keltner_low']
      const in_squeeze_mid = (row) => row['upper_band'] <= row['upper_keltner_mid']
      // const in_squeeze_high = (row) => row['upper_band'] < row['upper_keltner_high']

      for (const item of df) {
        item['squeeze_on_low'] = in_squeeze_low(item);
        item['squeeze_on_mid'] = in_squeeze_mid(item);
        // item['squeeze_on_high'] = in_squeeze_high(item);
      }

      df = ze.dropna(df);

      if (df.length === 0) {
        throw 'empty data to calculate'
      }

      // Fine tune in_squeeze values
      const on_squeeze = [];
      let distance_from_squeeze = 0;
      for (let i = 0 ; i < df.length ; i ++) {
        const row = df[i];
        let value = false;
        if (row['squeeze_on_mid']) {
          distance_from_squeeze = 0;
          value = true;
        } else {
          distance_from_squeeze ++;
          if (row['squeeze_on_low']) {
            let not_on_squeeze_len = distance_from_squeeze;
            if (df[i+1] && df[i+1]['squeeze_on_mid']) {
              not_on_squeeze_len += 1;
            } else if (df[i+2] && df[i+2]['squeeze_on_mid']) {
              not_on_squeeze_len += 2;
            } else {
              not_on_squeeze_len += Infinity;
            }
            if (not_on_squeeze_len <= 3) {
              value = true;
            }
          }
        }
        on_squeeze.push(value);
      }
      df = z.addCol('on_squeeze', on_squeeze, df);

      const on_squeeze_shifted = [ ...z.getCol('on_squeeze', df) ];
      on_squeeze_shifted.pop(); on_squeeze_shifted.unshift(false);

      df = z.addCol('start_of_squeeze', ze.ne(z.getCol('on_squeeze', df), on_squeeze_shifted), df);
      df = z.addCol('squeeze_id', ze.cumsum(z.getCol('start_of_squeeze', df)), df);

      const squeeze_id_values = z.getCol('squeeze_id', df);
      const squeeze_counter = [];
      let prev_value = squeeze_id_values[0];
      let counter = 0;
      for (const cur_item of squeeze_id_values) {
        if (cur_item == prev_value) counter ++;
        else counter = 1;
        squeeze_counter.push(counter);
        prev_value = cur_item;
      }
      df = z.addCol('squeeze_counter', squeeze_counter, df);

      // Calculate squeeze strength values
      distance_from_squeeze = 0;
      let last_squeeze_val = null;
      for (const row of df) {
        let val: any = '-';
        const counter = row['squeeze_counter'];
        // const dt = row['t'];
        if (row['on_squeeze']) {
          val = counter;
          last_squeeze_val = val;
          distance_from_squeeze = 0;
        } else {
          if (distance_from_squeeze <= 5 && last_squeeze_val > 0) {
            if (distance_from_squeeze == 0) val = 0;
            else val = -distance_from_squeeze;
          }
          distance_from_squeeze ++;
        }
        squeeze = val;
        // console.log(moment(dt).tz('America/New_York').format('YYYY-MM-DD HH:mm:ss'), squeeze);
      }
    } catch (err) {
      squeeze = '-';
      // console.log(`Squeeze Calculation err ${symbol} ${timeframe['val']}:`, err);
    }

    // console.log(`squeeze ${symbol} ${timeframe['val']}`, squeeze, atr);

    const event: SnapshotDataProcessResult = {
      type: 'squeeze',
      timeframe: timeframe.val,
      data: {
        symbol,
        squeeze,
        atr
      }
    }
    this.emit(SnapshotFetchEvent.ProcessCompleteEvent, event);
  }

  onFetchComplete(symbol: string, tickerBaseData: Array<any>, timeframe: SnapshotFetchTimeframe, aggs: Array<any>, invokeCnt: number) {
    this.fetchOneZ(symbol, tickerBaseData, timeframe, aggs, invokeCnt);
  }
}

export = SqueezeRecorder;