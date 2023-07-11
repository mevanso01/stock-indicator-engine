/* eslint-disable @typescript-eslint/no-var-requires */
const z = require('zebras');

class ZebraExtended {
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  ema(series, span = null, alpha = null, adjust = true, min_period = null) {
    // TODO: handle "adjust", "min_period" parameters
    const data = series
    const k = alpha || 2/(span + 1)
    const emaData = []
    emaData[0] = data[0] 
    for (let i = 1; i < data.length; i++) {
      const newPoint = (data[i] * k) + (emaData[i-1] * (1-k))
      emaData.push(newPoint)
    }
    return emaData;
  }

  colAdd(seriesA, seriesB) {
    const res = [];
    if (seriesA.length !== seriesB.length) {
      throw 'colAdd: sizes are different';
    }
    for (let i = 0 ; i < seriesA.length ; i ++) {
      res.push(Number(seriesA[i]) + Number(seriesB[i]));
    }
    return res;
  }

  colSub(seriesA, seriesB) {
    const res = [];
    if (seriesA.length !== seriesB.length) {
      throw 'colSub: sizes are different';
    }
    for (let i = 0 ; i < seriesA.length ; i ++) {
      res.push(Number(seriesA[i]) - Number(seriesB[i]));
    }
    return res;
  }

  colMul(series, mul) {
    const res = [];
    for (let i = 0 ; i < series.length ; i ++) {
      res.push(Number(series[i]) * mul);
    }
    return res;
  }

  colAbs(series) {
    const res = [];
    for (const item of series) {
      res.push(Math.abs(item));
    }
    return res;
  }

  colMax(arr_series) {
    const res = [];
    const num_cols = arr_series.length;
    for (let i = 0 ; i < num_cols - 1 ; i ++) {
      if (arr_series[i].length !== arr_series[i + 1].length) {
        throw 'colMax: sizes are different';
      }
    }

    const len = arr_series[0].length;
    for (let i = 0 ; i < len ; i ++) {
      const args = [];
      for (let j = 0 ; j < num_cols ; j ++) {
        if (isNaN(arr_series[j][i]))
          args.push(-Infinity);
        else
          args.push(arr_series[j][i]);
      }
      res.push(Math.max.apply(this, args));
    }

    return res;
  }

  dropna(df) {
    return z.filter(r => {
      for (const key in r) {
        if (isNaN(r[key])) {
          return false;
        }
      }
      return true;
    }, df);
  }

  ne(seriesA, seriesB) {
    const res = [];
    if (seriesA.length !== seriesB.length) {
      throw 'colSub: sizes are different';
    }
    for (let i = 0 ; i < seriesA.length ; i ++) {
      res.push(seriesA[i] !== seriesB[i]);
    }
    return res;
  }

  cumsum(series) {
    const res = [];
    if (series.length === 0) return res;

    res.push(series[0]);
    for (let i = 1 ; i < series.length ; i ++) {
      res.push(res[i - 1] + series[i]);
    }

    return res;
  }
}

export = ZebraExtended;