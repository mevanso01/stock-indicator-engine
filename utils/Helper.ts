import moment = require('moment-timezone');

export function checkInvokeCountForTimeframe(timeframe, invokeCnt: number): boolean {
  if (timeframe === '15m') {
    return invokeCnt % 3 === 0;
  }
  if (timeframe === '30m') {
    return invokeCnt % 6 === 0;
  }
  if (timeframe === '1h') {
    return invokeCnt % 12 === 0;
  }
  if (timeframe === '2h') {
    return invokeCnt % 24 === 0;
  }
  if (timeframe === '4h') {
    return invokeCnt % 48 === 0;
  }
  if (timeframe === '1d') {
    return invokeCnt % 24 === 0;
  }
  if (timeframe === '1w' || timeframe === '1mo') {
    return true;
  }
  return false;
}

export async function sleep(millisecond) {
  return new Promise((resolve) => {
    setTimeout(() => resolve(null), millisecond);
  })
}

export function getMinutesForTimeframe(timeframe: string) {
  const minutesInfo = {
    '1m': 1,
    '3m': 3,
    '5m': 5,
    '15m': 15,
    '30m': 30,
    '1h': 60,
    '2h': 120,
    '4h': 240,
    '1d': 960
  }
  return minutesInfo[timeframe] || 0;
}

/**
 * Return minute offset based on EST
 * i.e. 1692000480000 (which is 08/14/2023 04:08:00 EST) becomes 248
 * 
 * @param timestamp : timestamp in milli seconds
 */
export function getMinuteOffsetESTBased(timestamp) {
  const m = moment(timestamp).tz('America/New_York');
  const minute_offset = m.hours() * 60 + m.minutes(); // offset from 00:00 by minute on EST
  return minute_offset;
}

/**
 * Calculates starting point of current timeframe.
 * For example
 *  Now: '2024/06/14 07:28:20 AM ET'
 *  tfStartedAt: '2024/05/07 07:28:20 AM ET'
 * 
 *  timeframe: 1m,  then Result is '2024/06/14 07:28:00 AM ET'
 *  timeframe: 3m,  then Result is '2024/06/14 07:27:00 AM ET'
 *  timeframe: 5m,  then Result is '2024/06/14 07:25:00 AM ET'
 *  timeframe: 15m, then Result is '2024/06/14 07:15:00 AM ET'
 *  timeframe: 30m, then Result is '2024/06/14 07:00:00 AM ET'
 *  timeframe: 1h,   then Result is '2024/06/14 07:00:00 AM ET'
 *  timeframe: 2h,   then Result is '2024/06/14 06:00:00 AM ET'
 *  timeframe: 4h,   then Result is '2024/06/14 04:00:00 AM ET'
 *  timeframe: 1d,  then Result is '2024/06/14 04:00:00 AM ET' if dayOpenZero is false
 *                                 '2024/06/14 00:00:00 AM ET' if dayOpenZero is true
 *  timeframe: 1w,   then Result is '2024/06/11 07:28:20 AM ET'
 *  timeframe: 1mo,   then Result is '2024/06/07 07:28:20 AM ET'
 * 
 * @param {string} timeframe '1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo'
 * @param {*} tfStartedAt Starting date for calculation. Only valid for '1w' and '1mo' timeframes
 * @param {boolean} dayOpenZero If true, 1day timeframe will be 00:00AM instead of 04:00AM
 * @returns Date object
 */
export function getCurrentTimeframeStartingPoint(timeframe: string, tfStartedAt, dayOpenZero: boolean, now: Date = new Date()): Date {
  const dayStart = moment(now).tz('America/New_York').set('hour', 4).set('minute', 0).set('second', 0).set('millisecond', 0);
  const dayEnd = moment(now).tz('America/New_York').set('hour', 20).set('minute', 0).set('second', 0).set('millisecond', 0);

  let res;

  if (timeframe === '1w' || timeframe === '1mo') {
    if (!tfStartedAt) return dayStart.toDate();
    let diff;
    if (timeframe === '1w') {
      diff = parseInt(moment.duration(moment(dayStart).diff(moment(tfStartedAt))).asWeeks().toString())
      res = moment(tfStartedAt).add(diff, 'weeks');
    } else {
      diff = parseInt(moment.duration(moment(dayStart).diff(moment(tfStartedAt))).asMonths().toString())
      res = moment(tfStartedAt).add(diff, 'months');
    }
    return res.toDate();
  }
  if (timeframe === '1d') {
    if (dayOpenZero) {
      dayStart.set('hour', 0);
    }
    return dayStart.toDate();
  }

  const minutes = getMinutesForTimeframe(timeframe);
  if (!minutes) return null;

  const diff = Math.floor(parseInt(moment.duration(moment(now).diff(dayStart)).asMinutes().toString()) / minutes);
  res = moment(dayStart).add(diff * minutes, 'minutes');
  if (res.isSameOrAfter(dayEnd)) {
    res = dayEnd;
    res.subtract(minutes, 'minutes');
  };
  return res.toDate();
}

/**
 * Returns a timepoint value for the given timeframe and timestamp (milliseconds).
 *
 * Rules:
 *  - '1mo' : month number, 1 (Jan) ~ 12 (Dec)
 *  - '1w'  : ISO week number of the year, 1 ~ 53
 *  - '1d'  : day-of-month, 1 ~ 31
 *  - others: number of completed intervals elapsed since 04:00 AM ET
 *            e.g. for '15m': 04:05 AM → 0, 04:15 AM → 1
 */
export function getTimepointForTimeframe(timeframe: string, timestamp: number): number {
  const m = moment(timestamp).tz('America/New_York');

  if (timeframe === '1mo') {
    return m.month() + 1;
  }
  if (timeframe === '1w') {
    return m.isoWeek();
  }
  if (timeframe === '1d') {
    return m.date();
  }

  const dayStartMinutes = 4 * 60; // 04:00 AM ET in minutes-from-midnight
  const currentMinutes = m.hours() * 60 + m.minutes();
  const intervalMinutes = getMinutesForTimeframe(timeframe);
  if (!intervalMinutes) return 0;
  return Math.floor((currentMinutes - dayStartMinutes) / intervalMinutes);
}

/**
 * Calculates VWap slope value
 * It first calculates artan value of dvw/dt,
 * and then transform value to -10 ~ 10 range
 * 
 * @param {string} timeframe - timeframe
 * @param {number} dt - delta time in seconds
 * @param {number} dvw - delta vw
 * @returns {number} Vwap slope value
 */
export function getVwapSlope(timeframe: string, dt: number, dvw: number) {
  let result: number;
  if (!dt) {
    if (!dvw) {
      result = 0;
    } else {
      result = 10 * (dvw > 0 ? 1 : -1);
    }
  } else {
    let scaleFactor = 1;
    if (timeframe === '1mo') {
      scaleFactor = 30;
    } else if (timeframe === '1w') {
      scaleFactor = 7;
    } else {
      scaleFactor = getMinutesForTimeframe(timeframe) * 60;
    }
    scaleFactor = scaleFactor / 2;
    const atan = Math.atan(dvw * scaleFactor / dt);
    result = (atan / Math.PI) * 20;
    result = parseFloat(result.toFixed(2));
  }
  return result;
}