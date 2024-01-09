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