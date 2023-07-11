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
