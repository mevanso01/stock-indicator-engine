export interface SFCommand {
  type: 'fetch' | 'fetch-all',
  invokeCnt: number,
  data: any
}

export interface SFResult {
  type: 'result',
  symbol: string,
  baseData: any,
  timeframe: any,
  aggs: Array<any>,
  invokeCnt: number
}
