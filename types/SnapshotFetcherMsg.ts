export interface SFCommand {
  type: 'fetch',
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
