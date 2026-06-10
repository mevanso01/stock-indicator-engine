import moment = require('moment-timezone');
import Stream = require('stream');

import DiscoveryRedisUpdater from '../app-worker/DiscoveryRedisUpdater';

import Trade = require("./Trade");
import Aggregate = require("./Aggregate");
import TradePrice = require("./TradePrice");
import AlpacaLULD = require('./AlpacaLULD');
import AlpacaHalt = require('./AlpacaHalt');
import { TFObject } from "./TFObject";
import { RealtimeDiscoveryUpdateChunk } from './RealtimeDiscoveryUpdateItem';
import { RealtimeAlertUpdateChunk } from './RealtimeAlertUpdateItem';
import { SecurityPriceHistoryItem } from "./SecurityPriceHistoryItem";
import { SecurityVolAggItem } from "./SecurityVolAggItem";
import { SecurityAggItem } from './SecurityAggItem';
import { SecurityVolAvgData } from './SecurityVolAvgData';

import config = require('../config/Config');

import { getCurrentTimeframeStartingPoint, getMinuteOffsetESTBased, getMinutesForTimeframe, getVwapSlope } from '../utils/Helper';

import { getSnapshotBars, getStockSplit } from '../services/Api'

import { TOKENS as DI_TOKENS, container as DI_container } from '../di';


class Security {
  discoveryRedisUpdater: DiscoveryRedisUpdater;

  symbol: string;
  name: string;
  private _sector: string;
  sic_code: string;
  sic_desc: string;
  private _industry: string;
  private _list_date: string;
  private _marketCap: number;           // Priority order: FMP marketCap, Polygon market_cap
  private _float: number;               // Priority order: FMP floatShared, TwelveData float, Polygon float, FMP outstandingShares
  private _shortRatio: number;
  ipoYear: number;
  exchange: string;
  indices: Array<string>;
  private _lastTrendingAt: Date;
  private _isTrending: boolean;
  private _lastNewsAt: number;
  private _gapFilled: boolean;
  private _gap: number;

  private _lastTradePrice: number; // Price
  private _priorDayLast: number;
  private _priceDist: TFObject<Array<number>>;
  yearHigh: number = null;
  yearLow: number = null;
  private _dailyHigh: number = null;
  private _dailyLow: number = null;
  private _latestHigh: Trade = null;
  private _latestLow: Trade = null;
  private _highCount: number;
  private _lowCount: number;
  private _momentum: TFObject<number>;
  private _tradeCount: TFObject<Array<number>>;

  private _moneyFlow: TFObject<Array<number>>;
  private _realVol: TFObject<Array<number>>;
  private _avgVolume: number;    // Average volume, 3 months Average volume by FMP
  private _uVol: TFObject<number>;
  private _AV: number;           // Accumulated Volume
  private _VWAP: TFObject<any> = null;    // Volume weighted average price
  private _VWAP_DIST: TFObject<any> = null;
  private _VWAP_SLOPE: TFObject<Array<number>> = null;

  private _luld: AlpacaLULD = null;
  private _halt: AlpacaHalt = null;
  private _lastHaltAt: number = null;

  private _squeeze: TFObject<any> = null;
  private _trend: TFObject<Array<any>> = null;
  private _atr: TFObject<any> = null;
  private _atrDist: TFObject<any> = null;

  lastHistory: Array<SecurityPriceHistoryItem>;    // Array of price change history for the last 4 hours today, unique by minute
  last1MHistory: Array<any> = null;   // daily close price data for last 1 month
  v6MHistory: Array<any> = null;      // daily volume data for last 6 month
  vw1MHistory: Array<number> = null;             // last 1 month vw history
  vw1WHistory: Array<number> = null;             // last 1 week vw history
  vw2MValue: number = null;                      // vw value of 2 months back
  vw2WValue: number = null;                      // vw value of 2 weeks back

  aggHistory: TFObject<Array<SecurityAggItem>> = null;                // Last 10 data points of Polgyon Agg data for every timeframe, in desc order

  volAggHistory: TFObject<Array<SecurityVolAggItem>> = null;          // Last 10 data points of (vw, v) aggs data for today for every timeframe, in desc order. There's no time gap in this array. This includes current volAggStatus value.
  volAggStatus: TFObject<SecurityVolAggStatus> = null;                // status data for vol agg calculation
  volAvgData: SecurityVolAvgData = null;                              // Last 30 days volume average data for each minute of the day for each timeframe window
  private _splitHistory: Array<any> = null;        // Last 30 day stock split history

  tradeCountStatus: TFObject<SecurityTradeCountStatus> = null;            // status data for trade count calculation
  tradeCountHistory: TFObject<Array<SecurityTradeCountStatus>> = null;    // Last 10 data points for every timeframe except 1 min, 3 min, and 5 min, in desc order. There's no time gap in this array. This doesn't include current tradeCountStatus value.

  private _hasTradeToday: boolean;

  get sector(): string {
    return this._sector;
  }
  set sector(value: string) {
    if (value !== this._sector) {
      this._sector = value;
      this.updateRedisStore('e', value);
    }
  }

  get industry(): string {
    return this._industry;
  }
  set industry(value: string) {
    this._industry = value;
    this.updateRedisStore('i', value);
  }

  get list_date(): string {
    return this._list_date;
  }
  set list_date(value: string) {
    this._list_date = value;
    this.updateRedisStore('ld', value);
  }

  get float(): number {
    return this._float;
  }
  set float(value: number) {
    if (value !== this._float) {
      this._float = value;
      this.updateRedisStore('f', value);
    }
  }

  get shortRatio(): number {
    return this._shortRatio;
  }
  set shortRatio(value: number) {
    if (value !== this._shortRatio) {
      this._shortRatio = value;
      this.updateRedisStore('sr', value);
    }
  }

  get lastTrendingAt(): Date {
    return this._lastTrendingAt;
  }
  set lastTrendingAt(value: Date) {
    this._lastTrendingAt = value;
    this.updateIsTrending();
  }

  get isTrending(): boolean {
    return this._isTrending;
  }
  set isTrending(value: boolean) {
    if (value != this._isTrending) {
      this._isTrending = value;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "trending",
        symbol: this.symbol,
        timeframe: null,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('t', this._isTrending);
    }
  }

  get lastNewsAt(): number {
    return this._lastNewsAt;
  }
  set lastNewsAt(value: number) {
    if (value !== this._lastNewsAt) {
      this._lastNewsAt = value || null;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "news",
        symbol: this.symbol,
        timeframe: null,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('n', value);
    }
  }

  get marketCap(): number {
    return this._marketCap;
  }
  set marketCap(value: number) {
    if (value !== this._marketCap) {
      this._marketCap = value;
      this.updateRedisStore('c', value && !isNaN(value) ? parseFloat(value.toFixed(0)) : value);
    }
  }

  get priorDayLast(): number {
    return this._priorDayLast;
  }
  set priorDayLast(value: number) {
    if (value !== this._priorDayLast) {
      this._priorDayLast = value;
      this.updateRedisStore('pl', value);
    }
  }

  get lastTradePrice(): number {
    return this._lastTradePrice;
  }
  set lastTradePrice(value: number) {
    if (value != this._lastTradePrice) {
      this._lastTradePrice = value;

      this.updateRedisStore('l', value);

      this.updateVWapDist();
      this.updateATRDist();
    }
  }

  get priceDist(): TFObject<Array<number>> {
    return this._priceDist;
  }
  set priceDist(value: TFObject<Array<number>>) {
    if (JSON.stringify(value) !== JSON.stringify(this._priceDist)) {
      this._priceDist = value;
      this.updateRedisStore('p', this.getPriceDistList());
    }
  }
  priceDistTF(timeframe: string, value: Array<number>) {
    if (JSON.stringify(value) !== JSON.stringify(this._priceDist[timeframe])) {
      this._priceDist[timeframe] = value;
      this.updateRedisStore('p', this.getPriceDistList());
    }
  }

  get dailyHigh(): number {
    return this._dailyHigh;
  }
  set dailyHigh(value: number) {
    this._dailyHigh = value;
    this.updateRedisStore('dh', value);
  }

  get dailyLow(): number {
    return this._dailyLow;
  }
  set dailyLow(value: number) {
    this._dailyLow = value;
    this.updateRedisStore('dl', value);
  }

  get highCount(): number {
    return this._highCount;
  }
  set highCount(value: number) {
    if (value !== this._highCount) {
      this._highCount = value;
      this.updateRedisStore('hc', value || 0);
    }
  }

  get lowCount(): number {
    return this._lowCount;
  }
  set lowCount(value: number) {
    if (value !== this._lowCount) {
      this._lowCount = value;
      this.updateRedisStore('lc', value || 0);
    }
  }

  get momentum(): TFObject<number> {
    return this._momentum;
  }
  set momentum(value: TFObject<number>) {
    if (JSON.stringify(value) !== JSON.stringify(this._momentum)) {
      this._momentum = value;

      const data = this.getMomentumList();
      for (const key in data) {
        this.updateRedisStore(key, data[key]);
      }
    }
  }
  momentumTF(timeframe: string, value: number) {
    if (value !== this._momentum[timeframe]) {
      this._momentum[timeframe] = value;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "momentum",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore(this.getMomentumFieldName(timeframe), value);
    }
  }

  get latestHigh(): Trade {
    return this._latestHigh;
  }
  set latestHigh(value: Trade) {
    this._latestHigh = value;
    this.updateRedisStore('lh', value ? value.price : 0);
  }

  get latestLow(): Trade {
    return this._latestLow;
  }
  set latestLow(value: Trade) {
    this._latestLow = value;
    this.updateRedisStore('ll', value ? value.price : 0);
  }

  get moneyFlow(): TFObject<Array<number>> {
    return this._moneyFlow;
  }
  set moneyFlow(value: TFObject<Array<number>>) {
    if (JSON.stringify(value) !== JSON.stringify(this._moneyFlow)) {
      this._moneyFlow = value;
      this.updateRedisStore('mf', this.getMoneyFlow());
    }
  }
  moneyFlowTF(timeframe: string, value: Array<number>) {
    if (JSON.stringify(value) !== JSON.stringify(this._moneyFlow[timeframe])) {
      this._moneyFlow[timeframe] = value;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "moneyflow",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('mf', this.getMoneyFlow());
    }
  }

  get realVol(): TFObject<Array<number>> {
    return this._realVol;
  }
  set realVol(value: TFObject<Array<number>>) {
    if (JSON.stringify(value) !== JSON.stringify(this._realVol)) {
      this._realVol = value;
      this.updateRedisStore('rv', this.getMoneyFlow(null, true));
    }
  }
  realVolTF(timeframe: string, value: Array<number>) {
    if (JSON.stringify(value) !== JSON.stringify(this._realVol[timeframe])) {
      this._realVol[timeframe] = value;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "realvol",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('rv', this.getMoneyFlow(null, true));
    }
  }

  get uVol(): TFObject<number> {
    return this._uVol;
  }
  set uVol(value: TFObject<number>) {
    if (JSON.stringify(value) !== JSON.stringify(this._uVol)) {
      this._uVol = value;
    }
  }
  uVolTF(timeframe: string, value: number) {
    if (!isNaN(value)) {
      value = parseFloat((value || 0).toFixed(2));
    }
    if (value !== this._uVol[timeframe]) {
      if (timeframe === '1d') {
        const realtimeAlertUpdate: RealtimeAlertUpdateChunk = {
          type: "uvol",
          symbol: this.symbol,
          timeframe,
          value: {
            prev_uv: this._uVol[timeframe],
            uv: value
          }
        }
        const rtAlertStream: Stream.Transform = DI_container.get(DI_TOKENS.rtAlertStream);
        rtAlertStream.push(realtimeAlertUpdate);
      }

      this._uVol[timeframe] = value;

      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "uvol",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore(this.getUVolFieldName(timeframe), value);
    }
  }

  get avgVolume(): number {
    return this._avgVolume;
  }
  set avgVolume(value: number) {
    if (value !== this._avgVolume) {
      this._avgVolume = value;
      this.updateRedisStore('av', value);
    }
  }

  get AV(): number {
    return this._AV;
  }
  set AV(value: number) {
    if (value !== this._AV) {
      this._AV = value;
      this.updateRedisStore('v', value || 0);
    }
  }

  get gapFilled(): boolean {
    return this._gapFilled;
  }
  set gapFilled(value: boolean) {
    this._gapFilled = value;
    if (value) {
      this.gap = 0;
    }
  }

  get gap(): number {
    return this._gap;
  }
  set gap(value: number) {
    if (this.gapFilled) {
      value = 0;
    }
    if (value !== this._gap) {
      this._gap = value;
      const formattedValue = parseFloat((value || 0).toFixed(2));

      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "gap",
        symbol: this.symbol,
        timeframe: null,
        value: formattedValue,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('g', formattedValue);
    }
  }

  get luld(): AlpacaLULD {
    return this._luld;
  }
  set luld(value: AlpacaLULD) {
    this._luld = value;
    this.updateRedisStore('ud', value ? [value.up, value.down] : null);
  }

  get halt(): AlpacaHalt {
    return this._halt;
  }
  set halt(value: AlpacaHalt) {
    this._halt = value;
    this.updateRedisStore('h', !!value);
  }

  get lastHaltAt(): number {
    return this._lastHaltAt;
  }
  set lastHaltAt(value: number) {
    this._lastHaltAt = value;
    this.updateRedisStore('lha', value);
  }

  get squeeze(): TFObject<any> {
    return this._squeeze;
  }
  set squeeze(value: TFObject<any>) {
    if (JSON.stringify(value) !== JSON.stringify(this._squeeze)) {
      this._squeeze = value;
      this.updateRedisStore('z', this.getSqueeze());
    }
  }
  squeezeTF(timeframe: string, value: any) {
    if (value != this._squeeze[timeframe]) {
      this._squeeze[timeframe] = value;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "squeeze",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('z', this.getSqueeze());
    }
  }

  get trend(): TFObject<Array<any>> {
    return this._trend;
  }
  set trend(value: TFObject<Array<any>>) {
    if (JSON.stringify(value) !== JSON.stringify(this._trend)) {
      this._trend = value;
      this.updateRedisStore('st', this.getTrend());
    }
  }
  trendTF(timeframe: string, value: Array<any>) {
    const stored = this._trend[timeframe];
    const incomingTimepoint = value[2];
    const storedTimepoint = stored && stored.length >= 3 ? stored[2] : undefined;

    let newValue: Array<any>;
    if (storedTimepoint !== undefined && incomingTimepoint === storedTimepoint) {
      // Same timepoint: refresh result/pricePoint, keep existing timepoint and prevResult
      newValue = [value[0], value[1], incomingTimepoint, stored[3] ?? null];
    } else {
      // New timepoint: promote current result to prevResult slot
      newValue = [value[0], value[1], incomingTimepoint, stored && stored.length > 0 ? stored[0] : null];
    }

    if (JSON.stringify(newValue) != JSON.stringify(stored)) {
      this._trend[timeframe] = newValue;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "trend",
        symbol: this.symbol,
        timeframe,
        value: newValue,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('st', this.getTrend());
    }
  }

  get atr(): TFObject<any> {
    return this._atr;
  }
  set atr(value: TFObject<any>) {
    this._atr = value;
  }
  atrTF(timeframe: string, value: any) {
    if (value != this._atr[timeframe]) {
      this._atr[timeframe] = value;
      this.updateATRDist(timeframe);
    }
  }

  get atrDist(): TFObject<any> {
    return this._atrDist;
  }
  set atrDist(value: TFObject<any>) {
    if (JSON.stringify(value) !== JSON.stringify(this._atrDist)) {
      this._atrDist = value;
      this.updateRedisStore('tr', this.getATR());
    }
  }
  atrDistTF(timeframe: string, value: any) {
    if (value != this._atrDist[timeframe]) {
      this._atrDist[timeframe] = value;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "atr",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('tr', this.getATR());
    }
  }

  get VWAP(): TFObject<any> {
    return this._VWAP;
  }
  set VWAP(value: TFObject<any>) {
    this._VWAP = value;
  }
  VWAPTF(timeframe: string, value: any) {
    if (value != this._VWAP[timeframe]) {
      this._VWAP[timeframe] = value;
      if (timeframe === '1d') {
        this.updateVWapDist('1mo');
        this.updateVWapDist('1w');
        this.updateVWapSlope('1mo');
        this.updateVWapSlope('1w');
      }
    }
  }

  get VWAP_DIST(): TFObject<any> {
    return this._VWAP_DIST;
  }
  set VWAP_DIST(value: TFObject<any>) {
    if (JSON.stringify(value) !== JSON.stringify(this._VWAP_DIST)) {
      this._VWAP_DIST = value;

      const data = this.getVWapList();
      for (const key in data) {
        this.updateRedisStore(key, data[key]);
      }
    }
  }
  VWAP_DISTTF(timeframe: string, value: any) {
    if (value != this._VWAP_DIST[timeframe]) {
      if (timeframe === '1d' && this.volAggHistory[timeframe].length) {
        const realtimeAlertUpdate: RealtimeAlertUpdateChunk = {
          type: "vwap_dist",
          symbol: this.symbol,
          timeframe,
          value: {
            prev_vwap_dist: this._VWAP_DIST[timeframe],
            vwap_dist: value,
            vwap: this.volAggHistory[timeframe][0].vw
          }
        }
        const rtAlertStream: Stream.Transform = DI_container.get(DI_TOKENS.rtAlertStream);
        rtAlertStream.push(realtimeAlertUpdate);
      }

      this._VWAP_DIST[timeframe] = value;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "vwap_dist",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore(this.getVWapFieldName(timeframe), value)
    }
  }

  get VWAP_SLOPE() {
    return this._VWAP_SLOPE;
  }
  set VWAP_SLOPE(value: TFObject<any>) {
    if (JSON.stringify(value) !== JSON.stringify(this._VWAP_SLOPE)) {
      this._VWAP_SLOPE = value;
      this.updateRedisStore('vws', this.getVWapSlopeList(null));
    }
  }
  VWAP_SLOPETF(timeframe: string, value: Array<number>) {
    if (JSON.stringify(value) != JSON.stringify(this._VWAP_SLOPE[timeframe])) {
      this._VWAP_SLOPE[timeframe] = value;

      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "vwap_slope",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('vws', this.getVWapSlopeList(null));
    }
  }

  get tradeCount(): TFObject<Array<number>> {
    return this._tradeCount;
  }
  set tradeCount(value: TFObject<Array<number>>) {
    if (JSON.stringify(value) !== JSON.stringify(this._tradeCount)) {
      this._tradeCount = value;
      this.updateRedisStore('tc', this.getTradeCount())
    }
  }
  tradeCountTF(timeframe: string, value: Array<number>) {
    if (JSON.stringify(value) != JSON.stringify(this._tradeCount[timeframe])) {
      this._tradeCount[timeframe] = value;
      const realtimeUpdate: RealtimeDiscoveryUpdateChunk = {
        type: "tradecount",
        symbol: this.symbol,
        timeframe,
        value,
      };
      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(realtimeUpdate);

      this.updateRedisStore('tc', this.getTradeCount())
    }
  }

  get hasTradeToday(): boolean {
    return this._hasTradeToday;
  }
  set hasTradeToday(value: boolean) {
    if (value !== this._hasTradeToday) {
      this._hasTradeToday = value;
      this.updateRedisStore('ht', value);
    }
  }

  get splitHistory(): Array<any> {
    return this._splitHistory;
  }
  set splitHistory(value: Array<any>) {
    if (JSON.stringify(value) !== JSON.stringify(this._splitHistory)) {
      this._splitHistory = value;
      this.updateRedisStore('sh', value);
    }
  }

  constructor(
    symbol: string,
    name = "",
    sector = "",
    industry = "",
    ipoYear = -1,
    exchange = "",
    indices: string[] = [],
    lastTrendingAt: Date = null,
    yearHigh = 0,
    yearLow = 0,
    dailyHigh = 0,
    dailyLow = 0,
    latestHigh: Trade = null,
    latestLow: Trade = null,
    highCount = 0,
    lowCount = 0,
    avgVolume = 0,
    VWAP = 0,
    UV = 0,
    AV = 0,
    lastTradePrice = 0,
    sic_code = "",
    sic_desc = "",
    list_date = ""
  ) {
    this.symbol = symbol;
    this.name = name;

    this.discoveryRedisUpdater = DI_container.get(DI_TOKENS.discoveryRedisUpdater);
    this.updateRedisStore('s', symbol);

    const securityDatastore = DI_container.get(DI_TOKENS.datastore);

    this.priceDist = {
      '1m': [0, 0],
      '3m': [0, 0],
      '5m': [0, 0],
      '15m': [0, 0],
      '30m': [0, 0],
      '1h': [0, 0],
      '2h': [0, 0],
      '4h': [0, 0],
      '1d': [0, 0],
      '1w': [0, 0],
      '1mo': [0, 0]
    }
    this.momentum = {
      '1m': 0,
      '3m': 0,
      '5m': 0,
      '15m': 0,
      '30m': 0,
      '1h': 0,
      '2h': 0,
      '4h': 0,
      '1d': 0,
      '1w': 0,
      '1mo': 0
    }
    this.moneyFlow = {
      '1m': [0, 0],
      '3m': [0, 0],
      '5m': [0, 0],
      '15m': [0, 0],
      '30m': [0, 0],
      '1h': [0, 0],
      '2h': [0, 0],
      '4h': [0, 0],
      '1d': [0, 0],
      '1w': [0, 0],
      '1mo': [0, 0]
    }
    this.realVol = {
      '1m': [0, 0],
      '3m': [0, 0],
      '5m': [0, 0],
      '15m': [0, 0],
      '30m': [0, 0],
      '1h': [0, 0],
      '2h': [0, 0],
      '4h': [0, 0],
      '1d': [0, 0],
      '1w': [0, 0],
      '1mo': [0, 0]
    }
    this.uVol = {
      '1m': 0,
      '3m': 0,
      '5m': 0,
      '15m': 0,
      '30m': 0,
      '1h': 0,
      '2h': 0,
      '4h': 0,
      '1d': UV,
      '1w': 0,
      '1mo': 0
    }
    this.VWAP = {
      '1m': 0,
      '3m': 0,
      '5m': 0,
      '15m': 0,
      '30m': 0,
      '1h': 0,
      '2h': 0,
      '4h': 0,
      '1d': VWAP,
      '1w': 0,
      '1mo': 0
    }
    this.VWAP_DIST = {
      '1m': 0,
      '3m': 0,
      '5m': 0,
      '15m': 0,
      '30m': 0,
      '1h': 0,
      '2h': 0,
      '4h': 0,
      '1d': 0,
      '1w': 0,
      '1mo': 0
    }
    this.VWAP_SLOPE = {
      '1m': [0, 0],
      '3m': [0, 0],
      '5m': [0, 0],
      '15m': [0, 0],
      '30m': [0, 0],
      '1h': [0, 0],
      '2h': [0, 0],
      '4h': [0, 0],
      '1d': [0, 0],
      '1w': [0, 0],
      '1mo': [0, 0]
    }
    this.squeeze = {
      '1m': '-',
      '3m': '-',
      '5m': '-',
      '15m': '-',
      '30m': '-',
      '1h': '-',
      '2h': '-',
      '4h': '-',
      '1d': '-',
      '1w': '-',
      '1mo': '-'
    };
    this.atr = {
      '1m': 0,
      '3m': 0,
      '5m': 0,
      '15m': 0,
      '30m': 0,
      '1h': 0,
      '2h': 0,
      '4h': 0,
      '1d': 0,
      '1w': 0,
      '1mo': 0
    };
    this.atrDist = {
      '1m': 0,
      '3m': 0,
      '5m': 0,
      '15m': 0,
      '30m': 0,
      '1h': 0,
      '2h': 0,
      '4h': 0,
      '1d': 0,
      '1w': 0,
      '1mo': 0
    };
    this._trend = {
      '1m': [],
      '3m': [],
      '5m': [],
      '15m': [],
      '30m': [],
      '1h': [],
      '2h': [],
      '4h': [],
      '1d': [],
      '1w': [],
      '1mo': []
    };
    this.aggHistory = {
      '1m': [],                         // values are never filled
      '3m': [],
      '5m': [],                         // values are never filled
      '15m': [],
      '30m': [],
      '1h': [],
      '2h': [],
      '4h': [],
      '1d': [],
      '1w': [],
      '1mo': []
    }
    this.volAggHistory = {
      '1m': [],
      '3m': [],
      '5m': [],
      '15m': [],
      '30m': [],
      '1h': [],
      '2h': [],
      '4h': [],
      '1d': [],
      '1w': [],     // never used
      '1mo': []     // never used
    }
    this.volAggStatus = {
      '1m': null,
      '3m': null,
      '5m': null,
      '15m': null,
      '30m': null,
      '1h': null,
      '2h': null,
      '4h': null,
      '1d': null,
      '1w': null,     // never used
      '1mo': null     // never used
    }
    this.volAvgData = {};
    this.splitHistory = [];

    this.tradeCount = {
      '1m': [0, 0],
      '3m': [0, 0],
      '5m': [0, 0],
      '15m': [0, 0],
      '30m': [0, 0],
      '1h': [0, 0],
      '2h': [0, 0],
      '4h': [0, 0],
      '1d': [0, 0],
      '1w': [0, 0],
      '1mo': [0, 0]
    }
    this.tradeCountStatus = {
      '1m': null,
      '3m': null,
      '5m': null,
      '15m': null,
      '30m': null,
      '1h': null,
      '2h': null,
      '4h': null,
      '1d': null,
      '1w': null,
      '1mo': null
    };
    this.tradeCountHistory = {
      '1m': null,
      '3m': null,
      '5m': null,
      '15m': null,
      '30m': null,
      '1h': null,
      '2h': null,
      '4h': null,
      '1d': null,
      '1w': null,
      '1mo': null
    };

    this.sector = sector;
    this.float = securityDatastore.getFloat(symbol);
    this.shortRatio = securityDatastore.getShortRatio(symbol);
    this.industry = industry;
    this.marketCap = 0;
    this.ipoYear = ipoYear;
    this.exchange = exchange;
    this.indices = indices;
    this.lastTrendingAt = lastTrendingAt;
    this.isTrending = false;
    this.yearHigh = yearHigh;
    this.yearLow = yearLow;
    this.dailyHigh = dailyHigh;
    this.dailyLow = dailyLow;
    this.latestHigh = latestHigh;
    this.latestLow = latestLow;
    this.highCount = highCount;
    this.lowCount = lowCount;
    this.priorDayLast = 0;
    this.avgVolume = avgVolume;
    this.AV = AV;
    this.lastHistory = [];
    this.last1MHistory = null;
    this.v6MHistory = null;
    this.vw1MHistory = null;
    this.vw1WHistory = null;
    this.lastNewsAt = null;
    this.sic_code = sic_code;
    this.sic_desc = sic_desc;
    this.list_date = list_date;
    this.gapFilled = false;
    this.gap = 0;
    this.halt = null;
    this.luld = null;
    this.lastHaltAt = null;
    this.lastTradePrice = lastTradePrice;
    this.hasTradeToday = false;

    if (this.exchange == "nasdaq") {
      this.indices.push(this.exchange);
    }

    this.fetchRedisData();
  }

  updateRedisStore(field: string, value: any, timeframe = null) {
    this.discoveryRedisUpdater.storeData(this.symbol, field, value);
  }

  async fetchAggHistoryDetails(params: any = {}) {
    const { fetchUVol } = params;
    try {
      this.last1MHistory = [];
      this.v6MHistory = [];
      this.vw1MHistory = [];
      this.vw1WHistory = [];

      let tradeCount1W = 0;
      let tradeCount1M = 0;

      // Get last 1 month data
      // Change this to 6 months if we need v6MHistory for UVol calculation in this datasource instance
      const from_date = moment().tz('America/New_York').subtract(6, 'months').format('YYYY-MM-DD'); // 6 months before
      const to_date = moment().tz('America/New_York').format('YYYY-MM-DD')                          // current day
      const tickers = await getSnapshotBars({
        symbol: this.symbol,
        from_date,
        to_date,
        interval: 'day',
        multipler: 1,
        sort: 'desc'
      })
      // console.log("Fetched Agg history data:", this.symbol);
      const t2Mago = moment().tz('America/New_York').subtract(2, 'month').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      const t1Mago = moment().tz('America/New_York').subtract(1, 'month').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      const t2Wago = moment().tz('America/New_York').subtract(2, 'week').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      const t1Wago = moment().tz('America/New_York').subtract(1, 'week').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      const timeframeWindowStart1M = moment().tz('America/New_York').set('date', 1).set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      const timeframeWindowStart1W = moment().tz('America/New_York').set('day', 0).set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      const timeframeWindowStart1D = moment().tz('America/New_York').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      if (Array.isArray(tickers)) {
        for (const ticker of tickers) {
          const t = moment(ticker.t);
          this.v6MHistory.push({
            v: ticker.v,
            t: ticker.t
          })
          if (t.isSameOrAfter(t2Mago)) {
            this.vw2MValue = ticker.vw;
          }
          if (t.isSameOrAfter(t1Mago)) {
            this.last1MHistory.push({
              c: ticker.c,
              t: ticker.t
            });
            this.vw1MHistory.push(ticker.vw);
          }
          if (t.isSameOrAfter(t2Wago)) {
            this.vw2WValue = ticker.vw;
          }
          if (t.isSameOrAfter(t1Wago)) {
            this.vw1WHistory.push(ticker.vw);
          }
          if (t.isSameOrAfter(timeframeWindowStart1M)) {
            tradeCount1M += ticker.n;
          }
          if (t.isSameOrAfter(timeframeWindowStart1W)) {
            tradeCount1W += ticker.n;
          }
          if (t.isSameOrAfter(timeframeWindowStart1D)) {
            this.tradeCountStatus['1d'] = {
              cnt: ticker.n,
              t: timeframeWindowStart1D.unix() * 1000
            } as SecurityTradeCountStatus;
          }
        }
      }

      this.tradeCountStatus['1w'] = {
        cnt: tradeCount1W,
        t: timeframeWindowStart1W.unix() * 1000
      } as SecurityTradeCountStatus;
      this.tradeCountStatus['1mo'] = {
        cnt: tradeCount1M,
        t: timeframeWindowStart1M.unix() * 1000
      } as SecurityTradeCountStatus;

      this.updateVWapDist("1w");
      this.updateVWapDist("1mo");
      this.updateVWapSlope("1w");
      this.updateVWapSlope("1mo");
      this.updatePriceDist("1w");
      this.updatePriceDist("1mo");
      this.updateTradeCount("1w");
      this.updateTradeCount("1mo");
    } catch (e) {
      console.log(this.constructor.name, 'fetchAggHistoryDetails Error:', this.symbol, e);
    }

    // Prepare base data for UVol calculation
    if (fetchUVol) {
      try {
        // Get last 40 days
        const from_date = moment().tz('America/New_York').subtract(40, 'days').format('YYYY-MM-DD');    // 40 days before
        const to_date = moment().tz('America/New_York').format('YYYY-MM-DD');                           // current day
        const aggs = await getSnapshotBars({
          symbol: this.symbol,
          from_date,
          to_date,
          interval: 'minute',
          multipler: 1,
          sort: 'asc',
          limit: 50000
        });
        const sumVolPerMinute: {
          [minute: number]: {
            cnt: number;
            sum: number;
          }
        } = {};
        const sumVolPerMinuteTimeframe: {
          [minute: number]: TFObject<{
            cnt: number;
            sum: number;
          }>
        } = {};

        let numberOfDays = 0;
        let prevDateStr = null;
        for (const agg of aggs) {
          const {v, t} = agg;
          const min = getMinuteOffsetESTBased(t);
          if (!sumVolPerMinute[min]) {
            sumVolPerMinute[min] = {
              cnt: 0,
              sum: 0
            }
          }
          sumVolPerMinute[min].cnt ++;
          sumVolPerMinute[min].sum += v;

          const date = moment(new Date(t)).tz('America/New_York').format("YYYY-MM-DD");
          if (date !== prevDateStr) {
            numberOfDays ++;
          }
          prevDateStr = date;
        }

        const timeframes = ['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '1d'];
        for (let minuteOffset = 240 ; minuteOffset < 1200 ; minuteOffset ++) {
          sumVolPerMinuteTimeframe[minuteOffset] = {
            '1m': { cnt: 0, sum: 0 },
            '3m': { cnt: 0, sum: 0 },
            '5m': { cnt: 0, sum: 0 },
            '15m': { cnt: 0, sum: 0 },
            '30m': { cnt: 0, sum: 0 },
            '1h': { cnt: 0, sum: 0 },
            '2h': { cnt: 0, sum: 0 },
            '4h': { cnt: 0, sum: 0 },
            '1d': { cnt: 0, sum: 0 },
            '1w': null,
            '1mo': null
          }
          if (!sumVolPerMinute[minuteOffset]) {
            sumVolPerMinute[minuteOffset] = {
              cnt: 0,
              sum: 0
            }
          }
          sumVolPerMinute[minuteOffset].cnt = numberOfDays;
        }
        for (let minuteOffset = 240 ; minuteOffset < 1200 ; minuteOffset ++) {
          if (sumVolPerMinute[minuteOffset]) {
            const { cnt, sum } = sumVolPerMinute[minuteOffset];
            for (const tf of timeframes) {
              const minutesForTF = getMinutesForTimeframe(tf);
              for (let minute = minuteOffset ; minute < minuteOffset + minutesForTF && minute < 1200 ; minute ++) {
                sumVolPerMinuteTimeframe[minute][tf].cnt += cnt;
                sumVolPerMinuteTimeframe[minute][tf].sum += sum;
              }
            }
          }
        }
        for (let minuteOffset = 240 ; minuteOffset < 1200 ; minuteOffset ++) {
          this.volAvgData[minuteOffset] = {
            '1m': 0,
            '3m': 0,
            '5m': 0,
            '15m': 0,
            '30m': 0,
            '1h': 0,
            '2h': 0,
            '4h': 0,
            '1d': 0,
            '1w': null,
            '1mo': null
          }
          for (const tf of timeframes) {
            const { cnt, sum } = sumVolPerMinuteTimeframe[minuteOffset][tf];
            if (cnt) {
              this.volAvgData[minuteOffset][tf] = Number((sum / cnt).toFixed(4));
            }
          }
        }
      } catch (e) {
        console.log(this.constructor.name, 'fetchAggHistoryDetails Error:', this.symbol, e);
      }
    }
  }

  async fetchStockSplits() {
    this.splitHistory = [];
    
    try {
      const data = await getStockSplit({
        symbol: this.symbol,
        limit: 31
      })
      this.splitHistory = data;
    } catch (err) {
      console.log(this.constructor.name, 'fetchStockSplits Error:', this.symbol, err);
    }
  }

  async fetchRedisData() {
    try {
      const redisServiceClient = DI_container.get(DI_TOKENS.redisServiceClient);
      const symbolData = await redisServiceClient.getSymbolData(this.symbol);
      if (symbolData?.h) {
        this.halt = new AlpacaHalt({
          S: this.symbol,
          sc: symbolData.h.sc,
          rc: symbolData.h.rc,
          t: symbolData.h.ts
        })
      }
      if (typeof symbolData?.lha === 'number') {
        this.lastHaltAt = symbolData.lha;
      } else if (typeof symbolData?.lht === 'number') {
        // This case for old data for when "lht" was used for both lastHaltAt and TradeCount last high at for pre month data
        this.lastHaltAt = symbolData.lht;
      }
    } catch (e) {
      console.log(this.constructor.name, 'fetchRedisData Error:', e);
    }

    // Restore persisted trend so the previous timepoint's result is available immediately on startup.
    // getTrend serialises as ['15m','30m','1h','2h','4h','1d','1w','1mo','1m','5m','3m'];
    // the last three ('1m','5m','3m') are aliases for '15m', so only the first 8 are unique.
    try {
      const discoveryRedisClient = DI_container.get(DI_TOKENS.discoveryRedisClient);
      const discoveryData = await discoveryRedisClient.getSymbolData(this.symbol, 'st');
      if (Array.isArray(discoveryData?.st)) {
        const trendTimeframes = ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo'];
        discoveryData.st.forEach((val: any, idx: number) => {
          if (idx < trendTimeframes.length && Array.isArray(val) && val.length > 0) {
            this._trend[trendTimeframes[idx]] = val;
          }
        });
      }
    } catch (e) {
      console.log(this.constructor.name, 'fetchRedisData trend Error:', e);
    }
  }

  onReceiveTrade(trade: TradePrice) {
    const now = trade.timestamp;

    this.hasTradeToday = true;

    // Persist trade in lastHistory
    try {
      let shouldeOverride = false;
      if (!Array.isArray(this.lastHistory)) {
        this.lastHistory = [];
      }
      if (this.lastHistory.length) {
        const lastTimestamp = this.lastHistory[this.lastHistory.length - 1].time;
        if (now.getMinutes() == lastTimestamp.getMinutes() && now.getTime() - lastTimestamp.getTime() <= 60 * 1000) {
          shouldeOverride = true;
        }
      }
      if (shouldeOverride) {
        this.lastHistory.pop();
      }
      this.lastHistory.push({
        price: trade.price,
        time: now,
        latestHigh: null,
        latestLow: null,
        highCount: 0,
        lowCount: 0
      })
      let spliceIndex = 0;
      for (let i = 2 ; i < this.lastHistory.length ; i ++) {
        const item = this.lastHistory[i];
        if (now.getTime() - item.time.getTime() < 4 * 60 * 60 * 1000) {
          break;
        } else {
          spliceIndex = i;
        }
      }
      this.lastHistory.splice(0, spliceIndex);

      this.updatePriceDist();

      const rtStream: Stream.Transform = DI_container.get(DI_TOKENS.rtStream);
      rtStream.push(trade);
    } catch (e) {
      console.log(this.constructor.name, 'onReceiveTrade Error:', e);
    }
  }

  onReceiveTradeUnfiltered(count: number) {
    const now = new Date();

    // Process trade count handling
    try {
      // Update trade count status and History for each timeframe
      this.updateTradeCountHistory(now);

      // Increase trade count by 1 for each timeframe
      const timeframes = ['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo'];
      for (const tf of timeframes) {
        if (this.tradeCountStatus[tf]) {
          this.tradeCountStatus[tf].cnt += count;
          this.updateTradeCount(tf);
        }
      }

      // Persist trade count extra data
      this.updateTradeCountExtraData();
    } catch (e) {
      console.log(this.constructor.name, 'onReceiveTradeUnfiltered Error:', e);
    }
  }

  onReceiveAgg(agg: Aggregate) {
    try {
      // Process accumulated Volume handling
      const timeframesForAM = ['15m', '30m', '1h', '2h', '4h', '1d'];
      const timeframesForA = ['1m', '5m', '3m'];
      // const timeframes = agg.ev === 'AM' ? timeframesForAM : timeframesForA;
      const timeframes = [...timeframesForA, ...timeframesForAM];

      let now = new Date(agg.tickStartTimestamp);
      let mnow = moment(now);

      const marketOpen = moment(now).tz('America/New_York').set('hour', 4).set('minute', 0).set('second', 0).set('millisecond', 0);
      const marketClose = moment(now).tz('America/New_York').set('hour', 20).set('minute', 0).set('second', 0).set('millisecond', 0);

      if (mnow.isAfter(marketClose)) {
        mnow = moment(marketClose);
        now = new Date(mnow.unix() * 1000);
      }

      for (const tf of timeframes) {
        if (!this.volAggStatus[tf]) {
          this.volAggStatus[tf] = {
            avs: 0,
            ave: 0,
            tv: 0,
            mf: 0,
            t: marketOpen.unix() * 1000
          } as SecurityVolAggStatus
          if (tf === '1d') {
            this.volAggStatus[tf].t = getCurrentTimeframeStartingPoint('1d', null, true).getTime();
          }
        }

        const statusItem: SecurityVolAggStatus = this.volAggStatus[tf];
        const volAggHistory: Array<SecurityVolAggItem> = this.volAggHistory[tf];

        const minutesForTF = getMinutesForTimeframe(tf);
        const timeWindowStart = moment(new Date(statusItem.t));
        const timeWindowEnd = moment(timeWindowStart).add(minutesForTF, 'minute');

        while (timeWindowEnd.isBefore(mnow)) {
          let lastVolAggItem: SecurityVolAggItem;
          if (volAggHistory.length > 0) {
            lastVolAggItem = volAggHistory[0];
          }

          if (!lastVolAggItem || lastVolAggItem.t < timeWindowStart.unix() * 1000) {
            let vwap = 0;
            if (statusItem.tv) {
              vwap = Number((statusItem.mf / statusItem.tv).toFixed(4));
            }
            lastVolAggItem = {
              v: statusItem.ave - statusItem.avs,
              vw: vwap,
              t: timeWindowStart.unix() * 1000
            }
            volAggHistory.unshift(lastVolAggItem);
          }

          statusItem.avs = statusItem.ave;
          statusItem.tv = 0;
          statusItem.mf = 0;
          statusItem.t = timeWindowStart.unix() * 1000;

          timeWindowStart.add(minutesForTF, 'minute');
          timeWindowEnd.add(minutesForTF, 'minute');
        }

        statusItem.ave = agg.AV;
        statusItem.tv += agg.tickVolume;
        statusItem.mf += agg.tickVolume * agg.VWAP;
        statusItem.t = timeWindowStart.unix() * 1000;

        let vwap = 0;
        if (statusItem.tv) {
          vwap = Number((statusItem.mf / statusItem.tv).toFixed(4));
        }
        const aggItem: SecurityVolAggItem = {
          v: statusItem.ave - statusItem.avs,
          vw: vwap,
          t: timeWindowStart.unix() * 1000
        }

        if (volAggHistory.length && volAggHistory[0].t >= aggItem.t) {
          volAggHistory.shift()
        }
        volAggHistory.unshift(aggItem);
        if (tf !== '1m') {
          // Keep history for 1m timeframe for UVol calculation, for other timeframes cut it off to length 10
          volAggHistory.splice(10);
        }

        this.updateVWapDist(tf);
        this.updateVWapSlope(tf);
        this.updateMoneyFlow(tf);
      }

      this.updateMoneyFlowExtraData();
    } catch (e) {
      console.log(this.constructor.name, 'onReceiveAgg error:', e);
    }
  }

  async onReceiveLULD(luld: AlpacaLULD) {
    try {
      if (this.halt) {
        return;
      }
      const priceDist5m = await this.getPriceDistList('5m') as Array<number>;
      if (priceDist5m[0] >= 3) {
        this.luld = luld;
      }
    } catch (e) { }
  }

  async onReceiveHalt(halt: AlpacaHalt) {
    try {
      this.luld = null;
      if (halt.isResume()) {
        this.halt = null;
      }
      if (halt.isHalt()) {
        this.halt = halt;
        this.lastHaltAt = halt.timestamp.getTime();
      }
      const redisServiceClient = DI_container.get(DI_TOKENS.redisServiceClient);
      await redisServiceClient.persistHalt(halt);
    } catch (e) { }
  }

  onReceiveUVCalcResult(result: TFObject<number>) {
    for (const tf in result) {
      if (tf !== '1w' && tf !== '1mo') {
        this.uVolTF(tf, result[tf]);
      }
    }
  }

  getPriceDistList(timeframe = null) {
    const res = [];
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      res.push(this.priceDist[tf]);
    }
    if (timeframe) {
      return res[0];
    }
    return res;
  }

  updatePriceDist(timeframe = null) {
    try {
      const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];

      const now = new Date();

      for (const tf of timeframes) {
        if (tf === '1w' || tf === '1mo') {
          let priceDist = 0, dollarDist = 0;
          if (this.last1MHistory) {
            const todayStr = moment(now).tz('America/New_York').format('YYYY-MM-DD');
            let splitRatioFrom = todayStr;
            let splitRatioTo = todayStr;
            if (!this.lastHistory.length) {
              const priorDayStr = moment(new Date()).subtract(1, 'day').tz('America/New_York').format('YYYY-MM-DD');
              splitRatioTo = priorDayStr;
            }

            let priorLastPrice = null;
            if (tf === '1w') {
              const t1Wago = moment().tz('America/New_York').subtract(1, 'week').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
              for (let i = 0; i < this.last1MHistory.length; i++) {
                const item = this.last1MHistory[i];
                const t = moment(item.t);
                if (t.isAfter(t1Wago)) {
                  priorLastPrice = item.c;
                  splitRatioFrom = moment(item.t).tz('America/New_York').add(1, 'day').format('YYYY-MM-DD');
                } else {
                  break;
                }
              }
            } else {
              if (this.last1MHistory.length > 0) {
                const item = this.last1MHistory[this.last1MHistory.length - 1];
                priorLastPrice = item.c;
                splitRatioFrom = moment(item.t).tz('America/New_York').add(1, 'day').format('YYYY-MM-DD');
              }
            }

            if (priorLastPrice === null) {
              priceDist = this.priceDist['1d'][0];
              dollarDist = this.priceDist['1d'][1];
            } else {
              const splitRatio = this.getSplitRatioForRange(splitRatioFrom, splitRatioTo);
              priceDist = (this.lastTradePrice / splitRatio - priorLastPrice) / priorLastPrice * 100;
              dollarDist = this.lastTradePrice / splitRatio - priorLastPrice;
              priceDist = isNaN(priceDist) ? 0 : parseFloat(priceDist.toFixed(2));
              dollarDist = isNaN(dollarDist) ? 0 : parseFloat(dollarDist.toFixed(2));
            }
          }
          this.priceDistTF(tf, [priceDist, dollarDist]);
        } else if (tf !== '1d') {
          let priceDist = 0, dollarDist = 0;
          if (this.lastHistory.length) {
            let priorLastPrice = this.lastHistory[0].price;
            const priorTimeWindowEnd = moment(now).subtract(getMinutesForTimeframe(tf), 'minutes').set('seconds', 60);
            for (let i = 1; i < this.lastHistory.length; i++) {
              const item = this.lastHistory[i];
              const mItemTime = moment(item.time);
              if (priorTimeWindowEnd.isAfter(mItemTime)) {
                priorLastPrice = item.price;
              } else {
                break;
              }
            }
            priceDist = (this.lastTradePrice - priorLastPrice) / priorLastPrice * 100;
            dollarDist = this.lastTradePrice - priorLastPrice;
            priceDist = isNaN(priceDist) ? 0 : parseFloat(priceDist.toFixed(2));
            dollarDist = isNaN(dollarDist) ? 0 : parseFloat(dollarDist.toFixed(2));
          }
          this.priceDistTF(tf, [priceDist, dollarDist]);
        }
      }
    } catch (e) {
      console.log(this.constructor.name, 'updatePriceDist Error', e);
    }
  }

  getMomentumFieldName(timeframe: string) {
    const tfFieldMap = {
      '1m': 'm1',
      '3m': 'm3',
      '5m': 'm5',
      '15m': 'm15',
      '30m': 'm30',
      '1h': 'm60',
      '2h': 'm120',
      '4h': 'm240',
      '1d': 'm',
      '1w': 'm1w',
      '1mo': 'm1m'
    }
    return tfFieldMap[timeframe];
  }

  getMomentumList(timeframe = null) {
    if (timeframe) {
      return {
        m: this.momentum[timeframe]
      }
    }

    const totData = {};
    const timeframes = ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      totData[this.getMomentumFieldName(tf)] = this.momentum[tf];
    }

    return totData;
  }

  updateMomentum(timeframe = null) {
    try {
      const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];

      const securityDatastore = DI_container.get(DI_TOKENS.datastore);
      const now = new Date();

      for (const tf of timeframes) {
        if (tf === '1mo') {
          let m1m = 0;
          const monthlyBaseData = securityDatastore.getMonthlyBaseData();
          if (monthlyBaseData) {
            const m_security = monthlyBaseData.getSecurity(this.symbol);
            if (m_security) {
              m1m = m_security.hc - m_security.lc;
            }
          }
          this.momentumTF(tf, m1m);
        } else if (tf === '1w') {
          let m1w = 0;
          const weeklyBaseData = securityDatastore.getWeeklyBaseData()
          if (weeklyBaseData) {
            const w_security = weeklyBaseData.getSecurity(this.symbol);
            if (w_security) {
              m1w = w_security.hc - w_security.lc;
            }
          }
          this.momentumTF(tf, m1w);
        } else if (tf === '1d') {
          this.momentumTF(tf, this.highCount - this.lowCount);
        } else {
          let priorLast = null;
          const priortimeWindowEnd = moment(now).subtract(getMinutesForTimeframe(tf), 'minutes').set('seconds', 60);
          for (let i = 0; i < this.lastHistory.length; i++) {
            const item = this.lastHistory[i];
            const mItemTime = moment(item.time);
            if (priortimeWindowEnd.isAfter(mItemTime)) {
              priorLast = item;
            } else {
              break;
            }
          }
          this.momentumTF(tf, priorLast ? priorLast.highCount - priorLast.lowCount : 0);
        }
      }
    } catch (e) {
      console.log(this.constructor.name, 'updateMomentum Error:', e);
    }
  }

  getUVolFieldName(timeframe: string) {
    const tfFieldMap = {
      '1m': 'u1m',
      '3m': 'u3m',
      '5m': 'u5m',
      '15m': 'u15m',
      '30m': 'u30m',
      '1h': 'u1h',
      '2h': 'u2h',
      '4h': 'u4h',
      '1d': 'u',
      '1w': 'u1W',
      '1mo': 'u1M'
    }
    return tfFieldMap[timeframe];
  }

  getUVolList(timeframe = null) {
    if (timeframe) {
      return {
        u: this.uVol[timeframe]
      }
    }

    const totData = {};
    const timeframes = ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      totData[this.getUVolFieldName(tf)] = this.uVol[tf];
    }

    return totData;
  }

  getVWapFieldName(timeframe: string) {
    const tfFieldMap = {
      '1m': 'vw1m',
      '3m': 'vw3m',
      '5m': 'vw5m',
      '15m': 'vw15m',
      '30m': 'vw30m',
      '1h': 'vw1h',
      '2h': 'vw2h',
      '4h': 'vw4h',
      '1d': 'vw',
      '1w': 'vw1W',
      '1mo': 'vw1M'
    }
    return tfFieldMap[timeframe];
  }

  getVWapList(timeframe = null) {
    if (timeframe) {
      return {
        vw: this.VWAP_DIST[timeframe]
      }
    }

    const totData = {};
    const timeframes = ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      totData[this.getVWapFieldName(tf)] = this.VWAP_DIST[tf];
    }

    return totData;
  }

  updateVWapDist(timeframe = null) {
    if (!this.VWAP || !this.VWAP_DIST) {
      return;
    }
    try {
      const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
      for (const tf of timeframes) {
        if (tf === '1mo') {
          const vw1M = [...(this.vw1MHistory || [])]
          if (this.VWAP["1d"] > 0) {
            vw1M.push(this.VWAP["1d"])
          }
          const vw1MOAvg = vw1M.length > 0 ? vw1M.reduce((total, num) => total + num, 0) / vw1M.length : 0;
          this.VWAP_DISTTF(tf, parseFloat((vw1MOAvg ? (this.lastTradePrice - vw1MOAvg) / vw1MOAvg * 100 : 0).toFixed(2)));
        } else if (tf === '1w') {
          const vw1W = [...(this.vw1WHistory || [])]
          if (this.VWAP["1d"] > 0) {
            vw1W.push(this.VWAP["1d"])
          }
          const vw1WAvg = vw1W.length > 0 ? vw1W.reduce((total, num) => total + num, 0) / vw1W.length : 0;
          this.VWAP_DISTTF(tf, parseFloat((vw1WAvg ? (this.lastTradePrice - vw1WAvg) / vw1WAvg * 100 : 0).toFixed(2)));
        } else {
          const vwAvg = this.volAggHistory[tf].length ? this.volAggHistory[tf][0].vw : 0;
          this.VWAP_DISTTF(tf, parseFloat((vwAvg ? (this.lastTradePrice - vwAvg) / vwAvg * 100 : 0).toFixed(2)));
        }
      }
    } catch (e) {
      console.log(this.constructor.name, 'updateVWapDist error:', e);
    }
  }

  getVWapSlopeList(timeframe = null) {
    const res = [];
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      res.push(this.VWAP_SLOPE[tf]);
    }
    if (timeframe) {
      return res[0];
    }
    return res;
  }
  updateVWapSlope(timeframe = null) {
    try {
      const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
      for (const tf of timeframes) {
        let vwapSlope;
        let prevVwapSlope;
        if (tf === '1mo') {
          if (!this.VWAP["1d"]) {
            vwapSlope = 0;
          } else {
            let dvw;
            if (this.vw1MHistory.length) {
              dvw = this.VWAP["1d"] - this.vw1MHistory[this.vw1MHistory.length - 1];
            } else {
              dvw = 0;
            }
            vwapSlope = getVwapSlope(tf, this.vw1MHistory.length + 1, dvw);
          }
          if (!this.vw1MHistory.length) {
            prevVwapSlope = 0;
          } else {
            let dvw;
            if (this.vw2MValue !== null) {
              dvw = this.vw1MHistory[this.vw1MHistory.length - 1] - this.vw2MValue;
            } else {
              dvw = 0;
            }
            prevVwapSlope = getVwapSlope(tf, 22, dvw);
          }
        } else if (tf === '1w') {
          if (!this.VWAP["1d"]) {
            vwapSlope = 0;
          } else {
            let dvw;
            if (this.vw1WHistory.length) {
              dvw = this.VWAP["1d"] - this.vw1WHistory[this.vw1WHistory.length - 1];
            } else {
              dvw = 0;
            }
            vwapSlope = getVwapSlope(tf, this.vw1WHistory.length + 1, dvw);
          }
          if (!this.vw1WHistory.length) {
            prevVwapSlope = 0;
          } else {
            let dvw;
            if (this.vw2WValue !== null) {
              dvw = this.vw1WHistory[this.vw1WHistory.length - 1] - this.vw2WValue;
            } else {
              dvw = 0;
            }
            prevVwapSlope = getVwapSlope(tf, 5, dvw);
          }
        } else if (tf === '1m' || tf === '5m' || tf === '3m') {
          if (this.volAggHistory[tf].length < 2) {
            vwapSlope = 0;
          } else {
            const dt = Math.floor((new Date().getTime() - this.volAggHistory[tf][0].t) / 1000);
            const dvw = this.volAggHistory[tf][0].vw - this.volAggHistory[tf][1].vw;
            vwapSlope = getVwapSlope(tf, dt, dvw);
          }
          if (this.volAggHistory[tf].length < 3) {
            prevVwapSlope = 0;
          } else {
            const dt = getMinutesForTimeframe(tf) * 60;
            const dvw = this.volAggHistory[tf][1].vw - this.volAggHistory[tf][2].vw;
            prevVwapSlope = getVwapSlope(tf, dt, dvw);
          }
        } else {
          if (!this.volAggHistory[tf].length) {
            vwapSlope = 0;
            prevVwapSlope = 0;
          } else {
            const currentVW = this.volAggHistory[tf][0].vw;
            // Get 2 previous vwap data
            let prevVW = null;
            let prev2VW = null;
            let lastTS = this.volAggHistory[tf][0].t;
            const arr = this.volAggHistory[tf].concat(this.aggHistory[tf] || []);
            for (let i = 1 ; i < arr.length ; i ++) {
              if (arr[i].t < lastTS) {
                if (prevVW === null) {
                  prevVW = arr[i].vw;
                } else if (prev2VW === null) {
                  prev2VW = arr[i].vw;
                  break;
                } else {
                  break;
                }
                lastTS = arr[i].t;
              }
            }
            if (prevVW === null) {
              prevVW = 0;
            }
            if (prev2VW === null) {
              prev2VW = 0;
            }
            const dt = Math.floor((new Date().getTime() - this.volAggHistory[tf][0].t) / 1000);
            const dtPrev = getMinutesForTimeframe(tf) * 60;
            vwapSlope = getVwapSlope(tf, dt, currentVW - prevVW);
            prevVwapSlope = getVwapSlope(tf, dtPrev, prevVW - prev2VW);
          }
        }

        let distPercent = (vwapSlope - prevVwapSlope) / 20 * 100;
        distPercent = parseFloat(distPercent.toFixed(2));
        this.VWAP_SLOPETF(tf, [vwapSlope, distPercent]);
      }
    } catch (e) {
      console.log(this.constructor.name, 'updateVWapSlope error:', e);
    }
  }

  getSqueeze(timeframe = null) {
    const res = [];
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      const tfTransformed = ['1m', '5m', '3m'].includes(tf) ? '15m' : tf;
      res.push(this.squeeze[tfTransformed]);
    }
    if (timeframe) {
      return res[0];
    }
    return res;
  }

  getATR(timeframe = null) {
    const res = [];
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      res.push(this.atrDist[tf]);
    }
    if (timeframe) {
      return res[0];
    }
    return res;
  }

  getATRForTimeframe(tf) {
    const timeframes = ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo'];
    if (!timeframes.includes(tf)) {
      return 0;
    }

    let res = 0;

    const atr = this.atr[tf];
    const lastPrice = this.lastTradePrice;
    if (!isNaN(atr) && lastPrice) {
      const atrP = atr * 100 / lastPrice;
      res = Number(atrP.toFixed(2))
    }

    return res;
  }

  updateATRDist(timeframe = null) {
    if (!this.atr || !this.atrDist) {
      return;
    }
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      const tfTransformed = ['1m', '5m', '3m'].includes(tf) ? '15m' : tf;
      this.atrDistTF(tf, this.getATRForTimeframe(tfTransformed));
    }
  }

  getTrend(timeframe = null) {
    const res = [];
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      const tfTransformed = ['1m', '5m', '3m'].includes(tf) ? '15m' : tf;
      res.push(this.trend[tfTransformed]);
    }
    if (timeframe) {
      return res[0];
    }
    return res;
  }

  updateMoneyFlow(timeframe = null) {
    try {
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      const data: Array<SecurityVolAggItem> = this.getMoneyFlowHistoryData(tf);
      let itemRV = [];
      let itemMF = [];
      try {
        if (data && Array.isArray(data) && data.length > 0) {
          if (tf === '1d') {
            const now = moment(new Date());
            const premarketOpen = moment().tz('America/New_York').set('hour', 4).set('minute', 0).set('second', 0).set('millisecond', 0);
            if (!now.isBefore(premarketOpen)) {
              const t = moment(new Date()).tz('America/New_York').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0).unix() * 1000;
              const firstItem = {
                v: this.AV,
                vw: this.VWAP["1d"],
                t
              }
              const todayStr = moment(new Date()).tz('America/New_York').format('YYYY-MM-DD');
              const firstItemDateStr = moment(new Date(data[0].t)).tz('America/New_York').format('YYYY-MM-DD');
              if (todayStr === firstItemDateStr) {
                data[0] = firstItem;
              } else {
                data.unshift(firstItem);
              }
            }
          }
          let valRV = data[0].v;
          let valMF = data[0].v * data[0].vw;
          itemRV.push(Number(valRV.toFixed(0)));
          itemMF.push(Number(valMF.toFixed(0)));
          if (data.length > 1) {
            let prev_valRV = data[1].v;
            let prev_valMF = data[1].v * data[1].vw;
            let distRV: any = '-';
            let distMF: any = '-';
            if (!prev_valRV) {
              distRV = !valRV ? 0 : 'Inf';
            } else {
              distRV = Number(((valRV - prev_valRV) / prev_valRV * 100).toFixed(2));
            }
            if (!prev_valMF) {
              distMF = !valMF ? 0 : 'Inf';
            } else {
              distMF = Number(((valMF - prev_valMF) / prev_valMF * 100).toFixed(2));
            }
            itemRV.push(distRV);
            itemMF.push(distMF);
          }
        }
      } catch (err) {
        console.log('Security MoneyflowData', err);
        itemRV = [];
        itemMF = [];
      }
      this.moneyFlowTF(tf, itemMF);
      this.realVolTF(tf, itemRV);
    }
    } catch (err) {
      console.log(this.constructor.name, 'updateMoneyFlow Error:', err);
    }
  }

  getMoneyFlow(timeframe = null, realVol = false) {
    const res = [];
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      res.push(realVol ? this.realVol[tf] : this.moneyFlow[tf]);
    }
    if (timeframe) {
      return res[0];
    }
    return res;
  }

  updateMoneyFlowExtraData() {
    const moneyFlowData = this.getMoneyFlowExtraData();
    const realVolumeData = this.getMoneyFlowExtraData(null, true);
    this.updateRedisStore('mfh', moneyFlowData);
    this.updateRedisStore('rvh', realVolumeData);
  }

  getMoneyFlowExtraData(timeframe = null, realVol = false) {
    const res = {};
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      const data: Array<SecurityVolAggItem> = this.getMoneyFlowHistoryData(tf);
      try {
        res[tf] = data.map(item => {
          let val = item.v;
          if (!realVol) {
            val *= item.vw;
          }
          return {
            val: Number(val.toFixed(0)),
            t: item.t
          }
        })
        if (tf === '1d') {
          const now = moment(new Date());
          const premarketOpen = moment().tz('America/New_York').set('hour', 4).set('minute', 0).set('second', 0).set('millisecond', 0);
          if (!now.isBefore(premarketOpen)) {
            let val = this.AV;
            if (!realVol) {
              val *= this.VWAP["1d"];
            }
            const t = moment(new Date()).tz('America/New_York').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0).unix() * 1000;
            const item = {
              val, t
            }
            const todayStr = moment(new Date()).tz('America/New_York').format('YYYY-MM-DD');
            const firstItemDateStr = moment(new Date(res[tf][0].t)).tz('America/New_York').format('YYYY-MM-DD');
            if (todayStr === firstItemDateStr) {
              res[tf][0] = item;
            } else {
              res[tf].unshift(item);
            }
          }
        }
      } catch (err) {
        console.log('Security MoneyflowExtraData', err);
        res[tf] = [];
      }
    }
    if (timeframe) {
      return res[timeframe];
    }
    return res;
  }

  getMoneyFlowHistoryData(tf): Array<SecurityVolAggItem> {
    const timeframes = ['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo'];
    const tfMinutes = {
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
    if (!timeframes.includes(tf)) {
      return [];
    }
    if (tf === '1d' || tf === '1w' || tf === '1mo') {
      return this.aggHistory[tf] || [];
    }

    const volAggHistory: Array<SecurityVolAggItem> = this.volAggHistory[tf];

    if (!Array.isArray(volAggHistory) || volAggHistory.length === 0) {
      return this.aggHistory[tf] || [];
    }

    const volAggHistoryGap: Array<SecurityVolAggItem> = [];

    let now = new Date();
    let mnow = moment(now);

    const marketClose = moment(new Date(volAggHistory[0].t)).tz('America/New_York').set('hour', 20).set('minute', 0).set('second', 0).set('millisecond', 0);

    if (mnow.isAfter(marketClose)) {
      mnow = moment(marketClose);
      now = new Date(mnow.unix() * 1000);
    }

    const timeWindowStart = moment(new Date(volAggHistory[0].t)).add(tfMinutes[tf], 'minute');

    while (timeWindowStart.isBefore(mnow)) {
      volAggHistoryGap.unshift({
        v: 0,
        vw: 0,
        t: timeWindowStart.unix() * 1000
      })
      timeWindowStart.add(tfMinutes[tf], 'minute');
    }

    const res: Array<SecurityVolAggItem> = [
      ...volAggHistoryGap,
      ...volAggHistory
    ];
    res.splice(10);

    let pt = 0;
    while (res.length < 10) {
      const lastItem = res[res.length - 1]
      while (pt < this.aggHistory[tf].length && this.aggHistory[tf][pt].t >= lastItem.t) {
        pt ++;
      }
      if (!this.aggHistory[tf][pt]) {
        break;
      }
      res.push(this.aggHistory[tf][pt])
      pt ++;
    }

    return res;
  }

  updateTradeCount(timeframe = null) {
    try {
    const now = new Date();
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      let count = 0;
      let dist: any = 0;
      if (this.tradeCountStatus[tf]) {
        // Get trade count value
        let isCurrentValueValid = false;
        if (tf === '1w' || tf === '1mo') {
          // If it's 1 week or 1 month, we don't need to check the timestamp of this status count value. It's always valid.
          count = this.tradeCountStatus[tf].cnt;
          isCurrentValueValid = true;
        } else {
          // If it's under 1 day timeframe, then the status count value is value only when the timestamp of the value matches current timeframe window starting point.
          // If it doesn't match, then it means there were no trades during current timeframe window, so result should be 0.
          const timeframeWindowStartingPoint = getCurrentTimeframeStartingPoint(tf, null, true, now);
          if (this.tradeCountStatus[tf].t == timeframeWindowStartingPoint.getTime()) {
            count = this.tradeCountStatus[tf].cnt;
            isCurrentValueValid = true;
          }
        }

        // Calculate the percentage change
        let prevValue = 0;
        if (isCurrentValueValid) {
          let history = null;
          if (tf === '1m' || tf === '3m' || tf === '5m') {
            history = this.tradeCountHistory[tf];
          } else {
            history = (this.aggHistory[tf] || []).map((item: SecurityAggItem) => ({
              cnt: item.n,
              t: item.t
            }));
          }

          if (Array.isArray(history) && history.length) {
            if (history[0].t < this.tradeCountStatus[tf].t) {
              prevValue = history[0].cnt;
            } else {
              if (history.length > 1) {
                prevValue = history[1].cnt;
              }
            }
          }
        }

        if (!prevValue) {
          dist = count ? 'Inf' : 0;
        } else {
          dist = (count - prevValue) * 100 / prevValue;
          dist = parseFloat(dist.toFixed(2));
        }
      }
      this.tradeCountTF(timeframe, [count, dist])
    }
    } catch (err) {
      console.log(this.constructor.name, 'updateTradeCount Error', err);
    }
  }

  getTradeCount(timeframe = null) {
    const res = [];
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];
    for (const tf of timeframes) {
      res.push(this.tradeCount[tf]);
    }
    if (timeframe) {
      return res[0];
    }
    return res;
  }

  updateTradeCountExtraData() {
    const data = this.getTradeCountExtraData();
    this.updateRedisStore('tch', data);
  }

  getTradeCountExtraData(timeframe = null): TFObject<Array<SecurityTradeCountStatus>> | Array<SecurityTradeCountStatus> {
    const res: TFObject<Array<SecurityTradeCountStatus>> = {
      '1m': [],
      '3m': [],
      '5m': [],
      '15m': [],
      '30m': [],
      '1h': [],
      '2h': [],
      '4h': [],
      '1d': [],
      '1w': [],
      '1mo': []
    };

    const now = new Date();
    const timeframes = timeframe ? [timeframe] : ['15m', '30m', '1h', '2h', '4h', '1d', '1w', '1mo', '1m', '5m', '3m'];

    this.updateTradeCountHistory(now);

    for (const tf of timeframes) {
      if (tf === '1m' || tf === '5m' || tf === '3m') {
        // For 1 min and 5 min timeframes, count status history is stored in tradeCountHistory so we use it along with tradeCountStatus.
        if (Array.isArray(this.tradeCountHistory[tf])) {
          res[tf] = this.tradeCountHistory[tf];
        } else {
          res[tf] = [];
        }
        // Use tradeCountStatus value as it's of the latest timeframe window and it's not included in tradeCountHistory
        if (!res[tf].length || res[tf][0].t < this.tradeCountStatus[tf].t) {
          res[tf] = [
            this.tradeCountStatus[tf],
            ...res[tf]
          ];
        }
        res[tf].slice(10);
      } else {
        // For the timeframes other than 1 min and 5min, we use aggHistory and tradeCountStatus
        if (Array.isArray(this.aggHistory[tf])) {
          res[tf] = this.aggHistory[tf].map((item: SecurityAggItem) => ({
            cnt: item.n,
            t: item.t
          } as SecurityTradeCountStatus));
        } else {
          res[tf] = [];
        }
        // Use tradeCountStatus value as it's of the latest timeframe window
        if (!res[tf].length || res[tf][0].t < this.tradeCountStatus[tf].t) {
          res[tf].unshift(this.tradeCountStatus[tf]);
        } else {
          res[tf][0] = this.tradeCountStatus[tf];
        }
        res[tf].slice(10);
      }
    }
    if (timeframe) {
      return res[timeframe];
    }
    return res;
  }

  updateTradeCountHistory(now: Date) {
    // Calculate daily trade count for each timeframe
    const timeframes = ['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '1d'];
    const tfMinutes = {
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
    for (const tf of timeframes) {
      const timeframeWindowStartingPoint = getCurrentTimeframeStartingPoint(tf, null, true, now);
      // Initialize if the status value is not set
      if (!this.tradeCountStatus[tf]) {
        this.tradeCountStatus[tf] = {
          cnt: 0,
          t: timeframeWindowStartingPoint.getTime()
        } as SecurityTradeCountStatus;
      }
      // If the timestamp of status value is less than current timeframe window starting point, it means a new timeframe window has started.
      // It means current status value is for old timeframe window and it needs to be persisted if it's 1, 3, or 5 minute timeframe, or just ignore otherwise.
      if (this.tradeCountStatus[tf].t < timeframeWindowStartingPoint.getTime()) {
        if (tf === '1m' || tf === '5m' || tf === '3m') {
          // Persist current status value and fill the time gap with 0.
          if (!Array.isArray(this.tradeCountHistory[tf])) {
            this.tradeCountHistory[tf] = [];
          }
          const timeWindowStart = moment(new Date(this.tradeCountStatus[tf].t));
          while (timeWindowStart.isBefore(timeframeWindowStartingPoint)) {
            this.tradeCountHistory[tf].unshift(this.tradeCountStatus[tf]);
            timeWindowStart.add(tfMinutes[tf], 'minute');
            this.tradeCountStatus[tf] = {
              cnt: 0,
              t: timeWindowStart.unix() * 1000
            } as SecurityTradeCountStatus;
          }
          this.tradeCountHistory[tf].splice(10);
        } else {
          this.tradeCountStatus[tf] = {
            cnt: 0,
            t: timeframeWindowStartingPoint.getTime()
          } as SecurityTradeCountStatus;
        }
      }
    }

    if (!this.tradeCountStatus['1w']) {
      const timeframeWindowStart1W = moment().tz('America/New_York').set('day', 0).set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      this.tradeCountStatus['1w'] = {
        cnt: 0,
        t: timeframeWindowStart1W.unix() * 1000
      } as SecurityTradeCountStatus;
    }
    if (!this.tradeCountStatus['1mo']) {
      const timeframeWindowStart1M = moment().tz('America/New_York').set('date', 1).set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
      this.tradeCountStatus['1mo'] = {
        cnt: 0,
        t: timeframeWindowStart1M.unix() * 1000
      } as SecurityTradeCountStatus;
    }
  }

  // For example: In a 2-for-1 split, split_from would be 1.
  //              In a 2-for-1 split, split_to would be 2.
  //              2-for-1 would make price from $100 to $50
  //              1-for-2 would make price from $100 to 200
  getSplitRatioToday() {
    let ratio = 1;
    const todayStr = moment(new Date()).tz('America/New_York').format('YYYY-MM-DD');
    for (const item of (this.splitHistory || [])) {
      const { execution_date, split_from, split_to } = item;
      if (execution_date === todayStr) {
        ratio = split_from / split_to;
        break;
      }
    }
    return ratio;
  }

  getSplitRatioForRange(fromDate, toDate) {
    let ratio = 1;
    for (const item of (this.splitHistory || [])) {
      const { execution_date, split_from, split_to } = item;
      if (execution_date >= fromDate && execution_date <= toDate) {
        ratio *= split_from / split_to;
      }
    }
    return ratio;
  }

  updateIsTrending() {
    try {
      if (
        this.lastTrendingAt != null &&
        Date.now() - this.lastTrendingAt.valueOf() <
          config.get("trendingStatusCacheTime")
      ) {
        this.isTrending = true;
      } else {
        this.isTrending = false;
      }
    } catch (e) {
      console.log(this.constructor.name, 'updateIsTrending error:', e);
    }
  }

  performScheduledUpdate() {
    this.updateIsTrending();

    // TOOD: call below methods only when necessary
    this.updatePriceDist();
    this.updateMomentum();
    this.updateMoneyFlow();
    this.updateMoneyFlowExtraData();
    this.updateTradeCount();
    this.updateTradeCountExtraData();
  }
}

type SecurityVolAggStatus = {
  avs: number,  // latest accumulated volume in the previous timeframe window
  ave: number,  // latest accumulated volume in the current timeframe window
  tv: number,   // total sum of volume for a single timeframe window
  mf: number    // total sum of volume * price for a single timeframe window,
  t: number     // beginning timestamp of timeframe window
}

type SecurityTradeCountStatus = {
  cnt: number;  // total number of trades during current timeframe window
  t: number;    // beginning timestamp of timeframe window
}

export = Security;
