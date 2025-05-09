import Stream = require('stream')
import moment = require('moment-timezone');
import { getSnapshotBars, getSnapshotTickers } from '../services/Api';
import SecurityDatastore = require('../app-worker/SecurityDatastore');
import Security = require('../types/Security');
import SnapShotFetcher = require('../app-worker/SnapShotFetcher');
import { getMinuteOffsetESTBased } from '../utils/Helper';
import { SecurityVolAggItem } from '../types/SecurityVolAggItem';
import { TFObject } from '../types/TFObject';

class UVCalculator extends Stream.Transform {
    _securityDatastore: SecurityDatastore;
    _snapShotFetcher: SnapShotFetcher;

    frequency: number;

    constructor(securityDatastore: SecurityDatastore, snapShotFetcher: SnapShotFetcher, config) {
        super({ objectMode: true });
        this._securityDatastore = securityDatastore
        this._snapShotFetcher = snapShotFetcher
        this.frequency = config.get("uvFetchFrequency")
    }

    // eslint-disable-next-line @typescript-eslint/ban-types
    _flush(done: Function) {
        done();
    }

    formatDate(timestamp) {
        return moment(timestamp).tz('America/New_York').format('YYYY-MM-DD');
    }

    async allWeekMonthly() {
        const STEP = 100

        const groups = []
        let group = []
        let index = 0

        this._securityDatastore.forEach(security => {
            if (index === STEP) {
                groups.push(group)
                group = []
                index = 0
            }
            group.push(security)
            index = index + 1
        });
        if (group.length > 0) groups.push(group);

        for (let i = 0; i < groups.length; i++) {
            const promises = groups[i].map((security) => (this.singleWeekMonthly(security)))
            await Promise.all(promises)
        }
    }

    async singleWeekMonthly(security: Security) {
        const { symbol } = security    // Symbol, volume of last 1 minute

        try {
            // Get last 6 months
            const tickers1MToday = [];
            const tickers1WToday = [];
            const tickers1M = [];
            const tickers1W = [];
            const t1Mago = moment().tz('America/New_York').subtract(1, 'month').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
            const t1Wago = moment().tz('America/New_York').subtract(1, 'week').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);
            const t6Wago = moment().tz('America/New_York').subtract(6, 'week').set('hour', 0).set('minute', 0).set('second', 0).set('millisecond', 0);

            if (!security.v6MHistory) {
                await security.fetchAggHistoryDetails();
            }

            const tickers1 = security.v6MHistory;

            for (let i = 0 ; i < tickers1.length ; i ++) {
                const ticker = tickers1[i]
                const t = moment(ticker.t);

                if (t.isAfter(t1Mago))  tickers1MToday.push(ticker.v);
                else                    tickers1M.push(ticker.v);

                if (t.isAfter(t1Wago))  tickers1WToday.push(ticker.v);
                else if (t.isAfter(t6Wago))    tickers1W.push(ticker.v);
            }

            // Get average
            const avg1M = tickers1M.reduce((total, num) => total + num, 0) / tickers1M.length;
            const avg1W = tickers1W.reduce((total, num) => total + num, 0) / tickers1W.length;
            const avg1MToday = tickers1MToday.reduce((total, num) => total + num, 0) / tickers1MToday.length;
            const avg1WToday = tickers1WToday.reduce((total, num) => total + num, 0) / tickers1WToday.length;

            security.uVolTF('1w', Math.floor((avg1WToday - avg1W) / avg1W * 100 * 100) / 100);
            security.uVolTF('1mo', Math.floor((avg1MToday - avg1M) / avg1M * 100 * 100) / 100);
            this._securityDatastore.setSecurity(security)

            // console.info(symbol, ' week/monthly uv calced', security.UV1W, security.UV1M)
        } catch (e) {
            console.info('Failed to calculate week/monthly UV for symbol:', symbol)
        }
    }

    async all() {
        const tickers = await getSnapshotTickers()

        const STEP = 100

        const groups = []
        let group = []
        let index = 0

        tickers.forEach(ticker => {
            if (index === STEP) {
                groups.push(group)
                group = []
                index = 0
            }
            group.push(ticker)
            index = index + 1
        });
        if (group.length > 0) groups.push(group);

        for (let i = 0; i < groups.length; i++) {
            const promises = groups[i].map((ticker) => (this.single(ticker)))
            await Promise.all(promises)
        }
    }

    async single(currentTicker, aggs = null) {
        const { ticker: symbol/*, min: {v: lastMinV} */} = currentTicker    // Symbol, volume of last 1 minute

        try {
            const start_time = Date.now()

            let tickers = aggs;
            if (!aggs) {
                // Last 30 days
                const from_date = moment(start_time).tz('America/New_York').subtract(30, 'day').format('YYYY-MM-DD')    // 30 days before
                const to_date = moment(start_time).tz('America/New_York').format('YYYY-MM-DD')                          // current day

                tickers = await getSnapshotBars({
                    symbol,
                    from_date,
                    to_date,
                    interval: 'minute',
                    multipler: 15,
                    sort: 'desc'
                })
            }

            const timestamp = currentTicker.updated / 1000000
            const currentMin = getMinuteOffsetESTBased(timestamp);
            // currentMin -= currentMin % 15;

            const tickers15mToday = [];
            const tickers30mToday = [];
            const tickers1hToday = [];
            const tickers2hToday = [];
            const tickers4hToday = [];
            const tickers1dToday = [];
            const tickers15m = [];
            const tickers30m = [];
            const tickers1h = [];
            const tickers2h = [];
            const tickers4h = [];
            const tickers1d = [];

            const today = this.formatDate(start_time);

            for (let i = 0; i < tickers.length; i++) {
                const ticker = tickers[i]
                const min = getMinuteOffsetESTBased(ticker.t);
                const date = this.formatDate(ticker.t);
                if (currentMin - min >= 0) {
                    if (date === today) {
                        tickers1dToday.push(ticker.v);
                        if (currentMin - min <= 15) {
                            tickers15mToday.push(ticker.v);
                        }
                        if (currentMin - min <= 30) {
                            tickers30mToday.push(ticker.v);
                        }
                        if (currentMin - min <= 60) {
                            tickers1hToday.push(ticker.v);
                        }
                        if (currentMin - min <= 60 * 2) {
                            tickers2hToday.push(ticker.v);
                        }
                        if (currentMin - min <= 60 * 4) {
                            tickers4hToday.push(ticker.v);
                        }
                    } else {
                        tickers1d.push(ticker.v);
                        if (currentMin - min <= 15) {
                            tickers15m.push(ticker.v);
                        }
                        if (currentMin - min <= 30) {
                            tickers30m.push(ticker.v);
                        }
                        if (currentMin - min <= 60) {
                            tickers1h.push(ticker.v);
                        }
                        if (currentMin - min <= 60 * 2) {
                            tickers2h.push(ticker.v);
                        }
                        if (currentMin - min <= 60 * 4) {
                            tickers4h.push(ticker.v);
                        }
                    }
                }
            }

            // Get average by 15 minute
            const avg1d = tickers1d.reduce((total, num) => total + num, 0) / tickers1d.length;
            const avg15m = tickers15m.reduce((total, num) => total + num, 0) / tickers15m.length;
            const avg30m = tickers30m.reduce((total, num) => total + num, 0) / tickers30m.length;
            const avg1h = tickers1h.reduce((total, num) => total + num, 0) / tickers1h.length;
            const avg2h = tickers2h.reduce((total, num) => total + num, 0) / tickers2h.length;
            const avg4h = tickers4h.reduce((total, num) => total + num, 0) / tickers4h.length;
            const avg1dToday = tickers1dToday.reduce((total, num) => total + num, 0) / tickers1dToday.length;
            const avg15mToday = tickers15mToday.reduce((total, num) => total + num, 0) / tickers15mToday.length;
            const avg30mToday = tickers30mToday.reduce((total, num) => total + num, 0) / tickers30mToday.length;
            const avg1hToday = tickers1hToday.reduce((total, num) => total + num, 0) / tickers1hToday.length;
            const avg2hToday = tickers2hToday.reduce((total, num) => total + num, 0) / tickers2hToday.length;
            const avg4hToday = tickers4hToday.reduce((total, num) => total + num, 0) / tickers4hToday.length;

            // Cut 2 numbers under digit
            const uv = Math.floor((avg1dToday - avg1d) / avg1d * 100 * 100) / 100
            const security = this._securityDatastore.getSecurity(symbol)
            // const uvSignal = new UV(symbol, security.UV, uv)

            // this.push(uvSignal)

            security.uVolTF('1d', uv);
            security.uVolTF('15m', Math.floor((avg15mToday - avg15m) / avg15m * 100 * 100) / 100);
            security.uVolTF('30m', Math.floor((avg30mToday - avg30m) / avg30m * 100 * 100) / 100);
            security.uVolTF('1h', Math.floor((avg1hToday - avg1h) / avg1h * 100 * 100) / 100);
            security.uVolTF('2h', Math.floor((avg2hToday - avg2h) / avg2h * 100 * 100) / 100);
            security.uVolTF('4h', Math.floor((avg4hToday - avg4h) / avg4h * 100 * 100) / 100);
            this._securityDatastore.setSecurity(security)

            // console.info(symbol, ' .UV took:', (Date.now() - start_time) / 1000, ' seconds, UV = ', uv)
        } catch (e) {
            console.info('Failed to calculate UV for symbol:', symbol)
        }
    }

    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    async fetchOne(symbol, tickerBaseData, timeframe, aggs, invokeCnt) {
        if (timeframe.val !== '15m') {
            return;
        }

        // No need to calculate week, month UV everytime
        // as long as the v6MHistory data is fetched on server init & dailyReset, and the week & month UV values are calculated at that afterwards
        // eslint-disable-next-line no-constant-condition
        if (false) {
            try {
                const security = this._securityDatastore.getSecurity(symbol);
                if (security) {
                    await this.singleWeekMonthly(security);
                }
            } catch (err) {
                console.log('UV Calc WeekMonthly error', symbol)
            }
        }

        try {
            await this.single(tickerBaseData, aggs);
        } catch (err) {
            // console.log('UV Calc fetchOne error', symbol)
        }
    }

    init () {
        this._snapShotFetcher?.subscribe(this.fetchOne.bind(this))
    }

    static calc(volAggHistory: Array<SecurityVolAggItem>, volAvgData: TFObject<number>, timestamp: Date): TFObject<number> {
        try {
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
            const sumVolPerTimeframe: TFObject<{
                cnt: number;
                sum: number;
            }> = {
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
            };
            const avgVolPerTimeframe: TFObject<number> = {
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
            };
            const now = moment(timestamp);
            for (const tf of timeframes) {
                for (let i = 0 ; i < volAggHistory.length ; i ++) {
                    const { v, t } = volAggHistory[i];
                    const tfWindowStart = moment(new Date(t));
                    const tfWindowEnd = moment(new Date(t + tfMinutes[tf] * 60 * 1000));
                    if (now.isBetween(tfWindowStart, tfWindowEnd)) {
                        sumVolPerTimeframe[tf].cnt ++;
                        sumVolPerTimeframe[tf].sum += v;
                    } else {
                        break;
                    }
                }
            }
            for (const tf of timeframes) {
              const { cnt, sum } = sumVolPerTimeframe[tf];
              if (cnt) {
                avgVolPerTimeframe[tf] = Number((sum / cnt).toFixed(4));
              }
            }

            const result: TFObject<number> = {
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
            for (const tf of timeframes) {
              if (!volAvgData?.[tf]) {
                if (avgVolPerTimeframe[tf]) {
                    result[tf] = 'Inf';
                } else {
                    result[tf] = 0;
                }
              } else {
                result[tf] = Math.floor((avgVolPerTimeframe[tf] - volAvgData[tf]) / volAvgData[tf] * 100 * 100) / 100;
                result[tf] = Number(result[tf].toFixed(2));
              }
            }

            return result;
        } catch (e) {
            console.info('Security:calculateUV', e);
            return null;
        }
    }

    // schedule() {
    //     setInterval(() => {
    //         this._securityDatastore.forEach((security: Security) => {
    //             security.calculateUV();
    //         });
    //     }, 60 * 1000);
    // }

    // schedule() {
    //     console.info("UVCalculator: frequency", this.frequency);
    //     return setInterval(async () => {
    //         console.info("UVCalculator: triggered");
    //         await this.allWeekMonthly();
    //         this.all()
    //     }, this.frequency)
    // }
}

export = UVCalculator;