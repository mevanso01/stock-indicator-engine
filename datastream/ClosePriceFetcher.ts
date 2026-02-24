import { getPreviousClose } from '../services/Api'
import SecurityDatastore = require('../app-worker/SecurityDatastore');
import Security = require('../types/Security');

class ClosePriceFetcher {
    _securityDatastore: SecurityDatastore;

    constructor(securityDatastore: SecurityDatastore) {
        this._securityDatastore = securityDatastore
    }

    minOffset(timestamp) { // by milli seconds
        return timestamp / 1000 / 30 % (24 * 60) // offset from 00:00 by minute
    }

    formatDate(date) {
        const d = new Date(date);
        const year = d.getFullYear();
        let month = '' + (d.getMonth() + 1);
        let day = '' + d.getDate();

        if (month.length < 2)
            month = '0' + month;
        if (day.length < 2)
            day = '0' + day;

        return [year, month, day].join('-');
    }

    async fetchAll() {
        console.info('ClosePriceFetcher.all - triggered')
        const symbols = []
        this._securityDatastore.forEach((security: Security) => {
            symbols.push(security.symbol)
        })

        const STEP = 100

        const groups = []
        let group = []
        let index = 0

        symbols.forEach(symbol => {
            if (index === STEP) {
                groups.push(group)
                group = []
                index = 0
            }
            group.push(symbol)
            index = index + 1
        });
        if (group.length > 0) groups.push(group);

        for (let i = 0; i < groups.length; i++) {
            const promises = groups[i].map((symbol) => (this.single(symbol)))
            await Promise.all(promises)
        }
        console.info('ClosePriceFetcher.all - completed! ')
    }

    async single(symbol) {
        const data = await getPreviousClose(symbol)
        // console.info('getPreviousClose - ', symbol, data)
        const security = this._securityDatastore.getSecurity(symbol)
        security.priorDayLast = data.c
        if (!security.lastTradePrice) {
            security.lastTradePrice = security.priorDayLast;
        }
        this._securityDatastore.setSecurity(security)
    }
}

export = ClosePriceFetcher;
