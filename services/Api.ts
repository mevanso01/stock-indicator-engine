import fetch from 'node-fetch';

import createHttpAgent from '../utils/HttpAgent';
import { polygonRestHeaders, polygonRestUrl } from '../utils/PolygonRest';

const POLYGON_API_KEY = process.env.POLYGON_API_KEY;

const agent = createHttpAgent();

export const getTickers = async (limit = 1000) => {
  try {
    const res = await fetch(polygonRestUrl(`/v3/reference/tickers?market=stocks&active=true&sort=ticker&order=asc&limit=${limit}&apiKey=${POLYGON_API_KEY}`), {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json();
    if (data && data.results) {
      return data
    } else {
      return {
        error: 'no_ticker'
      }
    }
  } catch (error) {
    return {
      error
    }
  }
}

export const getSymbolDetail = async (symbol) => {
  try {
    const res = await fetch(polygonRestUrl(`/v1/meta/symbols/${symbol}/company?apiKey=${POLYGON_API_KEY}`), {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json()
    data.symbol = symbol
    return data
  } catch (error) {
    return {
      error
    }
  }
}

export const getSymbolDetailNew = async (symbol) => {
  try {
    const res = await fetch(polygonRestUrl(`/v3/reference/tickers/${symbol}?apiKey=${POLYGON_API_KEY}`), {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json()
    return data
  } catch (error) {
    return {
      error
    }
  }
}

export const getSnapshotTickers = async () => {
  try {
    const res = await fetch(polygonRestUrl(`/v2/snapshot/locale/us/markets/stocks/tickers?apiKey=${POLYGON_API_KEY}`), {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json()

    if (data && data.tickers) {
      return data.tickers
    } else {
      return {
        error: 'no_tickers'
      }
    }
  } catch (error) {
    return {
      error
    }
  }
}

export const getSnapshotTicker = async (symbol) => {
  try {
    const res = await fetch(polygonRestUrl(`/v2/snapshot/locale/us/markets/stocks/tickers/${symbol}?apiKey=${POLYGON_API_KEY}`), {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json()

    if (data && data.status === 'OK') {
      return data.ticker
    } else {
      return {
        error: 'no_ticker'
      }
    }
  } catch (error) {
    return {
      error
    }
  }
}

export const getSnapshotBars = async ({symbol, from_date, to_date, interval, sort, multipler, limit = 5000}) => {
  try {
    const res = await fetch(polygonRestUrl(`/v2/aggs/ticker/${symbol}/range/${multipler}/${interval}/${from_date}/${to_date}?unadjusted=false&sort=${sort}&limit=${limit}&apiKey=${POLYGON_API_KEY}`), {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json()

    if (data && data.status === 'OK') {
      return data.results
    } else {
      return {
        error: 'no_data'
      }
    }
  } catch (error) {
    return {
      error
    }
  }
}

export const getPreviousClose = async (symbol) => {
  try {
    const res = await fetch(polygonRestUrl(`/v2/aggs/ticker/${symbol}/prev?apiKey=${POLYGON_API_KEY}`), {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json()

    if (data && data.results && data.results.length > 0) {
      return data.results[0]
    } else {
      return {
        error: 'no_tickers'
      }
    }
  } catch (error) {
    return {
      error
    }
  }
}

export const getStockSplit = async ({symbol = null, limit = null, execution_date = null}) => {
  try {
    let url = polygonRestUrl(`/v3/reference/splits?apiKey=${POLYGON_API_KEY}`);
    if (symbol) {
      url = url + `&ticker=${symbol}`;
    }
    if (limit) {
      url = url + `&limit=${limit}`;
    }
    if (execution_date) {
      url = url + `&execution_date=${execution_date}`;
    }
    const res = await fetch(url, {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json()

    if (data && data.results) {
      return data.results
    } else {
      return []
    }
  } catch (error) {
    return {
      error
    }
  }
}

export const getGroupedDailyBars = async ({date = null, adjusted = null, include_otc = null}) => {
  try {
    let url = polygonRestUrl(`/v2/aggs/grouped/locale/us/market/stocks/${date}?apiKey=${POLYGON_API_KEY}`);
    if (typeof adjusted === 'boolean') {
      url = url + `&adjusted=${adjusted}`;
    }
    if (typeof include_otc === 'boolean') {
      url = url + `&include_otc=${include_otc}`;
    }
    const res = await fetch(url, {
      agent,
      headers: polygonRestHeaders
    })
    const data = await res.json();
    return data;
  } catch (error) {
    return null;
  }
}
