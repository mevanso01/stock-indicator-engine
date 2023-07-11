/// <reference path="../../../types/trade.ts" />

import chai = require("chai");
var expect = chai.expect;

import http = require("http");

import config = require("../../../config/Config");
var LineSplitter = require("../../../datastream/LineSplitter");
var TradeMessageFilter = require("../../../datastream/TradeMessageFilter");
import TradeMessageParser = require("../../../datastream/TradeMessageParser");
import SignificanceFilter = require("../../../datastream/SignificanceFilter");

import Trade = require("../../../types/Trade");
import TradeMessageModule = require("../../../types/TradeMessage");
var TradeMessageFlags = TradeMessageModule.Flags;

describe("ActiveTick datastream", () => {
  var sourceStream;
  var lineSplitter;
  var tradeMessageFilter;
  var tradeMessageParser;
  var significanceFilter;

  beforeEach(done => {
    lineSplitter = new LineSplitter();
    tradeMessageFilter = new TradeMessageFilter();
    tradeMessageParser = new TradeMessageParser();
    significanceFilter = new SignificanceFilter();

    http.get(
      {
        hostname: config.get("activetickServerHost"),
        port: config.get("activetickServerPort"),
        path:
          "/quoteStream?symbol=GOOG+MSFT+ORCL+SNE+WMT+WAG+DIS+TWC+TWX+KR+FB+AMZN+XOM+BAC+AAPL+TFSC+TFSCR+TFSCU+TFSCW+PIH+FLWS+FCTY+FCCY+SRCE+FUBC+VNET+TWOU+JOBS+EGHT+AVHI+SHLM+AAON+ASTM+ABAX+ABY+ABGB+ABMD",
        method: "GET"
      },
      function(res) {
        sourceStream = res;
        done();
      }
    );
  });

  afterEach(() => {
    sourceStream = null;
    lineSplitter = null;
    tradeMessageFilter = null;
    tradeMessageParser = null;
    significanceFilter = null;
  });

  it("should return a nonzero number of trades", done => {
    sourceStream
      .pipe(lineSplitter)
      .pipe(tradeMessageFilter)
      .pipe(tradeMessageParser);
    //	.pipe(significanceFilter);	// leave out the SignificanceFilter so the test doesn't time out

    tradeMessageParser.on("data", (trade: Trade) => {
      expect(trade).to.be.instanceOf(Trade);
      expect(typeof trade.symbol).to.equal(
        "string",
        "trade.symbol should be a string"
      );
      expect(typeof trade.dailyCount).to.equal(
        "number",
        "trade.dailyCount should be a number"
      );
      expect(typeof trade.oneYear).to.equal(
        "boolean",
        "trade.oneYear should be a boolean"
      );
      expect(typeof trade.price).to.equal(
        "number",
        "trade.price should be a number"
      );
      expect(trade.timestamp).to.be.an.instanceof(
        Date,
        "trade.timestamp should be a Date"
      );

      done();
      done = () => {}; // don't let 'done' get called again

      sourceStream = null;
      lineSplitter = null;
      tradeMessageParser = null;
      significanceFilter = null;
    });

    tradeMessageParser.on("error", error => {
      done(error);
    });

    tradeMessageParser.on("end", () => {
      throw new Error("on 'end' callback called unexpectedly");
    });
  });
});
