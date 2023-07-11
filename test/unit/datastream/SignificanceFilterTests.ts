/// <reference path="../../../types/trade.ts" />

import chai = require("chai");
var expect = chai.expect;

import fs = require("fs");
import Stream = require("stream");

var LineSplitter = require("../../../datastream/LineSplitter");
var TradeMessageFilter = require("../../../datastream/TradeMessageFilter");
import TradeMessageParser = require("../../../datastream/TradeMessageParser");
import SignificanceFilter = require("../../../datastream/SignificanceFilter");

var Trade = require("../../../types/Trade");
import TradeMessageModule = require("../../../types/TradeMessage");
var TradeMessageFlags = TradeMessageModule.Flags;

describe("SignificanceFilter", () => {
  var sourceStream;
  var lineSplitter;
  var tradeMessageFilter;
  var tradeMessageParser;
  var significanceFilter;

  beforeEach(() => {
    sourceStream = new Stream.Readable();
    lineSplitter = new LineSplitter();
    tradeMessageFilter = new TradeMessageFilter();
    tradeMessageParser = new TradeMessageParser();
    significanceFilter = new SignificanceFilter();
  });

  afterEach(() => {
    sourceStream = null;
    lineSplitter = null;
    tradeMessageFilter = null;
    tradeMessageParser = null;
    significanceFilter = null;
  });

  it("should only return trades that are highs or lows", done => {
    sourceStream = fs.createReadStream("./ActiveTick/sample_output.txt");

    sourceStream
      .pipe(lineSplitter)
      .pipe(tradeMessageFilter)
      .pipe(tradeMessageParser)
      .pipe(significanceFilter);

    significanceFilter.on("readable", () => {
      var trade;

      while ((trade = significanceFilter.read())) {
        expect(
          trade.flags &
            (TradeMessageFlags.DayHighPrice |
              TradeMessageFlags.DayLowPrice |
              TradeMessageFlags.HighPrice |
              TradeMessageFlags.LowPrice)
        ).to.not.equal(
          0,
          "The returned trades should all have at least one of the high/low flags set."
        );
      }
    });

    significanceFilter.on("end", () => {
      done();
    });
  });

  it("should return results when given a high trade", done => {
    var messageOfInterest =
      "T,MSFT,4,0,0,0,0,D,46.200000,300,20141003143540209";
    var numMessages = 0;

    sourceStream.push(messageOfInterest + "\r\n");
    sourceStream.push(null);

    sourceStream
      .pipe(lineSplitter)
      .pipe(tradeMessageFilter)
      .pipe(tradeMessageParser)
      .pipe(significanceFilter);

    significanceFilter.on("readable", () => {
      var trade;

      while ((trade = significanceFilter.read())) {
        expect(++numMessages).to.equal(1);
        expect(
          trade.flags &
            (TradeMessageFlags.DayHighPrice |
              TradeMessageFlags.DayLowPrice |
              TradeMessageFlags.HighPrice |
              TradeMessageFlags.LowPrice)
        ).to.not.equal(
          0,
          "The returned trades should all have at least one of the high/low flags set."
        );
      }
    });

    significanceFilter.on("end", () => {
      expect(numMessages).to.equal(1);
      done();
    });
  });

  it("should return no results when given a low trade", done => {
    var messageOfInterest =
      "T,MSFT,1,0,0,0,0,D,46.200000,300,20141003143540209";
    var numMessages = 0;

    sourceStream.push(messageOfInterest + "\r\n");
    sourceStream.push(null);

    sourceStream
      .pipe(lineSplitter)
      .pipe(tradeMessageFilter)
      .pipe(tradeMessageParser)
      .pipe(significanceFilter);

    significanceFilter.on("readable", () => {
      var trade;

      while ((trade = significanceFilter.read())) {
        expect(trade).to.equal(null, "No results should be returned here.");
      }
    });

    significanceFilter.on("end", () => {
      expect(numMessages).to.equal(0);
      done();
    });
  });
});
