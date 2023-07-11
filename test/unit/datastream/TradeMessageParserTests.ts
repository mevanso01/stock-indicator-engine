/// <reference path="../../../datastream/trademessagefilter.ts" />
/// <reference path="../../../types/trade.ts" />

import chai = require("chai");
var expect = chai.expect;

import Stream = require("stream");

var LineSplitter = require("../../../datastream/LineSplitter");
var TradeMessageFilter = require("../../../datastream/TradeMessageFilter");
import TradeMessageParser = require("../../../datastream/TradeMessageParser");

import Trade = require("../../../types/Trade");

describe("TradeMessageParser", () => {
  var sourceStream;
  var lineSplitter;
  var tradeMessageFilter;
  var tradeMessageParser;

  beforeEach(() => {
    lineSplitter = new LineSplitter();
    tradeMessageFilter = new TradeMessageFilter();
    sourceStream = new Stream.Readable();
    tradeMessageParser = new TradeMessageParser();
  });

  afterEach(() => {
    sourceStream = null;
    tradeMessageFilter = null;
    lineSplitter = null;
  });

  it("should spit out a Trade with the right properties", done => {
    var messageOfInterest =
      "T,MSFT,3,0,0,0,0,D,46.200000,300,20141003143540209";
    var numMessages = 0;

    sourceStream.push(messageOfInterest + "\r\n");
    sourceStream.push(null);

    sourceStream
      .pipe(lineSplitter)
      .pipe(tradeMessageFilter)
      .pipe(tradeMessageParser);

    tradeMessageParser.on("readable", () => {
      var trade: Trade;

      while ((trade = tradeMessageParser.read())) {
        expect(++numMessages).to.equal(
          1,
          "We only wrote one trade message, so we should only read one Trade out."
        );
        expect(trade).to.be.instanceOf(
          Trade,
          "The returned value should be a Trade object."
        );
        expect(trade.symbol).to.equal(
          "MSFT",
          "The returned Trade should have the right symbol."
        );
        expect(trade.price).to.equal(
          46.2,
          "The return Trade should have the right price."
        );
        expect(trade.timestamp).to.be.an.instanceOf(
          Date,
          "The returned Trade should have a Date timestamp."
        );
        // expect(trade.flags).to.equal(
        //   3,
        //   "The returned Trade should have exactly the right flags set."
        // );
      }
    });

    tradeMessageParser.on("end", () => {
      done();
    });
  });
});
