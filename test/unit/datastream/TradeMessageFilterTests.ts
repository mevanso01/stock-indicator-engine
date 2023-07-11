/// <reference path="../../../datastream/trademessagefilter.ts" />

import chai = require("chai");
var expect = chai.expect;

import fs = require("fs");
import Stream = require("stream");

var LineSplitter = require("../../../datastream/LineSplitter");
var TradeMessageFilter = require("../../../datastream/TradeMessageFilter");

describe("TradeMessageFilter", () => {
  var sourceStream;
  var lineSplitter;
  var tradeMessageFilter;

  beforeEach(() => {
    lineSplitter = new LineSplitter();
    tradeMessageFilter = new TradeMessageFilter();
    sourceStream = fs.createReadStream("./ActiveTick/sample_output.txt");
  });

  afterEach(() => {
    sourceStream = null;
    tradeMessageFilter = null;
    lineSplitter = null;
  });

  it("should filter out lines that don't start with 'T'", done => {
    sourceStream.pipe(lineSplitter).pipe(tradeMessageFilter);

    tradeMessageFilter.on("readable", () => {
      var line;
      while ((line = tradeMessageFilter.read())) {
        expect(line[0]).to.equal(
          "T",
          "All trade messages from should start with 'T'."
        );
      }
    });
    tradeMessageFilter.on("end", () => {
      done();
    });
  });

  it("should return exactly the results that we expect", done => {
    var messageOfInterest =
      "T,MSFT,3,0,0,0,0,D,46.200000,300,20141003143540209";
    var numMessages = 0;
    sourceStream = new Stream.Readable();

    sourceStream.push(
      "Q,MSFT,0,Q,P,46.190000,46.200000,146,26,20141003143540285\r\n"
    );
    sourceStream.push(messageOfInterest + "\r\n");
    sourceStream.push(
      "Q,MSFT,0,Q,P,46.190000,46.200000,142,26,20141003143540285\r\n"
    );
    sourceStream.push(null);

    sourceStream.pipe(lineSplitter).pipe(tradeMessageFilter);

    tradeMessageFilter.on("readable", () => {
      var line;
      while ((line = tradeMessageFilter.read())) {
        expect(line[0]).to.equal(
          "T",
          "All trade messages from should start with 'T'."
        );
        expect(line).to.equal(messageOfInterest);
        expect(++numMessages).to.equal(
          1,
          "We only wrote one trade message, so we should only read one."
        );
      }
    });
    tradeMessageFilter.on("end", () => {
      done();
    });
  });
});
