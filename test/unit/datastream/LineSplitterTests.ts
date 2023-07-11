/// <reference path="../../../datastream/linesplitter.ts" />

import chai = require("chai");
var expect = chai.expect;

import fs = require("fs");

var LineSplitter = require("../../../datastream/LineSplitter");

describe("LineSplitter", () => {
  var sourceStream;
  var lineSplitter;

  beforeEach(() => {
    lineSplitter = new LineSplitter();
    sourceStream = fs.createReadStream("./ActiveTick/sample_output.txt");
  });

  afterEach(() => {
    sourceStream = null;
    lineSplitter = null;
  });

  it("should correctly split the data from 'sample_output.txt'", done => {
    sourceStream.pipe(lineSplitter);

    lineSplitter.on("readable", () => {
      var line;
      while ((line = lineSplitter.read())) {
        expect(line).to.not.contain("\r\n");
      }
    });
    lineSplitter.on("end", () => {
      done();
    });
  });
});
