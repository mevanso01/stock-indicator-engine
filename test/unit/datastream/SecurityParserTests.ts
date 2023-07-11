import chai = require("chai");
var expect = chai.expect;

import fs = require("fs");

var LineSplitter = require("../../../datastream/LineSplitter");
import QuotedCsvParser = require("../../../datastream/QuotedCsvParser");
import SecurityParser = require("../../../datastream/SecurityParser");

import Security = require("../../../types/Security");

describe("SecurityParser", () => {
  var exchange;
  var sourceStream;
  var lineSplitter;
  var quotedCsvParser;
  var securityParser;

  beforeEach(() => {
    exchange = "nyse";
    lineSplitter = new LineSplitter();
    quotedCsvParser = new QuotedCsvParser({ skipHeaders: true });
    securityParser = new SecurityParser(exchange);
    sourceStream = fs.createReadStream(
      "./test/fixtures/securities/" + exchange + ".csv"
    );
  });

  afterEach(() => {
    sourceStream = null;
    lineSplitter = null;
    quotedCsvParser = null;
    securityParser = null;
  });

  it("should return a series of Security objects", done => {
    sourceStream
      .pipe(lineSplitter)
      .pipe(quotedCsvParser)
      .pipe(securityParser);

    securityParser.on("readable", () => {
      var security: Security;

      while ((security = securityParser.read())) {
        expect(security).is.instanceOf(
          Security,
          "Return values should all be instances of Security."
        );
        expect(isNaN(security.ipoYear)).equals(
          false,
          "The ipoYear of the returned security should not be NaN."
        );
        expect(security.exchange).equals(
          exchange,
          "The 'exchange' of the return security should be what we gave the SecurityParser constructor."
        );
      }
    });

    securityParser.on("end", () => {
      done();
    });
  });
});
