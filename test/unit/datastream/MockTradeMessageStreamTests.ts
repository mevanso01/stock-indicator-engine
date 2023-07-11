import chai = require("chai");
var expect = chai.expect;

import TradeMessageModule = require("../../../types/TradeMessage");
var MockTradeMessageStream = require("../../../datastream/MockTradeMessageStream");

describe("MockTradeMessageStream", () => {
  var mockTradeMessageStream;

  beforeEach(() => {
    mockTradeMessageStream = new MockTradeMessageStream(1000);
  });

  afterEach(() => {
    mockTradeMessageStream = null;
  });

  it("should generate valid trade messages", done => {
    var numMessages = 0;

    mockTradeMessageStream.on("readable", () => {
      var line;
      var pieces;

      while ((line = mockTradeMessageStream.read())) {
        pieces = null;

        expect(++numMessages).to.be.lessThan(
          1001,
          "MockTradeMessageStream should not generate more messages than asked to."
        );

        expect(line).to.contain("\r\n");
        expect(line.length).to.be.greaterThan(
          0,
          "Generated trade messages should be of nonzero length."
        );
        expect(line.indexOf("\r\n")).to.equal(
          line.length - 2,
          "Generated trade messages should end with \\r\\n."
        );
        line = line.substring(0, line.length - 2); // chop off the \r\n
        pieces = line.split(",");
        expect(pieces[0] == "T" || pieces[0] == "Q").to.be.true;

        if (pieces[0] == "Q") {
          // we don't care about "quote" messages, so don't do any extra validation of them
        } else {
          // TODO: FIXME: XXX: once a Symbol enum or database is built, check here that pieces[1] is in

          for (var flagBitIndex = 0; flagBitIndex < 32; flagBitIndex++) {
            var flagBit = 1 << flagBitIndex;

            if ((parseInt(pieces[2]) & flagBit) != 0) {
              // This is the only way I know of to check for the flag bit's existence in the Flags enum.
              // The reason it's a String is that the value is the name of the flag.
              expect(TradeMessageModule.Flags[flagBit]).to.exist; // "Generated trade message should only have valid flag bits set."
            }
          }

          for (var conditionIndex = 3; conditionIndex < 7; conditionIndex++) {
            expect(
              TradeMessageModule.Conditions[parseInt(pieces[conditionIndex])]
            ).to.exist; // "Generated trade condition should be valid."
          }

          expect(pieces[7]).to.have.length(
            1,
            "Generated exchange codes should have a length of one."
          );
          expect(TradeMessageModule.Exchanges[pieces[7].charCodeAt(0)]).to
            .exist; // "Generated exchange codes should be our list of valid exchange codes."

          expect(parseFloat(pieces[8])).to.not.deep.equal(
            NaN,
            "Generated prices should be parseable as floats."
          );

          expect(parseInt(pieces[9])).to.not.deep.equal(
            NaN,
            "Generated sizes should be parseable as integers."
          );

          expect(parseInt(pieces[10])).to.not.deep.equal(
            NaN,
            "Generated timestamps should be parseable as integers."
          );
        }
      }
    });

    mockTradeMessageStream.on("end", () => {
      done();
    });
  });
});
