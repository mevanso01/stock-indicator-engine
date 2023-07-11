import chai = require("chai");
var expect = chai.expect;

import Stream = require("stream");

import CsvParser = require("../../../datastream/CsvParser");

describe("CsvParser", () => {
  var sourceStream;
  var csvParser: CsvParser;

  beforeEach(() => {
    csvParser = new CsvParser();
    sourceStream = new Stream.Readable();
  });

  afterEach(() => {
    sourceStream = null;
    csvParser = null;
  });

  it("should skip the headers when asked", done => {
    var headers = ["1", "2", "3", "4"];
    var pieces = ["foo", "'bar'", '"baz"', "quz"];
    var numLinesReceived = 0;

    csvParser = new CsvParser({ skipHeaders: true });

    sourceStream.push(headers.join(","));
    sourceStream.push(pieces.join(","));
    sourceStream.push(null); // signal that we're finished

    sourceStream.pipe(csvParser);

    csvParser.on("readable", () => {
      var parsedPieces;
      while ((parsedPieces = csvParser.read())) {
        expect(++numLinesReceived).to.equal(
          1,
          "We should only get one result, because we're skipping the headers."
        );
        expect(parsedPieces).to.be.an.instanceOf(
          Array,
          "Results should be an Array."
        );
        expect(parsedPieces).to.not.deep.equal(
          headers,
          "We shouldn't get back the headers."
        );
        expect(parsedPieces).to.deep.equal(
          pieces,
          "We should get back exactly the data we gave (minus the headers)."
        );
      }
    });
    csvParser.on("end", () => {
      done();
    });
  });

  it("should correctly split the data that we give it", done => {
    var pieces = ["foo", "'bar'", '"baz"', "quz"];

    sourceStream.push(pieces.join(","));
    sourceStream.push(null); // signal that we're finished

    sourceStream.pipe(csvParser);

    csvParser.on("readable", () => {
      var parsedPieces;
      while ((parsedPieces = csvParser.read())) {
        expect(parsedPieces).to.be.an.instanceOf(
          Array,
          "Results should be an Array."
        );
        expect(parsedPieces).to.deep.equal(pieces);
      }
    });
    csvParser.on("end", () => {
      done();
    });
  });
});
