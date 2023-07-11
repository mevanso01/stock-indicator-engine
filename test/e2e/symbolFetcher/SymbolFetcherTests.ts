import chai = require("chai");
var expect = chai.expect;

import SecurityDatastore = require("../../../app/SecurityDatastore");
import SymbolFetcher = require("../../../app/SymbolFetcher");

import Security = require("../../../types/Security");

describe("SymbolFetcher", () => {
  var exchange: string;
  var securityDatastore: SecurityDatastore;
  var symbolFetcher: SymbolFetcher;

  beforeEach(() => {
    exchange = "nasdaq";
    securityDatastore = new SecurityDatastore();
    symbolFetcher = new SymbolFetcher(securityDatastore);
  });

  afterEach(() => {
    exchange = null;
    securityDatastore = null;
    symbolFetcher = null;
  });

  describe("#fetch", () => {
    it("should fill in the GOOG security when we fetch NASDAQ", done => {
      expect(securityDatastore._symbolsToSecurities).to.exist;
      expect(securityDatastore.getSecurity("GOOG")).equals(
        null,
        "It shouldn't be filled in before the fetch."
      );

      symbolFetcher.fetch(exchange, error => {
        var security: Security;
        var keys;
        var key: string;

        expect(error).to.not.exist;

        expect(securityDatastore.getSecurity("GOOG")).to.not.equal(
          null,
          "It should be filled in after the fetch callback is called."
        );

        done();
      });
    });

    it("should fill our SecurityDatastore with valid Security objects", done => {
      symbolFetcher.fetch(exchange, error => {
        expect(error).to.not.exist;

        securityDatastore.forEach((security: Security) => {
          expect(security).to.be.instanceOf(
            Security,
            "Returned securities should be instances of Security"
          );
          expect(security.exchange).to.equal(
            exchange,
            "Returned securities should have an exchange value of '" +
              exchange +
              "'."
          );
          expect(typeof security.industry).to.equal(
            "string",
            "industry should be a string."
          );
          expect(typeof security.ipoYear).to.equal(
            "number",
            "ipoYear should be a number"
          );
          expect(typeof security.name).to.equal(
            "string",
            "name should be a string"
          );
          expect(typeof security.sector).to.equal(
            "string",
            "sector should be a string"
          );
          expect(typeof security.symbol).to.equal(
            "string",
            "symbol should be a string"
          );
        });

        done();
      });
    });
  });

  describe("#fetchAll", () => {
    it("should fill our SecurityDatastore with valid Security objects", done => {
      symbolFetcher.fetchAll(error => {
        expect(error).to.not.exist;

        securityDatastore.forEach((security: Security) => {
          expect(security).to.be.instanceOf(
            Security,
            "Returned securities should be instances of Security"
          );
          expect(typeof security.exchange).to.equal(
            "string",
            "exchange should be a string."
          );
          expect(typeof security.industry).to.equal(
            "string",
            "industry should be a string."
          );
          expect(typeof security.ipoYear).to.equal(
            "number",
            "ipoYear should be a number"
          );
          expect(typeof security.name).to.equal(
            "string",
            "name should be a string"
          );
          expect(typeof security.sector).to.equal(
            "string",
            "sector should be a string"
          );
          expect(typeof security.symbol).to.equal(
            "string",
            "symbol should be a string"
          );
        });

        done();
      });
    });
  });
});
