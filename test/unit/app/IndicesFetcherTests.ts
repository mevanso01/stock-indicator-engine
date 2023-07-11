import chai = require("chai");
var expect = chai.expect;

import Stream = require("stream");

import IndicesFetcher = require("../../../app/IndicesFetcher");
import SecurityDatastore = require("../../../app/SecurityDatastore");

import Security = require("../../../types/Security");

describe("IndicesFetcher", () => {
  var indicesFetcher: IndicesFetcher;
  var securityDatastore: SecurityDatastore;

  beforeEach(() => {
    securityDatastore = new SecurityDatastore();

    indicesFetcher = new IndicesFetcher(securityDatastore);
  });

  afterEach(() => {
    indicesFetcher = null;
    securityDatastore = null;
  });

  it("should fill in our SecurityDatastore with Securities", done => {
    var numSpySecurities = 0;
    var numDowSecurities = 0;

    indicesFetcher.fetchAll(error => {
      if (error) {
        throw error;
      }

      expect(securityDatastore._symbolsToSecurities.length).to.be.greaterThan(
        499
      );

      securityDatastore.forEach((security: Security) => {
        expect(security.indices.length > 0);

        security.indices.forEach(indexName => {
          switch (indexName) {
            case "spy": {
              numSpySecurities++;
              break;
            }
            case "dow": {
              numDowSecurities++;
              break;
            }
          }
        });
      });

      expect(numSpySecurities).to.be.greaterThan(499);
      expect(numDowSecurities).to.be.greaterThan(20);

      done();
    });
  });

  it("should update existing Securities instead of overwriting them", done => {
    var security: Security;

    securityDatastore.setSecurity(
      new Security("GOOG", null, null, null, null, "nasdaq")
    );

    indicesFetcher.fetchAll(error => {
      if (error) {
        throw error;
      }

      security = securityDatastore.getSecurity("GOOG");

      expect(security).to.exist;

      expect(security.indices.length).to.equal(2);

      done();
    });
  });
});
