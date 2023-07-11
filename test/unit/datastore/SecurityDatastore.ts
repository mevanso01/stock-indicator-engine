import chai = require("chai");
var expect = chai.expect;

import Security = require("../../../types/Security");
import SecurityDatastore = require("../../../app/SecurityDatastore");

describe("SecurityDatastore", () => {
  var securityDatastore: SecurityDatastore;
  var exampleSecurity: Security;
  var secondExampleSecurity: Security;

  beforeEach(() => {
    securityDatastore = new SecurityDatastore();
    exampleSecurity = new Security(
      "GOOG",
      "Google",
      "Technology",
      "Computer Software: Programming, Data Processing",
      2004,
      "nasdaq"
    );
    secondExampleSecurity = new Security(
      "MSFT",
      "Microsoft Corporation",
      "Technology",
      "Computer Software: Prepackaged Software",
      1986,
      "nasdaq"
    );
  });

  afterEach(() => {
    securityDatastore = null;
    exampleSecurity = null;
    secondExampleSecurity = null;
  });

  it("should correctly give back the same security that we give it", done => {
    expect(securityDatastore.getSecurity(exampleSecurity.symbol)).equals(
      null,
      "The datastore should return null if we try to get a security that isn't present."
    );

    securityDatastore.setSecurity(exampleSecurity);

    expect(securityDatastore.getSecurity(exampleSecurity.symbol)).to.deep.equal(
      exampleSecurity,
      "The datastore should give back exactly what we give it."
    );

    done();
  });

  describe("#forEach", () => {
    it("should call our callback once for if we give it one value", done => {
      var numTimesCalled = 0;

      securityDatastore.forEach((security: Security) => {
        expect(security).to.not.equal(
          security,
          "It should not call our callback before we add values."
        );
      });

      securityDatastore.setSecurity(exampleSecurity);

      securityDatastore.forEach((security: Security) => {
        expect(++numTimesCalled).to.equal(
          1,
          "We only gave it one value, so it should only call us once."
        );
        expect(security).to.deep.equal(
          exampleSecurity,
          "It should only call our callback with the value we gave it."
        );
        done();
      });
    });

    it("should call our callback twice if we give it two values", done => {
      var numTimesCalled = 0;

      securityDatastore.forEach((security: Security) => {
        expect(security).to.not.equal(
          security,
          "It should not call our callback before we add values."
        );
      });

      securityDatastore.setSecurity(exampleSecurity);
      securityDatastore.setSecurity(secondExampleSecurity);

      securityDatastore.forEach((security: Security) => {
        expect(++numTimesCalled).to.be.lessThan(
          3,
          "We only gave it two values, so it should only call us twice."
        );

        switch (numTimesCalled) {
          case 1: {
            expect(security).to.deep.equal(
              exampleSecurity,
              "It should only call our callback with the values we gave it."
            );
            break;
          }
          case 2: {
            expect(security).to.deep.equal(
              secondExampleSecurity,
              "It should only call our callback with the values we gave it."
            );
            done();
            break;
          }
          default: {
            expect(security).to.equal(
              !security,
              "Invalid branch of our switch was reached."
            );
            break;
          }
        }
      });
    });
  });
});
