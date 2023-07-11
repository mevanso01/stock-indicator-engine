import Stream = require("stream");

import TradeMessageModule = require("../types/TradeMessage");

class MockTradeMessageStream extends Stream.Readable {
  numIterationsRemaining: number;

  constructor(numIterations: number) {
    super({ objectMode: true });

    if (typeof numIterations === "undefined") {
      this.numIterationsRemaining = -1;
    } else if (isNaN(parseInt(numIterations.toString()))) {
      throw new Error(
        "Non-integer provided to MockTradeMessageStream constructor."
      );
    } else {
      this.numIterationsRemaining = numIterations;
    }
  }

  _read(): void {
    this.push(this._generateRandomTradeMessage());
  }

  _generateRandomTradeMessage(): string {
    let tradeMessageString = "";
    const separator = ",";
    let keys = null;
    let datetime: Date;
    let pieceIndex;
    let piece;

    if (this.numIterationsRemaining == -1) {
      // continue forever in this case
    } else if (this.numIterationsRemaining == 0) {
      // We're finished.
      this.push(null);
      return;
    } else {
      // decrement counter and continue
      this.numIterationsRemaining--;
    }

    // Using a loop here to reduce repetition as far as adding the separator.
    // There are 11 pieces but only 10 loop iterations because the last piece
    // doesn't have the comma separator after it (it's followed by \r\n), so
    // it's outside of the loop.
    for (pieceIndex = 0; pieceIndex < 10; pieceIndex++) {
      switch (pieceIndex) {
        case 0: {
          // fill in whether the message is a trade or a quote
          if (Math.random() > 0.5) {
            piece = "Q\r\n";
            // Don't bother filling in the rest, because messages
            // of this type get filtered out and thrown away.
            return piece;
          } else {
            piece = "T";
          }
          break;
        }
        case 1: {
          // fill in the symbol
          // TODO: FIXME: XXX: actually use more than two symbols
          if (Math.random() > 0.5) {
            piece = "MSFT";
          } else {
            piece = "GOOG";
          }
          break;
        }
        case 2: {
          // Generate the trade flags.
          // Currently we're only generating one flag, with no possibility of multiple flags being set.
          keys = Object.keys(TradeMessageModule.Flags);
          // Divide keys.length by two, because the first half of the keys are the numerical values,
          // while the second half of the keys are the names.
          piece = keys[Math.floor(Math.random() * keys.length / 2)];
          break;
        }
        case 3: {
          // Set up trade condition keys Array, then fallthrough to the "case 6" handler.
          keys = Object.keys(TradeMessageModule.Conditions);

          // Divide keys.length by two, because the first half of the keys are the numerical values,
          // while the second half of the keys are the names.
          keys = keys.splice(0, keys.length / 2);

          // fallthrough
        }
        case 4: // fallthrough
        case 5: // fallthrough
        case 6: {
          // Generate trade conditions, removing used trade condition from the keys Array so it's not reused.
          piece = keys[Math.floor(Math.random() * keys.length)];
          break;
        }
        case 7: {
          // Generate the Exchange code.
          keys = Object.keys(TradeMessageModule.Exchanges);
          // Divide keys.length by two, because the first half of the keys are the numerical values,
          // while the second half of the keys are the names.
          piece = String.fromCharCode(
            keys[Math.floor(Math.random() * keys.length / 2)]
          );
          break;
        }
        case 8: {
          // Generate a price, but never a price of zero.
          piece = (Math.random() + 0.1) * 1000;
          break;
        }
        case 9: {
          // Generate a integer size, never zero.
          piece = Math.ceil(Math.random() * 100000);
          break;
        }
        default: {
          this.emit(
            "error",
            new Error("Invalid state reached in MockTradeMessageStream.")
          );
          return;
        }
      }
      tradeMessageString += piece;
      tradeMessageString += separator;
    }

    // Generate timestamp in format "YYYYMMDDHHSSmmm".
    // eslint-disable-next-line prefer-const
    datetime = new Date();

    // Start with the full year.
    tradeMessageString += datetime.getFullYear();

    // Similarly to the loop above, I'm using a loop here to avoid repeating
    // the logic for prepending leading zeroes.
    for (pieceIndex = 0; pieceIndex < 5; pieceIndex++) {
      switch (pieceIndex) {
        case 0: {
          piece = datetime.getMonth();
          break;
        }
        case 1: {
          piece = datetime.getDate();
          break;
        }
        case 2: {
          piece = datetime.getHours();
          break;
        }
        case 3: {
          piece = datetime.getMinutes();
          break;
        }
        case 4: {
          piece = datetime.getSeconds();
          break;
        }
        default: {
          this.emit(
            "error",
            new Error("Invalid state reached in MockTradeMessageStream.")
          );
          return;
        }
      }

      if (piece.toString().length == 1) {
        piece = "0" + piece;
      }

      tradeMessageString += piece;
    }

    // Add the milleseconds to finish the datestamp.
    switch (datetime.getMilliseconds().toString().length) {
      case 0: {
        tradeMessageString += "0";
        // fallthrough
      }
      case 1: {
        tradeMessageString += "0";
        // fallthrough
      }
      case 2: {
        tradeMessageString += "0";
        // fallthrough
      }
      case 3: {
        // don't need to pad it if it's of length 3
        break;
      }
    }
    tradeMessageString += datetime.getMilliseconds();

    // Add the trailing linebreak and we're finished building our trade message.
    tradeMessageString += "\r\n";

    return tradeMessageString;
  }
}

export = MockTradeMessageStream;
