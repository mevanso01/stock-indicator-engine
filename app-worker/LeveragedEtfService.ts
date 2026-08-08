import fs = require("fs");
import fetch from "node-fetch";
import {
  GetObjectCommand,
  PutObjectCommand,
  S3
} from "@aws-sdk/client-s3";

const REGION = process.env.LEVERAGED_ETF_S3_REGION || "us-east-1";
const BUCKET = process.env.LEVERAGED_ETF_S3_BUCKET || "52highandlows";
const KEY = process.env.LEVERAGED_ETF_S3_KEY || "siccode-beta/leveraged-etf.csv";
const SOURCE_URL = process.env.LEVERAGED_ETF_SOURCE_URL || "https://leveragedposition.com/";
const LOCAL_FILE = "./data/siccode/leveraged-etf.csv";
const MIN_SYMBOL_COUNT = Number(process.env.LEVERAGED_ETF_MIN_SYMBOLS || 100);
const SOURCE_TIMEOUT_MS = Number(process.env.LEVERAGED_ETF_SOURCE_TIMEOUT_MS || 30000);

const s3 = new S3({ region: REGION });

class LeveragedEtfService {
  parseCsv(csv: string) {
    const symbols = csv
      .split(/\r?\n/)
      .slice(1)
      .map(line => line.split(",")[0].trim().toUpperCase())
      .filter(symbol => /^[A-Z][A-Z0-9.-]{0,9}$/.test(symbol));

    return Array.from(new Set(symbols)).sort();
  }

  private validateSymbols(symbols: Array<string>, source: string) {
    if (symbols.length < MIN_SYMBOL_COUNT) {
      throw new Error(
        `Leveraged ETF source ${source} returned ${symbols.length} symbols; expected at least ${MIN_SYMBOL_COUNT}`
      );
    }
  }

  private parseSourceHtml(html: string) {
    const decoded = html.replace(/\\"/g, '"');
    const records = decoded.match(/\{"ticker":"[^{}]+\}/g) || [];
    const symbols = [];

    for (const rawRecord of records) {
      try {
        const record = JSON.parse(rawRecord);
        const leverage = `${record.leverage || ""}`.toLowerCase();
        const leverageValue = Number(leverage.replace(/x$/, ""));
        const symbol = `${record.ticker || ""}`.trim().toUpperCase();

        if (
          leverage.endsWith("x") &&
          leverageValue > 1 &&
          /^[A-Z][A-Z0-9.-]{0,9}$/.test(symbol)
        ) {
          symbols.push(symbol);
        }
      } catch (error) {
        // Ignore unrelated or malformed embedded JSON records.
      }
    }

    return Array.from(new Set<string>(symbols)).sort();
  }

  private toCsv(symbols: Array<string>) {
    return `symbol\n${symbols.join("\n")}\n`;
  }

  async loadSymbols() {
    try {
      const response = await s3.send(new GetObjectCommand({
        Bucket: BUCKET,
        Key: KEY
      }));
      const csv = await response.Body.transformToString();
      const symbols = this.parseCsv(csv);
      this.validateSymbols(symbols, `s3://${BUCKET}/${KEY}`);
      return {
        symbols,
        source: "s3"
      };
    } catch (error) {
      console.warn(
        `Leveraged ETF S3 load failed; using bundled CSV: ${error.message || error}`
      );
      const csv = await fs.promises.readFile(LOCAL_FILE, "utf8");
      const symbols = this.parseCsv(csv);
      this.validateSymbols(symbols, LOCAL_FILE);
      return {
        symbols,
        source: "local"
      };
    }
  }

  async refresh() {
    const response = await fetch(SOURCE_URL, {
      timeout: SOURCE_TIMEOUT_MS
    });
    if (!response.ok) {
      throw new Error(
        `Leveraged ETF source request failed with status ${response.status}`
      );
    }

    const symbols = this.parseSourceHtml(await response.text());
    this.validateSymbols(symbols, SOURCE_URL);
    const csv = this.toCsv(symbols);

    await s3.send(new PutObjectCommand({
      Bucket: BUCKET,
      Key: KEY,
      Body: csv,
      ContentType: "text/csv"
    }));

    return {
      bucket: BUCKET,
      key: KEY,
      count: symbols.length,
      symbols
    };
  }
}

export = LeveragedEtfService;
