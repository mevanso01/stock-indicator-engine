class TradePrice {
    symbol: string;
    price: number;
    price_dist: number;
    timestamp: Date;

    constructor(symbol: string, price: number, price_dist: number, timestamp: number) {
        this.symbol = symbol;
        this.price = price;
        this.price_dist = price_dist;
        this.timestamp = new Date(timestamp);
    }
}

export = TradePrice;
