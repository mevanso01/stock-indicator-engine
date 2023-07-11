class TradePrice {
    symbol: string;
    price: number;
    price_dist: number;

    constructor(symbol: string, price: number, price_dist: number) {
        this.symbol = symbol;
        this.price = price;
        this.price_dist = price_dist;
    }
}

export = TradePrice;
