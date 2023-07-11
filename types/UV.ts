class UV {
    symbol: string;
    prev_UV: number;
    UV: number;     // Unusual Volume ( Now )

    constructor(symbol: string,
        prev_UV: number,    
        UV: number,     // Accumulated Volume ( Today )
    ) {
        this.symbol = symbol
        this.UV = UV
        this.prev_UV = prev_UV
    }
}

export = UV;
