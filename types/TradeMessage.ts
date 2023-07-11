// eslint-disable-next-line @typescript-eslint/no-namespace
namespace TradeMessage {
	export enum Flags {
		RegularMarketLastPrice = 0x1,
		RegularMarketVolume = 0x2,
		HighPrice = 0x4,
		LowPrice = 0x8,
		DayHighPrice = 0x10,
		DayLowPrice = 0x20,
		ExtendedMarketLastPrice = 0x40,
		PreMarketVolume = 0x80,
		AfterMarketVolume = 0x100,
		PreMarketOpenPrice = 0x200,
		OpenPrice = 0x400
	}

	export enum Conditions {
		Regular = 0,
		Acquisition,
		AveragePrice,
		AutomaticExecution,
		Bunched,
		BunchSold,
		CAPElection,
		Cash,
		Closing,
		Cross,
		DerivativelyPriced,
		Distribution,
		FormT,
		FormTOutOfSequence,
		InterMarketSweep,
		MarketCenterOfficialClose,
		MarketCenterOfficialOpen,
		MarketCenterOpening,
		MarketCenterReOpenning,
		MarketCenterClosing,
		NextDay,
		PriceVariation,
		PriorReferencePrice,
		Rule155Amex,
		Rule127Nyse,
		Opening,
		Opened,
		RegularStoppedStock,
		ReOpening,
		Seller,
		SoldLast,
		SoldLastStoppedStock,
		SoldOutOfSequence,
		SoldOutOfSequenceStoppedStock,
		Split,
		StockOption,
		YellowFlag
	}

	// The value for each of these is the numeric charcode
	// of the character listed in the comment afterwards.
	// For those without an explicit numeric value, the
	// succeeding integer is used (i.e. one greater than
	// the previous value's number).
	export enum Exchanges {
		Composite = 32,	// (SPACE)
		AMEX = 65,		// A
		NasdaqOmxBx,	// B
		NationalStock,	// C
		FinraAdf,		// D
		CQS,			// E
		Forex,			// F
		InternationalSecurities = 73,	// I
		Edga,			// J
		Edgx,			// K
		ChicagoStock = 77,	// M
		NyseEuronext,	// N
		NyseArca = 80,	// P
		NasdaqOmx,		// Q
		CTS = 83,		// S
		CTANasdaqOMX,	// T	// T is listed twice
		OTCBB,			// U
		CanadaVenture,	// V
		ChicagoBoardOptions = 87,	// W
		NasdaqOmxPhlx,	// X
		BatsY,			// Y
		Bats,			// Z
		NNOTC = 117,	// u
		//CanadaToronto,// T	// T is listed twice
	}
}

export = TradeMessage;
