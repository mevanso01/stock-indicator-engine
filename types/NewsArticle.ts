const NewsTypeTiingo = "TII" as const;
const NewsTypeNewsFilter = "NF" as const;

type NewsType = typeof NewsTypeTiingo | typeof NewsTypeNewsFilter;

type NewsArticle = {
  type: NewsType;
  id: number | string;
  publishedAt: string;
  title: string;
  url: string;
  description: string;
  details?: any;          // Valid for NewsFilter
  source: string;
  symbols: Array<string>;
  tags?: Array<string>;   // Valid for Tiingo
}

export {
  NewsArticle,
  NewsType,
  NewsTypeTiingo,
  NewsTypeNewsFilter
}
