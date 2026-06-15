const POLYGON_API_ORIGINS = [
  'https://api.polygon.io',
  'https://api.massive.com',
];
const PROXY_ROUTER_BASE = (process.env.PROXY_ROUTER_BASE || 'http://data-router.mometic.com/api/v1/polygon').replace(/\/$/, '');
const MOMO_ENV = process.env.MOMO_ENV || 'dev';

export const polygonRestHeaders = {
  'x-momo-env': MOMO_ENV,
};

export function polygonRestUrl(path: string): string {
  const normalizedPath = path.startsWith('/') ? path : `/${path}`;
  return `${PROXY_ROUTER_BASE}${normalizedPath}`;
}

export function resolvePolygonRestUrl(url: string): string {
  for (const origin of POLYGON_API_ORIGINS) {
    if (url.startsWith(origin)) {
      return url.replace(origin, PROXY_ROUTER_BASE);
    }
  }
  return url;
}
