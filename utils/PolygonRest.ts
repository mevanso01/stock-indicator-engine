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
  let resolved = url;
  for (const origin of POLYGON_API_ORIGINS) {
    if (resolved.startsWith(origin)) {
      resolved = resolved.replace(origin, PROXY_ROUTER_BASE);
      break;
    }
  }
  try {
    const parsed = new URL(resolved);
    parsed.searchParams.delete('apiKey');
    return parsed.toString();
  } catch {
    return resolved;
  }
}
