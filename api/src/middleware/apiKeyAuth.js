import { timingSafeEqual } from 'crypto';

export function isApiKeyValid(req) {
  const expected = process.env.ADMIN_API_KEY;
  if (!expected) return process.env.NODE_ENV !== 'production';

  const authorization = req.get('authorization') || '';
  const bearer = authorization.match(/^Bearer\s+(.+)$/i)?.[1];
  const encodedCookie = req.get('cookie')?.match(/(?:^|;\s*)nexusqueue_session=([^;]+)/)?.[1];
  let cookie = '';
  try { cookie = encodedCookie ? decodeURIComponent(encodedCookie) : ''; } catch { /* ignore malformed cookies */ }
  const supplied = bearer || req.get('x-api-key') || cookie || '';
  const expectedBuffer = Buffer.from(expected);
  const suppliedBuffer = Buffer.from(supplied);

  return suppliedBuffer.length === expectedBuffer.length && timingSafeEqual(suppliedBuffer, expectedBuffer);
}

export function requireApiKey(req, res, next) {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Vary', 'Authorization, Cookie');
  if (!process.env.ADMIN_API_KEY && process.env.NODE_ENV === 'production') {
    return res.status(503).json({ error: 'ADMIN_API_KEY is not configured.' });
  }
  if (!isApiKeyValid(req)) {
    return res.status(401).json({ error: 'Valid API key required.' });
  }
  return next();
}
