import { createHash } from 'crypto';
import { redisClient } from '../redisConfig.js';

const WINDOW_SECONDS = 60;
const MAX_REQUESTS_PER_WINDOW = 10;
const MAX_REQUESTS_PER_IP = 120;
const INCREMENT_SCRIPT = `
  local ipCount = redis.call('INCR', KEYS[1])
  if ipCount == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
  local userCount = redis.call('INCR', KEYS[2])
  if userCount == 1 then redis.call('EXPIRE', KEYS[2], ARGV[1]) end
  return { ipCount, userCount }
`;

/** Enforce a shared per-user fixed-window limit across all API instances. */
export async function rateLimiter(req, res, next) {
  const userId = typeof req.body?.userId === 'string' ? req.body.userId.trim() : 'anonymous';
  const now = Math.floor(Date.now() / 1000);
  const window = Math.floor(now / WINDOW_SECONDS);
  const userHash = createHash('sha256').update(userId.trim()).digest('hex');
  const ipHash = createHash('sha256').update(req.ip || req.socket.remoteAddress || 'unknown').digest('hex');

  try {
    const [ipCount, userCount] = await redisClient.eval(
      INCREMENT_SCRIPT,
      2,
      `rate-limit:ip:${ipHash}:${window}`,
      `rate-limit:user:${userHash}:${window}`,
      WINDOW_SECONDS + 5,
    );

    if (ipCount > MAX_REQUESTS_PER_IP || userCount > MAX_REQUESTS_PER_WINDOW) {
      const retryAfter = WINDOW_SECONDS - (now % WINDOW_SECONDS);
      res.setHeader('Retry-After', retryAfter);
      return res.status(429).json({ error: 'Rate limit exceeded', retryAfter });
    }
    return next();
  } catch (err) {
    return res.status(503).json({ error: 'Rate limiter unavailable; retry shortly.' });
  }
}
