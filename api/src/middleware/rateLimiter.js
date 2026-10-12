// FILE: api/src/middleware/rateLimiter.js

// In-memory store mapping userId to { count, windowStart }
const limits = new Map();

const WINDOW_SIZE_SECONDS = 60;
const MAX_REQUESTS_PER_WINDOW = 10;

/**
 * Express middleware to enforce rate limiting on job submissions.
 * Permits up to 10 jobs/min per userId.
 *
 * @param {object} req - Express Request object.
 * @param {object} res - Express Response object.
 * @param {function} next - Express next function.
 */
export function rateLimiter(req, res, next) {
  const userId = req.body?.userId;

  // If userId is missing, skip and let route validation handle the error
  if (!userId) {
    return next();
  }

  const now = Math.floor(Date.now() / 1000);

  // Bound memory even when clients rotate user IDs. Sweep lazily instead of
  // scanning the entire map for every request.
  if (limits.size > 10000) {
    for (const [key, record] of limits) {
      if (now - record.windowStart >= WINDOW_SIZE_SECONDS) limits.delete(key);
    }
    if (limits.size >= 10000 && !limits.has(userId)) {
      return res.status(503).json({ error: 'Rate limiter is at capacity; retry shortly.' });
    }
  }

  // 2. Process current user's request
  const record = limits.get(userId);

  if (!record) {
    // First request in the new window
    limits.set(userId, {
      count: 1,
      windowStart: now,
    });
    return next();
  }

  // Existing window check
  if (now - record.windowStart >= WINDOW_SIZE_SECONDS) {
    // Window expired, reset window
    record.count = 1;
    record.windowStart = now;
    return next();
  }

  // Increment request count within the active window
  record.count += 1;

  if (record.count > MAX_REQUESTS_PER_WINDOW) {
    const timeElapsed = now - record.windowStart;
    const retryAfter = Math.max(1, WINDOW_SIZE_SECONDS - timeElapsed);

    return res.status(429).json({
      error: 'Rate limit exceeded',
      retryAfter,
    });
  }

  return next();
}
