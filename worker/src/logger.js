// FILE: worker/src/logger.js
import pino from 'pino';

/**
 * Pino logger configured for the Worker service.
 * Enforces structured JSON output with level labels.
 */
export const logger = pino({
  level: process.env.LOG_LEVEL || 'info',
  base: { service: 'queue-worker' },
  timestamp: pino.stdTimeFunctions.isoTime,
  formatters: {
    level: (label) => ({ level: label }),
  },
});
