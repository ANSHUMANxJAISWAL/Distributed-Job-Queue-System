// FILE: api/src/logger.js
import pino from 'pino';

/**
 * Pino logger configured for the API service.
 * Enforces structured JSON output with level labels.
 */
export const logger = pino({
  level: process.env.LOG_LEVEL || 'info',
  base: { service: 'queue-api' },
  timestamp: pino.stdTimeFunctions.isoTime,
  formatters: {
    level: (label) => ({ level: label }),
  },
});
