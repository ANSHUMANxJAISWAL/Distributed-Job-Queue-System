import Redis from 'ioredis';
import { logger } from './logger.js';

export function getRedisConnectionOptions() {
  const redisUrl = process.env.REDIS_URL;
  if (redisUrl) {
    const parsed = new URL(redisUrl);
    if (!['redis:', 'rediss:'].includes(parsed.protocol)) {
      throw new Error('REDIS_URL must use redis:// or rediss://');
    }

    const databasePath = parsed.pathname.replace(/^\//, '');
    const database = databasePath === '' ? undefined : Number(databasePath);
    if (database !== undefined && (!Number.isInteger(database) || database < 0)) {
      throw new Error('REDIS_URL database path must be a non-negative integer');
    }
    return {
      host: parsed.hostname,
      port: Number(parsed.port) || 6379,
      username: parsed.username ? decodeURIComponent(parsed.username) : undefined,
      password: parsed.password ? decodeURIComponent(parsed.password) : undefined,
      db: Number.isInteger(database) ? database : undefined,
      tls: parsed.protocol === 'rediss:' ? {} : undefined,
      maxRetriesPerRequest: null,
    };
  }

  const port = Number(process.env.REDIS_PORT || 6379);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error('REDIS_PORT must be an integer between 1 and 65535');
  }

  return {
    host: process.env.REDIS_HOST || 'localhost',
    port,
    password: process.env.REDIS_PASSWORD || undefined,
    tls: process.env.REDIS_TLS === 'true' ? {} : undefined,
    maxRetriesPerRequest: null,
  };
}

export const redisClient = new Redis({
  ...getRedisConnectionOptions(),
  maxRetriesPerRequest: 1,
  connectTimeout: 10000,
  commandTimeout: 5000,
});

redisClient.on('error', err => logger.error({ event: 'redis_client_error', error: err.message }));
