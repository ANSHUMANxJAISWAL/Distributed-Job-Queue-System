import { Queue } from 'bullmq';
import dotenv from 'dotenv';

dotenv.config();

const REDIS_HOST = process.env.REDIS_HOST ?? 'localhost';
const REDIS_PORT = parseInt(process.env.REDIS_PORT ?? '6379', 10);

/**
 * Shared BullMQ Queue instance connected to Redis.
 * Import this wherever you need to add jobs or inspect the queue.
 */
export const jobQueue = new Queue('jobQueue', {
  connection: {
    host: REDIS_HOST,
    port: REDIS_PORT,
  },
  defaultJobOptions: {
    attempts: 3,
    backoff: {
      type: 'exponential',
      delay: 1000,
    },
    removeOnComplete: {
      // Keep last 100 completed jobs for inspection
      count: 100,
    },
    removeOnFail: {
      // Keep last 50 failed jobs for debugging
      count: 50,
    },
  },
});

jobQueue.on('error', (err) => {
  console.error('[Queue] Connection error:', err.message);
});

console.log(`[Queue] "jobQueue" connected to Redis at ${REDIS_HOST}:${REDIS_PORT}`);

/**
 * Dead Letter Queue (DLQ) for permanently failed jobs.
 */
export const deadLetterQueue = new Queue('deadLetterQueue', {
  connection: {
    host: REDIS_HOST,
    port: REDIS_PORT,
  },
});

deadLetterQueue.on('error', (err) => {
  console.error('[DLQ] Connection error:', err.message);
});

console.log(`[Queue] "deadLetterQueue" connected to Redis at ${REDIS_HOST}:${REDIS_PORT}`);
