// FILE: worker/src/worker.js
import { Worker, Queue } from 'bullmq';
import Redis from 'ioredis';
import CircuitBreaker from 'opossum';
import crypto from 'crypto';
import { processJob } from './processors/jobProcessor.js';
import { logger } from './logger.js';
import { startAutoscaler } from './scaler.js';

const redisHost = process.env.REDIS_HOST || 'localhost';
const redisPort = parseInt(process.env.REDIS_PORT || '6379', 10);

const connection = {
  host: redisHost,
  port: redisPort,
  maxRetriesPerRequest: null,
};

// Standalone Redis connection for telemetry reporting
const redisClient = new Redis({
  host: redisHost,
  port: redisPort,
});

// Main queue instance for re-queuing jobs during circuit opens
const jobQueue = new Queue('jobQueue', { connection });

// Unique identifier for this worker instance
const workerId = `worker-${crypto.randomUUID().substring(0, 8)}`;

// Track running jobs manually to calculate active concurrency slots
let activeCount = 0;

// --- Circuit Breaker Setup via opossum ---
const breakerOptions = {
  errorThresholdPercentage: 50, // Open if >50% of requests fail
  resetTimeout: 30000,          // Wait 30 seconds before half-open state
  rollingCountTimeout: 60000,   // Rolling window duration
  rollingCountBuckets: 10,
  volumeThreshold: 5,           // Minimum requests in window before check triggers
};

const breaker = new CircuitBreaker(processJob, breakerOptions);

// Circuit breaker logs
breaker.on('open', () => {
  logger.warn({ event: 'circuit_state_changed', state: 'open' }, 'Circuit breaker has OPENED due to processing errors');
});
breaker.on('close', () => {
  logger.info({ event: 'circuit_state_changed', state: 'closed' }, 'Circuit breaker has CLOSED. All systems normal');
});
breaker.on('halfOpen', () => {
  logger.info({ event: 'circuit_state_changed', state: 'half-open' }, 'Circuit breaker has transitioned to HALF-OPEN');
});

/**
 * Updates completed task metrics inside Redis for this worker.
 *
 * @param {string} jobType - Type name of the job.
 * @param {number} durationMs - Job execution time in milliseconds.
 */
async function recordJobCompletion(jobType, durationMs) {
  try {
    const key = `metrics:worker:${workerId}`;
    await redisClient.hincrby(key, `completed:${jobType}`, 1);
    await redisClient.hincrby(key, `duration_sum:${jobType}`, durationMs);
    await redisClient.hincrby(key, `duration_count:${jobType}`, 1);

    const buckets = [100, 250, 500, 1000, 2500, 5000];
    for (const b of buckets) {
      if (durationMs <= b) {
        await redisClient.hincrby(key, `bucket:${jobType}:${b}`, 1);
      }
    }
    await redisClient.hincrby(key, `bucket:${jobType}:inf`, 1);
  } catch (err) {
    logger.error({ event: 'telemetry_error', error: err.message }, 'Failed to record completion telemetry');
  }
}

/**
 * Updates failed task metrics inside Redis for this worker.
 *
 * @param {string} jobType - Type name of the job.
 * @param {string} failedReason - Failure description.
 */
async function recordJobFailure(jobType, failedReason) {
  try {
    const key = `metrics:worker:${workerId}`;
    const safeReason = failedReason.replace(/[:\s]/g, '_');
    await redisClient.hincrby(key, `failed:${jobType}:${safeReason}`, 1);
  } catch (err) {
    logger.error({ event: 'telemetry_error', error: err.message }, 'Failed to record failure telemetry');
  }
}

/**
 * Core wrapper that routes job execution through the circuit breaker and handles fallbacks.
 *
 * @param {object} job - The BullMQ Job.
 * @returns {Promise<object>} The process result.
 */
async function processWithBreaker(job) {
  // If circuit is open, trigger fallback re-queueing immediately
  if (breaker.opened) {
    logger.warn({
      event: 'circuit_open',
      jobId: job.id,
      userId: job.data.userId,
      traceId: job.data.traceId,
    }, 'Circuit breaker is open. Re-queuing task in 60 seconds.');

    // Re-queue with 60s delay
    await jobQueue.add(job.name, job.data, {
      delay: 60000,
      priority: job.opts.priority,
    });

    return { fallback: true, requeued: true, message: 'Circuit open, re-queued' };
  }

  const start = Date.now();
  try {
    const result = await breaker.fire(job);
    const duration = Date.now() - start;

    logger.info({
      event: 'job_completed',
      jobId: job.id,
      userId: job.data.userId,
      traceId: job.data.traceId,
      durationMs: duration,
    }, `Job ${job.id} completed successfully`);

    await recordJobCompletion(job.name, duration);

    return result;
  } catch (err) {
    const duration = Date.now() - start;

    logger.error({
      event: 'job_failed',
      jobId: job.id,
      userId: job.data.userId,
      traceId: job.data.traceId,
      durationMs: duration,
      error: err.message,
    }, `Job ${job.id} failed: ${err.message}`);

    await recordJobFailure(job.name, err.message);

    throw err;
  }
}

/**
 * Initializes and starts the BullMQ Worker.
 *
 * @returns {Worker} The initialized BullMQ Worker instance.
 */
export function startWorker() {
  const worker = new Worker(
    'jobQueue',
    async (job) => {
      logger.info({
        event: 'job_started',
        jobId: job.id,
        userId: job.data.userId,
        traceId: job.data.traceId,
      }, `Job ${job.id} execution started`);

      activeCount++;
      try {
        return await processWithBreaker(job);
      } finally {
        activeCount--;
      }
    },
    {
      connection,
      concurrency: 5,
    }
  );

  // General error hook
  worker.on('error', (err) => {
    logger.error({
      event: 'worker_error',
      error: err.message,
      stack: err.stack
    }, `Critical worker error: ${err.message}`);
  });

  worker.on('stalled', (jobId) => {
    logger.warn({
      event: 'job_stalled',
      jobId,
    }, `Job ${jobId} stalled`);
  });

  return worker;
}

// Start worker
const worker = startWorker();

// Start dynamic autoscaler
startAutoscaler(worker);

logger.info({
  event: 'worker_online',
  data: { concurrency: 5, queue: 'jobQueue', workerId }
}, `Worker node ${workerId} is online`);

// Report worker state to Redis every 5 seconds
const reportingInterval = setInterval(async () => {
  try {
    const key = `metrics:worker:${workerId}`;
    const circuitState = breaker.opened ? 'open' : (breaker.halfOpen ? 'half-open' : 'closed');
    
    await redisClient.hset(key, {
      concurrency: worker.concurrency,
      max_concurrency: 20,
      concurrency_active: activeCount,
      circuit_state: circuitState,
      last_seen: Date.now(),
    });
    
    // Auto-expire worker metadata key
    await redisClient.expire(key, 30);
  } catch (err) {
    logger.error({ event: 'reporting_error', error: err.message }, 'Failed to write worker state to Redis');
  }
}, 5000);

/**
 * Perform graceful shutdown of the worker, draining active jobs.
 *
 * @param {string} signal - The exit signal received.
 */
const gracefulShutdown = async (signal) => {
  logger.info({
    event: 'worker_shutdown_start',
    data: { signal }
  }, `Shutdown signal ${signal} received. Closing worker...`);

  clearInterval(reportingInterval);

  try {
    // Clean up worker telemetry entry in Redis
    const key = `metrics:worker:${workerId}`;
    await redisClient.del(key);

    await worker.close();
    await jobQueue.close();
    await redisClient.quit();

    logger.info({ event: 'worker_shutdown_complete' }, 'Worker shutdown complete.');
    process.exit(0);
  } catch (err) {
    logger.error({
      event: 'worker_shutdown_failed',
      error: err.message
    }, `Worker close failed: ${err.message}`);
    process.exit(1);
  }
};

process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));
export { connection };
