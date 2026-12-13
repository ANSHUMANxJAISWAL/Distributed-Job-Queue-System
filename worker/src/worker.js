// FILE: worker/src/worker.js
import { Queue, Worker, delayedError } from 'bullmq';
import CircuitBreaker from 'opossum';
import crypto from 'crypto';
import { processJob } from './processors/jobProcessor.js';
import { logger } from './logger.js';
import { startAutoscaler } from './scaler.js';
import { getRedisConnectionOptions, redisClient } from './redisConfig.js';

const connection = getRedisConnectionOptions();
const deadLetterQueue = new Queue('deadLetterQueue', {
  connection,
  defaultJobOptions: { attempts: 1, removeOnFail: false, removeOnComplete: false },
});
deadLetterQueue.on('error', err => logger.error({ event: 'dlq_queue_error', error: err.message }));

// Unique identifier for this worker instance
const workerId = `worker-${crypto.randomUUID()}`;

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
    const safeReason = String(failedReason).split(':', 1)[0].replace(/[^a-zA-Z0-9_.-]/g, '_').slice(0, 64) || 'Error';
    await redisClient.hincrby(key, `failed:${jobType}:${safeReason}`, 1);
  } catch (err) {
    logger.error({ event: 'telemetry_error', error: err.message }, 'Failed to record failure telemetry');
  }
}

/**
 * Core wrapper that routes job execution through the circuit breaker and handles fallbacks.
 *
 * @param {object} job - The BullMQ Job.
 * @param {string} token - BullMQ lock token for the active job.
 * @returns {Promise<object>} The process result.
 */
async function processWithBreaker(job, token) {
  // If circuit is open, trigger fallback re-queueing immediately
  if (breaker.opened) {
    logger.warn({
      event: 'circuit_open',
      jobId: job.id,
      traceId: job.data.traceId,
    }, 'Circuit breaker is open. Re-queuing task in 60 seconds.');

    // Move the current job atomically; adding a copy and returning would mark
    // the original complete and could lose or duplicate work on interruption.
    await job.moveToDelayed(Date.now() + 60000, token);
    throw delayedError();
  }

  const start = Date.now();
  try {
    const result = await breaker.fire(job);
    const duration = Date.now() - start;

    logger.info({
      event: 'job_completed',
      jobId: job.id,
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
    async (job, token) => {
      logger.info({
        event: 'job_started',
        jobId: job.id,
        traceId: job.data.traceId,
      }, `Job ${job.id} execution started`);

      activeCount++;
      try {
        return await processWithBreaker(job, token);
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

  // Archive exhausted jobs from the worker process so API downtime cannot
  // prevent dead-letter capture. The deterministic DLQ ID makes this safe
  // alongside the API QueueEvents listener.
  worker.on('failed', async (job, err) => {
    if (!job || job.attemptsMade < (job.opts.attempts ?? 1)) return;
    try {
      await deadLetterQueue.add(job.name, {
        originalJobId: job.id,
        name: job.name,
        data: job.data,
        failedReason: err?.message || job.failedReason || 'Job failed',
        attemptsMade: job.attemptsMade,
        failedAt: new Date().toISOString(),
      }, { jobId: `dead-${job.id}` });
      logger.warn({ event: 'job_archived_to_dlq', jobId: job.id, attemptsMade: job.attemptsMade });
    } catch (archiveError) {
      logger.error({ event: 'dlq_archive_failed', jobId: job.id, error: archiveError.message });
    }
  });

  return worker;
}

// Start worker
const worker = startWorker();

// Start dynamic autoscaler
const stopAutoscaler = startAutoscaler(worker);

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
    await stopAutoscaler().catch(err => {
      logger.error({ event: 'autoscaler_shutdown_failed', error: err.message });
    });
    await worker.close();
    await deadLetterQueue.close();
    // Mark the worker offline but retain its accumulated counters for metrics.
    const key = `metrics:worker:${workerId}`;
    await redisClient.hset(key, {
      concurrency: 0,
      concurrency_active: 0,
      circuit_state: 'closed',
      last_seen: Date.now(),
    });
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
