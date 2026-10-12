// FILE: api/src/routes/jobs.js
import { Router } from 'express';
import { Job } from 'bullmq';
import Redis from 'ioredis';
import client from 'prom-client';
import { queue, deadLetterQueue, PRIORITIES } from '../queues/jobQueue.js';
import { rateLimiter } from '../middleware/rateLimiter.js';
import { validateJobPayload } from '../schemas/jobSchemas.js';
import { logger } from '../logger.js';
import fs from 'fs';
import path from 'path';

// Read package version for health check
const packageJsonPath = path.resolve(process.cwd(), 'package.json');
const pkg = JSON.parse(fs.readFileSync(packageJsonPath, 'utf8'));

const router = Router();

// Standing Redis connection for querying metrics
const redisHost = process.env.REDIS_HOST || 'localhost';
const redisPort = parseInt(process.env.REDIS_PORT || '6379', 10);
export const redisClient = new Redis({
  host: redisHost,
  port: redisPort,
});

// --- Prometheus Metrics Registry & Definitions ---
const registry = new client.Registry();

const queueDepthMetric = new client.Gauge({
  name: 'queue_depth_total',
  help: 'Total number of waiting jobs in the queue per priority',
  labelNames: ['queue', 'priority'],
  registers: [registry],
});

const jobsCompletedMetric = new client.Gauge({
  name: 'jobs_completed_total',
  help: 'Total completed jobs in the queue',
  labelNames: ['queue', 'jobType'],
  registers: [registry],
});

const jobsFailedMetric = new client.Gauge({
  name: 'jobs_failed_total',
  help: 'Total failed jobs in the queue',
  labelNames: ['queue', 'jobType', 'failedReason'],
  registers: [registry],
});

const jobDurationBucketMetric = new client.Gauge({
  name: 'job_processing_duration_ms_bucket',
  help: 'Histogram bucket for job processing duration',
  labelNames: ['queue', 'jobType', 'le'],
  registers: [registry],
});

const jobDurationSumMetric = new client.Gauge({
  name: 'job_processing_duration_ms_sum',
  help: 'Histogram sum for job processing duration',
  labelNames: ['queue', 'jobType'],
  registers: [registry],
});

const jobDurationCountMetric = new client.Gauge({
  name: 'job_processing_duration_ms_count',
  help: 'Histogram count for job processing duration',
  labelNames: ['queue', 'jobType'],
  registers: [registry],
});

const workerConcurrencyMetric = new client.Gauge({
  name: 'worker_concurrency_active',
  help: 'Active concurrency slots in use by worker',
  labelNames: ['workerId'],
  registers: [registry],
});

/**
 * metricsHandler - Prometheus compatible metrics endpoint.
 * Aggregates both local queue stats and telemetry reported by worker nodes in Redis.
 */
export async function metricsHandler(req, res) {
  try {
    // 1. Gather queue depths from BullMQ
    const waitingJobs = await queue.getJobs(['waiting']);
    let highCount = 0, normalCount = 0, lowCount = 0;

    for (const job of waitingJobs) {
      const p = job.opts.priority;
      if (p === PRIORITIES.HIGH) highCount++;
      else if (p === PRIORITIES.LOW) lowCount++;
      else normalCount++;
    }

    queueDepthMetric.set({ queue: 'jobQueue', priority: 'HIGH' }, highCount);
    queueDepthMetric.set({ queue: 'jobQueue', priority: 'NORMAL' }, normalCount);
    queueDepthMetric.set({ queue: 'jobQueue', priority: 'LOW' }, lowCount);

    // 2. Fetch and aggregate metrics from worker Redis hashes
    const workerKeys = await redisClient.keys('metrics:worker:*');
    
    // Reset all worker-reported metrics before refilling to avoid stale data
    jobsCompletedMetric.reset();
    jobsFailedMetric.reset();
    jobDurationBucketMetric.reset();
    jobDurationSumMetric.reset();
    jobDurationCountMetric.reset();
    workerConcurrencyMetric.reset();

    const aggregated = {
      completed: {},
      failed: {},
      durationBuckets: {},
      durationSum: {},
      durationCount: {},
    };

    for (const key of workerKeys) {
      const workerId = key.split(':').pop();
      const workerData = await redisClient.hgetall(key);

      // Record active concurrency per worker
      const isFresh = Date.now() - Number(workerData.last_seen || 0) <= 15000;
      const activeCount = isFresh ? parseInt(workerData.concurrency_active || '0', 10) : 0;
      workerConcurrencyMetric.set({ workerId }, activeCount);

      // Parse individual metrics
      for (const [field, valueStr] of Object.entries(workerData)) {
        const value = parseInt(valueStr, 10) || 0;

        if (field.startsWith('completed:')) {
          const jobType = field.split(':').pop();
          aggregated.completed[jobType] = (aggregated.completed[jobType] || 0) + value;
        } else if (field.startsWith('failed:')) {
          const parts = field.split(':');
          const jobType = parts[1];
          const reason = parts.slice(2).join(':');
          const cacheKey = `${jobType}::${reason}`;
          aggregated.failed[cacheKey] = (aggregated.failed[cacheKey] || 0) + value;
        } else if (field.startsWith('bucket:')) {
          const parts = field.split(':');
          const jobType = parts[1];
          const le = parts[2];
          const cacheKey = `${jobType}::${le}`;
          aggregated.durationBuckets[cacheKey] = (aggregated.durationBuckets[cacheKey] || 0) + value;
        } else if (field.startsWith('duration_sum:')) {
          const jobType = field.split(':').pop();
          aggregated.durationSum[jobType] = (aggregated.durationSum[jobType] || 0) + value;
        } else if (field.startsWith('duration_count:')) {
          const jobType = field.split(':').pop();
          aggregated.durationCount[jobType] = (aggregated.durationCount[jobType] || 0) + value;
        }
      }
    }

    // Write aggregated totals to gauges
    for (const [jobType, value] of Object.entries(aggregated.completed)) {
      jobsCompletedMetric.set({ queue: 'jobQueue', jobType }, value);
    }
    for (const [cacheKey, value] of Object.entries(aggregated.failed)) {
      const [jobType, failedReason] = cacheKey.split('::');
      jobsFailedMetric.set({ queue: 'jobQueue', jobType, failedReason }, value);
    }
    for (const [cacheKey, value] of Object.entries(aggregated.durationBuckets)) {
      const [jobType, le] = cacheKey.split('::');
      jobDurationBucketMetric.set({ queue: 'jobQueue', jobType, le }, value);
    }
    for (const [jobType, value] of Object.entries(aggregated.durationSum)) {
      jobDurationSumMetric.set({ queue: 'jobQueue', jobType }, value);
    }
    for (const [jobType, value] of Object.entries(aggregated.durationCount)) {
      jobDurationCountMetric.set({ queue: 'jobQueue', jobType }, value);
    }

    // 3. Return Prometheus formatted string response
    res.set('Content-Type', registry.contentType);
    res.send(await registry.metrics());
  } catch (err) {
    logger.error({ event: 'metrics_fetch_error', error: err.message }, 'Failed to compile Prometheus metrics');
    res.status(500).json({ error: `Metrics error: ${err.message}` });
  }
}

/**
 * POST /jobs - Submit a job with payload validation and traceId injection.
 */
router.post('/', rateLimiter, async (req, res) => {
  const { type, payload, priority = 'NORMAL', userId } = req.body || {};

  if (typeof userId !== 'string' || !userId.trim() || userId.length > 128) {
    return res.status(400).json({ error: 'userId must be a non-empty string of at most 128 characters' });
  }
  if (typeof type !== 'string' || !type) {
    return res.status(400).json({ error: 'type is required' });
  }

  const resolvedPriority = PRIORITIES[String(priority).toUpperCase()];
  if (!resolvedPriority) {
    return res.status(400).json({ error: 'Invalid priority. Choose HIGH, NORMAL, or LOW.' });
  }

  try {
    // Perform Zod validation based on job type
    const validatedPayload = validateJobPayload(type, payload);

    // Resolve priority
    // Estimate position
    const counts = await queue.getJobCounts('waiting', 'delayed');
    const position = (counts.waiting || 0) + (counts.delayed || 0) + 1;

    // Add job including request correlation traceId
    const job = await queue.add(
      type,
      { userId, payload: validatedPayload, traceId: req.traceId },
      { priority: resolvedPriority }
    );

    logger.info({
      event: 'job_enqueued',
      traceId: req.traceId,
      jobId: job.id,
      userId,
      jobType: type,
    }, `Job ${job.id} enqueued successfully.`);

    return res.status(201).json({
      jobId: job.id,
      status: 'queued',
      position,
    });
  } catch (err) {
    if (err.name === 'ZodError') {
      // Return structured 422 errors: { error, field, message }
      const firstIssue = err.issues[0];
      return res.status(422).json({
        error: 'ValidationError',
        field: firstIssue.path.join('.'),
        message: firstIssue.message,
        details: err.issues.map(issue => ({
          error: 'ValidationError',
          field: issue.path.join('.'),
          message: issue.message
        }))
      });
    }

    const statusCode = err.status || 500;
    return res.status(statusCode).json({ error: err.message });
  }
});

/**
 * PATCH /jobs/:id/priority - Dynamic re-prioritization of waiting jobs.
 */
router.patch('/:id/priority', async (req, res) => {
  const { id } = req.params;
  const { priority } = req.body || {};

  if (!priority) {
    return res.status(400).json({ error: 'priority is required' });
  }

  const resolvedPriority = PRIORITIES[String(priority).toUpperCase()];
  if (!resolvedPriority) {
    return res.status(400).json({ error: 'Invalid priority. Choose HIGH, NORMAL, or LOW.' });
  }

  try {
    const job = await Job.fromId(queue, id);
    if (!job) {
      return res.status(404).json({ error: 'Job not found' });
    }

    const state = await job.getState();
    if (state !== 'waiting') {
      return res.status(409).json({ error: `Priority can only be modified for jobs in waiting state. Current state: ${state}` });
    }

    const oldPriority = job.opts.priority;
    await job.changePriority({ priority: resolvedPriority });

    logger.info({
      event: 'job_reprioritized',
      traceId: req.traceId,
      jobId: job.id,
      oldPriority,
      newPriority: resolvedPriority,
    }, `Job ${job.id} re-prioritized from ${oldPriority} to ${resolvedPriority}`);

    return res.json({
      success: true,
      message: `Job ${id} priority successfully changed.`,
    });
  } catch (err) {
    return res.status(500).json({ error: `Failed to change priority: ${err.message}` });
  }
});

/**
 * GET /jobs/dead - List failed jobs in DLQ.
 */
router.get('/dead', async (req, res) => {
  try {
    const limit = parseBoundedInt(req.query.limit, 50, 1, 100);
    const page = parseBoundedInt(req.query.page, 1, 1, 100000);
    if (limit === null || page === null) return res.status(400).json({ error: 'limit must be 1–100 and page must be 1–100000.' });
    const jobs = await deadLetterQueue.getJobs(['waiting', 'active', 'completed', 'failed', 'delayed'], (page - 1) * limit, page * limit - 1);
    const formatted = jobs.map(j => ({
      id: j.id,
      originalJobId: j.data.originalJobId,
      name: j.name,
      failedReason: j.data.failedReason,
      failedAt: j.data.failedAt,
      attemptsMade: j.data.attemptsMade,
      payload: j.data.data,
    }));
    return res.json({ success: true, data: formatted });
  } catch (err) {
    return res.status(500).json({ error: `Failed to fetch DLQ: ${err.message}` });
  }
});

/**
 * POST /jobs/dead/:id/replay - Replay a specific job from Dead Letter Queue.
 */
router.post('/dead/:id/replay', async (req, res) => {
  const { id } = req.params;

  try {
    let job = await deadLetterQueue.getJob(id);
    if (!job) {
      job = await deadLetterQueue.getJob(`dead-${id}`);
    }

    if (!job) {
      return res.status(404).json({ error: `Failed job with ID ${id} not found in DLQ` });
    }

    const failedData = job.data;

    // Re-add to main queue with HIGH priority
    const replayed = await queue.add(
      failedData.name,
      failedData.data,
      {
        priority: PRIORITIES.HIGH,
        jobId: `${failedData.originalJobId}-replay`,
      }
    );

    // Remove from DLQ
    await job.remove();

    logger.info({
      event: 'job_replayed_from_dlq',
      traceId: req.traceId,
      originalJobId: failedData.originalJobId,
      jobId: replayed.id,
    }, `Job ${failedData.originalJobId} replayed from DLQ successfully.`);

    return res.json({
      success: true,
      message: 'Job replayed successfully',
      jobId: replayed.id,
    });
  } catch (err) {
    return res.status(500).json({ error: `Failed to replay job: ${err.message}` });
  }
});

/**
 * GET /jobs/:id - Retrieve status of a job.
 */
router.get('/:id', async (req, res) => {
  const { id } = req.params;

  try {
    const job = await Job.fromId(queue, id);

    if (!job) {
      return res.status(404).json({ error: 'Job not found' });
    }

    const state = await job.getState();

    return res.json({
      id: job.id,
      name: job.name,
      state,
      progress: job.progress,
      attempts: job.attemptsMade,
      failedReason: job.failedReason,
      returnValue: job.returnvalue,
      timestamp: new Date(job.timestamp).toISOString(),
    });
  } catch (err) {
    return res.status(500).json({ error: `Failed to fetch job: ${err.message}` });
  }
});

/**
 * GET /jobs - List jobs.
 */
router.get('/', async (req, res) => {
  const state = req.query.state || 'waiting';
  const allowedStates = new Set(['waiting', 'active', 'completed', 'failed', 'delayed']);
  if (!allowedStates.has(state)) return res.status(400).json({ error: 'Invalid state filter.' });
  const limit = parseBoundedInt(req.query.limit, 20, 1, 100);
  const page = parseBoundedInt(req.query.page, 1, 1, 100000);
  if (limit === null || page === null) return res.status(400).json({ error: 'limit must be 1–100 and page must be 1–100000.' });

  const start = (page - 1) * limit;
  const end = start + limit - 1;

  try {
    const jobs = await queue.getJobs([state], start, end);

    const formattedJobs = await Promise.all(jobs.map(async (job) => {
      const jobState = await job.getState();
      return {
        id: job.id,
        name: job.name,
        state: jobState,
        progress: job.progress,
        attempts: job.attemptsMade,
        timestamp: new Date(job.timestamp).toISOString(),
      };
    }));

    return res.json({
      page,
      limit,
      state,
      data: formattedJobs,
    });
  } catch (err) {
    return res.status(500).json({ error: `Failed to list jobs: ${err.message}` });
  }
});

/**
 * healthHandler - Upgraded health check.
 */
export async function healthHandler(req, res) {
  const uptime = process.uptime();
  let status = 'ok';
  let redisConnected = false;
  let redisLatencyMs = -1;

  try {
    const start = Date.now();
    await redisClient.ping();
    redisLatencyMs = Date.now() - start;
    redisConnected = true;
  } catch (err) {
    status = 'down';
  }

  // Get queue counts
  let jobQueueCounts = { waiting: 0, active: 0, completed: 0, failed: 0, delayed: 0 };
  let dlqTotal = 0;

  if (redisConnected) {
    try {
      jobQueueCounts = await queue.getJobCounts('waiting', 'active', 'completed', 'failed', 'delayed');
      const dlqCounts = await deadLetterQueue.getJobCounts();
      dlqTotal = (dlqCounts.waiting || 0) + (dlqCounts.active || 0) + (dlqCounts.completed || 0) + (dlqCounts.failed || 0) + (dlqCounts.delayed || 0);
    } catch (err) {
      status = 'degraded';
    }
  }

  // Fetch and aggregate worker state
  let circuitBreaker = 'closed';
  let concurrency = { current: 0, max: 0 };

  if (redisConnected) {
    try {
      const workerKeys = await redisClient.keys('metrics:worker:*');
      
      let anyOpen = false;
      let anyHalfOpen = false;

      for (const key of workerKeys) {
        const workerData = await redisClient.hgetall(key);

        // Counter fields are retained after shutdown; only live workers should
        // contribute to the health snapshot.
        if (Date.now() - Number(workerData.last_seen || 0) > 15000) continue;
        
        concurrency.current += parseInt(workerData.concurrency || '0', 10);
        concurrency.max += parseInt(workerData.max_concurrency || '0', 10);

        if (workerData.circuit_state === 'open') {
          anyOpen = true;
        } else if (workerData.circuit_state === 'half-open') {
          anyHalfOpen = true;
        }
      }

      if (anyOpen) {
        circuitBreaker = 'open';
        status = 'degraded';
      } else if (anyHalfOpen) {
        circuitBreaker = 'half-open';
      }

      if (redisLatencyMs > 100) {
        status = 'degraded';
      }
    } catch (err) {
      status = 'degraded';
    }
  }

  return res.status(status === 'down' ? 503 : 200).json({
    status,
    uptime,
    redis: {
      connected: redisConnected,
      latencyMs: redisLatencyMs,
    },
    queues: {
      jobQueue: jobQueueCounts,
      deadLetterQueue: { total: dlqTotal }
    },
    worker: {
      concurrency,
      circuitBreaker,
    },
    version: pkg.version,
  });
}

function parseBoundedInt(value, fallback, min, max) {
  if (value === undefined) return fallback;
  const parsed = Number(value);
  return Number.isInteger(parsed) && parsed >= min && parsed <= max ? parsed : null;
}

export default router;
