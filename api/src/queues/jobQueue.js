// FILE: api/src/queues/jobQueue.js
import { Queue, QueueEvents, Job } from 'bullmq';
import { getRedisConnectionOptions } from '../redisConfig.js';
import { logger } from '../logger.js';

const connection = getRedisConnectionOptions();

export const PRIORITIES = {
  HIGH: 1,
  NORMAL: 5,
  LOW: 10,
};

const defaultJobOptions = {
  attempts: 5,
  backoff: {
    type: 'exponential',
    delay: 2000,
    jitter: 0.5,
  },
  removeOnComplete: {
    age: 30 * 24 * 60 * 60,
    count: 10000,
  },
  stackTraceLimit: 10,
  removeOnFail: {
    age: 7 * 24 * 60 * 60,
    count: 10000,
  },
};

// Main Queue
export const queue = new Queue('jobQueue', {
  connection,
  defaultJobOptions,
});

// Main Queue Events
export const queueEvents = new QueueEvents('jobQueue', {
  connection,
  lastEventId: '0',
});

// Dead Letter Queue (DLQ)
export const deadLetterQueue = new Queue('deadLetterQueue', {
  connection,
  defaultJobOptions: {
    attempts: 1,
    removeOnFail: false,
    removeOnComplete: false,
  },
});

for (const [name, instance] of [['jobs', queue], ['events', queueEvents], ['dead-letter', deadLetterQueue]]) {
  instance.on('error', err => logger.error({ event: 'queue_connection_error', queue: name, error: err.message }));
}

/** Count the fixed priority tiers without hydrating every waiting job. */
export async function getWaitingPriorityCounts() {
  const counts = await queue.getCountsPerPriority([
    0,
    PRIORITIES.HIGH,
    PRIORITIES.NORMAL,
    PRIORITIES.LOW,
  ]);

  return {
    high: counts[PRIORITIES.HIGH] || 0,
    normal: counts[PRIORITIES.NORMAL] || 0,
    low: counts[PRIORITIES.LOW] || 0,
    unprioritized: counts[0] || 0,
  };
}

/**
 * Adds a new job to the distributed queue.
 *
 * @param {string} name - Name of the job type.
 * @param {object} data - Object data including userId, payload, and traceId.
 * @param {object} [opts] - Additional options (such as priority, delay, etc.).
 * @returns {Promise<object>} The enqueued BullMQ Job instance.
 */
export async function addJob(name, data, opts = {}) {
  const job = await queue.add(name, data, opts);
  return job;
}

// Listen for job failures in the main queue to copy them to the Dead Letter Queue
queueEvents.on('failed', async ({ jobId, failedReason }) => {
  try {
    const job = await Job.fromId(queue, jobId);
    if (!job) return;

    // Check if the job has exhausted all its attempts
    const maxAttempts = job.opts.attempts ?? defaultJobOptions.attempts;
    if (job.attemptsMade >= maxAttempts) {
      console.warn(JSON.stringify({
        timestamp: new Date().toISOString(),
        jobId: job.id,
        event: 'job_moved_to_dlq',
        data: {
          originalJobId: job.id,
          name: job.name,
          attemptsMade: job.attemptsMade,
          failedReason
        }
      }));

      // Add to deadLetterQueue with failure metadata
      await deadLetterQueue.add(job.name, {
        originalJobId: job.id,
        name: job.name,
        data: job.data,
        failedReason,
        attemptsMade: job.attemptsMade,
        failedAt: new Date().toISOString(),
      }, {
        jobId: `dead-${job.id}`,
      });
    }
  } catch (err) {
    console.error(JSON.stringify({
      timestamp: new Date().toISOString(),
      jobId: 'system',
      event: 'dlq_move_error',
      data: { error: err.message, originalJobId: jobId }
    }));
  }
});
