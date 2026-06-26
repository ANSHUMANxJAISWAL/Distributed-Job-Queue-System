import { Worker, Job } from 'bullmq';
import dotenv from 'dotenv';
import { JobPayload } from '../types/job.types';
import { deadLetterQueue } from '../queues/jobQueue';

dotenv.config();

const REDIS_HOST = process.env.REDIS_HOST ?? 'localhost';
const REDIS_PORT = parseInt(process.env.REDIS_PORT ?? '6379', 10);

/**
 * Simulates asynchronous work by waiting a random duration between min and max ms.
 */
function simulateWork(minMs: number, maxMs: number): Promise<void> {
  const delay = Math.floor(Math.random() * (maxMs - minMs + 1)) + minMs;
  return new Promise((resolve) => setTimeout(resolve, delay));
}

/**
 * BullMQ Worker that processes jobs from the "jobQueue".
 * For each job it:
 *  1. Logs the job ID and type on pickup.
 *  2. Simulates work (random 1000–3000 ms).
 *  3. Logs completion with elapsed time.
 */
const worker = new Worker(
  'jobQueue',
  async (job: Job<JobPayload>) => {
    const start = Date.now();
    console.log(`[Worker] ▶  Picked up job — id=${job.id}, type=${job.data.type}`);
    console.log(`[Worker]    Payload:`, JSON.stringify(job.data.payload, null, 2));

    // Simulate work
    await simulateWork(1000, 3000);

    // Simulate random failure: 30% of the time throw an Error
    if (Math.random() < 0.3) {
      throw new Error('Simulated job failure');
    }

    const elapsed = Date.now() - start;
    console.log(
      `[Worker] ✔  Completed job — id=${job.id}, type=${job.data.type}, elapsed=${elapsed}ms`,
    );

    // Return a result that will be stored in job.returnvalue
    return { processedAt: new Date().toISOString(), elapsed };
  },
  {
    connection: {
      host: REDIS_HOST,
      port: REDIS_PORT,
    },
    // Process up to 5 jobs concurrently
    concurrency: 5,
    // @ts-ignore
    defaultJobOptions: {
      attempts: 3,
      backoff: {
        type: 'exponential',
        delay: 2000,
      },
    },
  },
);

// ─── Worker event listeners ───────────────────────────────────────────────────

worker.on('completed', (job: Job) => {
  console.log(`[Worker] Job id=${job.id} moved to COMPLETED state.`);
});

worker.on('failed', async (job: Job | undefined, err: Error) => {
  console.error(`[Worker] Job id=${job?.id ?? 'unknown'} FAILED: ${err.message}`);

  if (job) {
    if (job.attemptsMade >= 3) {
      console.log(`[Worker] ☠️  Job id=${job.id} exhausted all attempts. Moving to DLQ.`);
      await deadLetterQueue.add('failed-job', {
        originalJobId: job.id,
        type: job.data.type,
        payload: job.data.payload,
        error: err.message,
        failedAt: new Date().toISOString(),
      });
    } else {
      console.log(
        `[Worker] 🔄  Job id=${job.id} failed (attempt ${job.attemptsMade} of 3). Retrying...`,
      );
    }
  }
});

worker.on('error', (err: Error) => {
  console.error('[Worker] Worker error:', err.message);
});

worker.on('ready', () => {
  console.log(
    `[Worker] Ready — listening on "jobQueue" (Redis: ${REDIS_HOST}:${REDIS_PORT})`,
  );
});

console.log('[Worker] Starting up…');
