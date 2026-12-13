// FILE: worker/src/processors/jobProcessor.js
import { logger } from '../logger.js';

/**
 * Helper to simulate asynchronous work using a Promise-based timeout.
 *
 * @param {number} ms - Milliseconds to sleep/delay.
 * @returns {Promise<void>}
 */
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Processor function for executing queued tasks.
 *
 * @param {object} job - The BullMQ Job instance.
 * @returns {Promise<object>} The results.
 */
export async function processJob(job) {
  const { userId, traceId } = job.data;

  // Stage 1: Validation
  await job.updateProgress(33);
  logger.debug({
    event: 'job_progress_stage_1',
    jobId: job.id,
    traceId,
    data: { stage: 'Validating payload', progress: 33 }
  }, 'Job progress: Validating payload');
  await delay(500);

  // Failure injection is opt-in so production jobs never fail randomly.
  if (process.env.ENABLE_FAILURE_SIMULATION === 'true') {
    if (userId && userId.startsWith('force_fail')) {
      throw new Error('SimulationError: Downstream database sync failed deterministically.');
    }
    if (Math.random() < 0.15) {
      throw new Error('SimulationError: Downstream database sync failed randomly.');
    }
  }

  // Stage 2: Processing
  await job.updateProgress(66);
  logger.debug({
    event: 'job_progress_stage_2',
    jobId: job.id,
    traceId,
    data: { stage: 'Processing data', progress: 66 }
  }, 'Job progress: Processing data');
  await delay(1000);

  // Stage 3: Finalizing
  await job.updateProgress(100);
  logger.debug({
    event: 'job_progress_stage_3',
    jobId: job.id,
    traceId,
    data: { stage: 'Finalizing', progress: 100 }
  }, 'Job progress: Finalizing');
  await delay(500);

  return {
    success: true,
    processedAt: new Date().toISOString(),
    jobType: job.name,
  };
}
