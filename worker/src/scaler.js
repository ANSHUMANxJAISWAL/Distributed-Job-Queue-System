// FILE: worker/src/scaler.js
import { Queue } from 'bullmq';
import { logger } from './logger.js';
import { getRedisConnectionOptions } from './redisConfig.js';

// Queue instance to query waiting count
const jobQueue = new Queue('jobQueue', { connection: getRedisConnectionOptions() });
jobQueue.on('error', err => logger.error({ event: 'autoscaler_queue_error', error: err.message }));

/**
 * Initializes and starts the worker autoscaler interval loop.
 *
 * @param {object} worker - The BullMQ Worker instance to scale.
 */
export function startAutoscaler(worker) {
  const interval = setInterval(async () => {
    try {
      const depth = await jobQueue.getWaitingCount();
      const currentConcurrency = worker.concurrency;

      if (depth > 50) {
        if (currentConcurrency < 20) {
          const newConcurrency = Math.min(20, currentConcurrency + 5);
          worker.concurrency = newConcurrency;

          logger.info({
            event: 'scale_up',
            reason: `Queue depth ${depth} is greater than threshold 50`,
            depth,
            oldConcurrency: currentConcurrency,
            newConcurrency,
          }, `Autoscaler: Scaled up worker concurrency from ${currentConcurrency} to ${newConcurrency}`);
        }
      } else if (depth < 10 && currentConcurrency > 5) {
        const newConcurrency = Math.max(5, currentConcurrency - 5);
        worker.concurrency = newConcurrency;

        logger.info({
          event: 'scale_down',
          reason: `Queue depth ${depth} is less than threshold 10`,
          depth,
          oldConcurrency: currentConcurrency,
          newConcurrency,
        }, `Autoscaler: Scaled down worker concurrency from ${currentConcurrency} to ${newConcurrency}`);
      }
    } catch (err) {
      logger.error({
        event: 'autoscaler_loop_error',
        error: err.message,
      }, `Autoscaler encountered an error: ${err.message}`);
    }
  }, 10000);

  return async () => {
    clearInterval(interval);
    await jobQueue.close();
  };
}
