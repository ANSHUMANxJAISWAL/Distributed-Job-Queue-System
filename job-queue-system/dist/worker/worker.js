"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
const bullmq_1 = require("bullmq");
const dotenv_1 = __importDefault(require("dotenv"));
const jobQueue_1 = require("../queues/jobQueue");
dotenv_1.default.config();
const REDIS_HOST = process.env.REDIS_HOST ?? 'localhost';
const REDIS_PORT = parseInt(process.env.REDIS_PORT ?? '6379', 10);
/**
 * Simulates asynchronous work by waiting a random duration between min and max ms.
 */
function simulateWork(minMs, maxMs) {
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
const worker = new bullmq_1.Worker('jobQueue', async (job) => {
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
    console.log(`[Worker] ✔  Completed job — id=${job.id}, type=${job.data.type}, elapsed=${elapsed}ms`);
    // Return a result that will be stored in job.returnvalue
    return { processedAt: new Date().toISOString(), elapsed };
}, {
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
});
// ─── Worker event listeners ───────────────────────────────────────────────────
worker.on('completed', (job) => {
    console.log(`[Worker] Job id=${job.id} moved to COMPLETED state.`);
});
worker.on('failed', async (job, err) => {
    console.error(`[Worker] Job id=${job?.id ?? 'unknown'} FAILED: ${err.message}`);
    if (job) {
        if (job.attemptsMade >= 3) {
            console.log(`[Worker] ☠️  Job id=${job.id} exhausted all attempts. Moving to DLQ.`);
            await jobQueue_1.deadLetterQueue.add('failed-job', {
                originalJobId: job.id,
                type: job.data.type,
                payload: job.data.payload,
                error: err.message,
                failedAt: new Date().toISOString(),
            });
        }
        else {
            console.log(`[Worker] 🔄  Job id=${job.id} failed (attempt ${job.attemptsMade} of 3). Retrying...`);
        }
    }
});
worker.on('error', (err) => {
    console.error('[Worker] Worker error:', err.message);
});
worker.on('ready', () => {
    console.log(`[Worker] Ready — listening on "jobQueue" (Redis: ${REDIS_HOST}:${REDIS_PORT})`);
});
console.log('[Worker] Starting up…');
//# sourceMappingURL=worker.js.map