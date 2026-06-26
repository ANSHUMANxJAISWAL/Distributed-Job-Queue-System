"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.deadLetterQueue = exports.jobQueue = void 0;
const bullmq_1 = require("bullmq");
const dotenv_1 = __importDefault(require("dotenv"));
dotenv_1.default.config();
const REDIS_HOST = process.env.REDIS_HOST ?? 'localhost';
const REDIS_PORT = parseInt(process.env.REDIS_PORT ?? '6379', 10);
/**
 * Shared BullMQ Queue instance connected to Redis.
 * Import this wherever you need to add jobs or inspect the queue.
 */
exports.jobQueue = new bullmq_1.Queue('jobQueue', {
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
exports.jobQueue.on('error', (err) => {
    console.error('[Queue] Connection error:', err.message);
});
console.log(`[Queue] "jobQueue" connected to Redis at ${REDIS_HOST}:${REDIS_PORT}`);
/**
 * Dead Letter Queue (DLQ) for permanently failed jobs.
 */
exports.deadLetterQueue = new bullmq_1.Queue('deadLetterQueue', {
    connection: {
        host: REDIS_HOST,
        port: REDIS_PORT,
    },
});
exports.deadLetterQueue.on('error', (err) => {
    console.error('[DLQ] Connection error:', err.message);
});
console.log(`[Queue] "deadLetterQueue" connected to Redis at ${REDIS_HOST}:${REDIS_PORT}`);
//# sourceMappingURL=jobQueue.js.map