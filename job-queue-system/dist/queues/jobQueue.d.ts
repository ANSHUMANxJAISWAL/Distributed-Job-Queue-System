import { Queue } from 'bullmq';
/**
 * Shared BullMQ Queue instance connected to Redis.
 * Import this wherever you need to add jobs or inspect the queue.
 */
export declare const jobQueue: Queue<any, any, string, any, any, string>;
/**
 * Dead Letter Queue (DLQ) for permanently failed jobs.
 */
export declare const deadLetterQueue: Queue<any, any, string, any, any, string>;
//# sourceMappingURL=jobQueue.d.ts.map