/**
 * Shared TypeScript types for the Job Queue System
 */
/**
 * Represents the payload for a job submitted to the queue.
 */
export interface JobPayload {
    /** The type/category of the job (e.g., "email", "resize-image", "data-export") */
    type: string;
    /** Arbitrary job-specific data passed to the worker */
    payload: Record<string, unknown>;
    /** Optional priority — higher number = higher priority in BullMQ */
    priority?: number;
}
/**
 * Represents a job that has exhausted all retries and moved to the DLQ.
 */
export interface FailedJob {
    originalJobId: string;
    type: string;
    payload: Record<string, unknown>;
    error: string;
    failedAt: string;
}
//# sourceMappingURL=job.types.d.ts.map